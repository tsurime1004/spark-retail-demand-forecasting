"""Exercise the sealed holdout protocol without real test labels."""
from datetime import timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from pyspark.ml import PipelineModel
from pyspark.ml.regression import GBTRegressor
from pyspark.sql import functions as F

from scripts.run_m5_etl import new_path
from scripts.run_m5_final import PREPARED, verify_freeze
from src.features.m5_features import END, KEY, TEST
from src.models.m5_final import (
    MODELS, artifact_hashes, checked_grid, feature_importance, file_hash, horizon_week, open_holdout,
    origin_plan, predictions, test_metrics, write_json,
)
from src.models.m5_pilot import assembler
from src.preprocessing.spark_session import create_spark


class HoldoutPolicyTest(unittest.TestCase):
    def test_train_origin_overlap_and_cutoff(self):
        self.assertEqual([str(day) for day in origin_plan(["2016-03-20"], ["2016-03-27"], TEST)],
                         ["2016-03-20", "2016-03-27"])
        with self.assertRaisesRegex(ValueError, "Duplicate"):
            origin_plan(["2016-03-27"], ["2016-03-27"], TEST)
        with self.assertRaisesRegex(ValueError, "cutoff"):
            origin_plan(["2016-03-20"], ["2016-03-28"], TEST)

    def test_frozen_manifest_and_output_path(self):
        with TemporaryDirectory() as directory:
            base = Path(directory)
            root = base / "run"
            new_path(root, base)
            root.mkdir()
            sample = root / "sample.csv"
            sample.write_text("store_id,item_id\ns,i\n")
            marker = root / "frozen.json"
            write_json(marker, {"sample_sha256": file_hash(sample), "code_and_source_sha256": {}})
            (root / "frozen.sha256").write_text(file_hash(marker) + "\n")
            verify_freeze(root)
            with self.assertRaises(FileExistsError):
                new_path(root, base)
            marker.write_text("{}")
            with self.assertRaisesRegex(ValueError, "manifest checksum"):
                verify_freeze(root)

    def test_holdout_loader_waits_for_all_sealed_predictions(self):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            frozen = root / "frozen.json"
            write_json(frozen, {"fixture": True})
            accesses = []

            def loader():
                accesses.append(True)
                return "synthetic labels"

            def seal(phase, names, **fields):
                base = root / phase
                base.mkdir()
                if phase == "fit":
                    write_json(base / "importance.json", {})
                    fields["importance_sha256"] = file_hash(base / "importance.json")
                for name in names:
                    (base / name).mkdir()
                    (base / name / "result").write_text("synthetic")
                write_json(base / "manifest.json", {"frozen_sha256": file_hash(frozen),
                    "artifacts": artifact_hashes(base, names), **fields})

            seal("prepare", PREPARED, test_rows=28)
            prep = file_hash(root / "prepare" / "manifest.json")
            seal("fit", MODELS[1:], models=dict.fromkeys(MODELS[1:], {}), preparation_sha256=prep)
            with self.assertRaises(FileNotFoundError):
                open_holdout(root, loader)
            self.assertEqual(accesses, [])
            seal("predict", MODELS, rows=dict.fromkeys(MODELS, 28), preparation_sha256=prep,
                 training_sha256=file_hash(root / "fit" / "manifest.json"))
            self.assertEqual(open_holdout(root, loader), "synthetic labels")
            (root / "predict" / "C" / "result").write_text("tampered")
            with self.assertRaisesRegex(ValueError, "artifacts changed"):
                open_holdout(root, loader)
            self.assertEqual(accesses, [True])


class FinalSparkTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = create_spark("Final policy tests", "local[2]", "2g", 4)
        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def cohort(self):
        sample = self.spark.createDataFrame([("CA_1", "FOODS_1_01")], "store_id string, item_id string")
        data = [(TEST, "CA_1", "FOODS_1_01", h, TEST + timedelta(days=h), "test", "CA", "FOODS",
                 -2.0 if h <= 7 else 5.0, 0 if h <= 7 else 4)
                for h in range(1, 29)]
        frame = self.spark.createDataFrame(data, "origin_date date, store_id string, item_id string, horizon int, "
            "target_date date, split string, state_id string, cat_id string, raw double, label_sales int")
        return sample, frame

    def test_final_grid_common_keys_no_labels_in_predictions_and_split(self):
        sample, frame = self.cohort()
        expected = frame.select(*KEY).collect()
        for model in MODELS:
            scored = predictions(frame.withColumn("model", F.lit(model)), "raw", 0.0)
            self.assertNotIn("label_sales", scored.columns)
            self.assertCountEqual(scored.select(*KEY).collect(), expected)
        self.assertEqual(checked_grid(frame, sample, [TEST], "test", END), 28)
        with self.assertRaisesRegex(ValueError, "Invalid train date"):
            checked_grid(frame, sample, [TEST], "train", TEST)
        with self.assertRaisesRegex(ValueError, "Unexpected series"):
            checked_grid(frame, sample.withColumn("item_id", F.lit("not_in_frozen_sample")), [TEST], "test", END)
        with self.assertRaisesRegex(ValueError, "Incomplete"):
            checked_grid(frame.filter("horizon <> 3"), sample, [TEST], "test", END)

    def test_weekly_group_totals_and_zero_wape(self):
        _, frame = self.cohort()
        joined = predictions(frame, "raw", 0.0).join(frame.select(*KEY, "label_sales"), KEY)
        weekly = test_metrics(horizon_week(joined), "week").orderBy("week").collect()
        self.assertEqual([row.rows for row in weekly], [7, 7, 7, 7])
        self.assertIsNone(weekly[0].wape)
        self.assertEqual(weekly[0].negative_raw, 7)
        self.assertEqual(weekly[1].wape, 25.0)
        self.assertEqual(weekly[1].bias_units, 7.0)
        self.assertEqual(test_metrics(joined, "state_id", "store_id", "cat_id").first().wape, 25.0)

    def test_assembler_index_importance_and_reloaded_predictions(self):
        raw = self.spark.range(16).select(F.col("id").alias("horizon"),
                  (F.col("id") % 4).alias("sales_lag_1"), (F.col("id") % 4).alias("label_sales"))
        allowed = ["sales_lag_1", "horizon"]
        vectorizer = assembler(allowed, [])
        vectors = vectorizer.transform(raw)
        learner = GBTRegressor(labelCol="label_sales", maxIter=2, maxDepth=2, maxBins=8, seed=42).fit(vectors)
        result = feature_importance(allowed, vectorizer, vectors.schema, learner.featureImportances)
        self.assertEqual([(row["index"], row["feature"]) for row in result["features"]],
                         [(0, "sales_lag_1"), (1, "horizon")])
        self.assertAlmostEqual(sum(result["groups"].values()), 1.0)
        with self.assertRaisesRegex(ValueError, "Wrong input"):
            feature_importance(allowed[::-1], vectorizer, vectors.schema, learner.featureImportances)
        with TemporaryDirectory() as directory:
            path = str(Path(directory) / "model")
            original = PipelineModel([vectorizer, learner])
            original.save(path)
            loaded = PipelineModel.load(path)
            self.assertCountEqual(original.transform(raw).select("horizon", "prediction").collect(),
                                  loaded.transform(raw).select("horizon", "prediction").collect())
