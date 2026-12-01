"""Tests for validation-only fitting, preprocessing, and metrics."""
from copy import deepcopy
from datetime import timedelta
import json
from math import sqrt
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from pyspark.ml import PipelineModel
from pyspark.ml.regression import GBTRegressor
from pyspark.sql import functions as F

from src.features.m5_features import KEY, TEST, VALIDATION
from src.models.m5_pilot import assembler, compare, evaluate, fit_preprocessor, join_examples, model_columns, predictions
from src.preprocessing.spark_session import create_spark


class ModelPilotTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = create_spark("M5 model pilot tests", "local[2]", "2g", 4)
        cls.spark.sparkContext.setLogLevel("ERROR")
        cls.contract = json.loads(Path("configs/m5_features.json").read_text())
        cls.config = json.loads(Path("configs/m5_model_pilot.json").read_text())
        cls.keys_schema = "origin_date date, store_id string, item_id string, horizon int, target_date date, split string"

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def examples(self):
        rows = []
        for origin, split in ((VALIDATION - timedelta(days=28), "train"), (VALIDATION, "validation"), (TEST, "test")):
            for horizon in (1, 2):
                rows.append((origin, "store", "item", horizon, origin + timedelta(days=horizon), split))
        features = self.spark.createDataFrame([
            (*keys, "CA", "food", baseline, keys[0], float(raw))
            for keys, baseline, raw in zip(rows, [5, 5, 1, 3, 900, 900], [0, 0, -1, 5, 500, 500])
        ], self.keys_schema + ", state_id string, cat_id string, baseline_sales int, baseline_reference_date date, raw double")
        labels = self.spark.createDataFrame(
            [(*keys, sale) for keys, sale in zip(rows, [2, 3, 0, 3, -999, -999])],
            self.keys_schema + ", label_sales int")
        return features, labels

    def test_join_preserves_all_common_keys_and_filters_test_labels(self):
        features, labels = self.examples()
        joined = join_examples(features, labels, ["raw"])
        counts = {row.split: row["count"] for row in joined.groupBy("split").count().collect()}
        self.assertEqual(counts, {"train": 2, "validation": 2})
        expected = features.filter("split IN ('train','validation')").select(*KEY, "split").collect()
        self.assertCountEqual(joined.select(*KEY, "split").collect(), expected)
        with self.assertRaisesRegex(ValueError, "counts differ"):
            join_examples(features, labels.filter("split <> 'train'"), ["raw"])

    def test_allowed_features_exclude_labels_prices_and_audit_metadata(self):
        models = model_columns(self.contract, self.config["excluded_features"])
        self.assertEqual({name: len(cols) for name, cols in models.items()},
                         {"A": 23, "B": 34, "C": 27, "D": 27, "E": 42})
        self.assertEqual({name for name, cols in models.items() if "fuel_missing" in cols}, set("DE"))
        for cols in models.values():
            self.assertNotIn("item_id", cols)
        for forbidden in ("label_sales", "historical_sell_price", "fuel_available_date"):
            bad = deepcopy(self.contract)
            bad["models"]["E"].append(forbidden)
            with self.assertRaisesRegex(ValueError, "Invalid feature"):
                model_columns(bad, ["item_id"])

    def test_train_only_preprocessing_and_unseen_categories(self):
        schema = ("split string, cat_id string, fuel_price double, fuel_observation_age_days int, "
                  "fuel_release_age_days int, fuel_missing int")
        data = self.spark.createDataFrame([
            ("train", "food", None, None, None, 1),
            ("train", "sport", 2.1, 7, 4, 0),
            ("validation", "unknown-valid", 900.0, 80, 80, 0),
            ("test", "unknown-test", 999.0, 90, 90, 0),
        ], schema)
        preprocess, levels = fit_preprocessor(data, ["cat_id"], self.config["fuel_nulls"], 3)
        self.assertEqual(levels, {"cat_id": 2})
        self.assertEqual(list(preprocess.stages[-1].labelsArray[0]), ["food", "sport"])
        encoded = {row.cat_id: row for row in preprocess.transform(data).collect()}
        self.assertEqual(encoded["unknown-valid"].idx_cat_id, 2)
        self.assertEqual(encoded["unknown-test"].idx_cat_id, 2)
        row = encoded["food"]
        self.assertIsNone(row.fuel_price)
        self.assertEqual((row.imputed_fuel_price, row.imputed_fuel_observation_age_days,
                          row.imputed_fuel_release_age_days, row.fuel_missing), (-1.0, -1.0, -1.0, 1))
        with self.assertRaisesRegex(ValueError, "maxBins"):
            fit_preprocessor(data, ["cat_id"], self.config["fuel_nulls"], 2)

    def test_gbt_metrics_clipping_baseline_and_zero_denominator(self):
        features, labels = self.examples()
        joined = join_examples(features, labels, ["raw"])
        joined = joined.unionByName(joined.filter("split = 'validation'").withColumn("split", F.lit("test"))
                                   .withColumn("label_sales", F.lit(500)))
        scores = predictions(joined, "raw")
        self.assertEqual([(row.raw_prediction, row.prediction) for row in scores.orderBy("horizon").collect()],
                         [(-1.0, 0.0), (5.0, 5.0)])
        metrics = evaluate(scores.unionByName(scores.withColumn("split", F.lit("test")))).first().asDict()
        self.assertEqual((metrics["rows"], metrics["negative_raw"], metrics["mae"]), (2, 1, 1.0))
        self.assertAlmostEqual(metrics["rmse"], sqrt(2))
        self.assertAlmostEqual(metrics["wape"], 200 / 3)
        self.assertIsNone(evaluate(scores.filter("horizon = 1")).first().wape)
        baseline = evaluate(predictions(joined, "baseline_sales")).first().asDict()
        self.assertEqual((baseline["rows"], baseline["mae"]), (2, 0.5))
        self.assertAlmostEqual(baseline["rmse"], sqrt(0.5))
        self.assertAlmostEqual(baseline["wape"], 100 / 3)
        self.assertEqual(compare(metrics, baseline)["mae_reduction_pct"], -100)
        self.assertAlmostEqual(compare(metrics, baseline)["wape_reduction_pp"], -100 / 3)

    def test_seed_and_loaded_pipeline_reproduce_small_gbt_predictions(self):
        sample = self.spark.range(18).select(
            "id", (F.col("id") % 5).cast("double").alias("label_sales"),
            F.when(F.col("id") < 9, "food").otherwise("sport").alias("cat_id"))
        vectorizer = assembler(["id"], [])
        estimator = GBTRegressor(labelCol="label_sales", maxIter=2, maxDepth=2, maxBins=8, seed=42)
        vectors = vectorizer.transform(sample)
        models = [PipelineModel([vectorizer, estimator.fit(vectors)]) for _ in range(2)]
        with TemporaryDirectory() as temp:
            path = str(Path(temp) / "model")
            models[0].save(path)
            models.append(PipelineModel.load(path))
            values = [model.transform(sample).select("id", "prediction").orderBy("id").collect() for model in models]
            self.assertEqual(values[0], values[1])
            self.assertEqual(values[0], values[2])
