"""Synthetic fixtures, output isolation and the demo's Spark time boundaries."""
import csv
from datetime import timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from pyspark.sql import functions as F

from scripts.run_demo import new_output
from src.demo import pipeline, synthetic as demo
from src.features.m5_features import KEY, sales_at_origins
from src.models.m5_final import MODELS, predictions, test_metrics
from src.preprocessing.spark_session import create_spark


class DemoInputTest(unittest.TestCase):
    def test_generator_is_seeded_and_writes_typed_schemas(self):
        with TemporaryDirectory() as root:
            root = Path(root)
            a = demo.generate(root / "a")
            b = demo.generate(root / "b")
            self.assertEqual(a, b)
            for table in a["input_rows"]:
                left = root / "a" / f"{table}.csv"
                self.assertEqual(left.read_bytes(), (root / "b" / left.name).read_bytes())
            schemas = {
                "sales_train_evaluation": demo.DEMAND, "calendar": demo.CALENDAR_SCHEMA, "sell_prices": demo.PRICE_SCHEMA,
                "weather": demo.WEATHER, "economics": demo.ECONOMICS, "fuel": demo.FUEL,
            }
            for name, schema in schemas.items():
                with (root / "a" / f"{name}.csv").open(encoding="utf-8", newline="") as source:
                    self.assertEqual(next(csv.reader(source)), [name for name, _ in schema])
            self.assertEqual(a["input_rows"]["sales_train_evaluation"], 54)
            self.assertEqual(a["input_rows"]["calendar"], 155)
            self.assertLessEqual(max(demo.TRAIN) + timedelta(days=28), demo.VALIDATION)

    def test_existing_and_research_paths_are_protected(self):
        with TemporaryDirectory() as root:
            project = Path(root)
            research = project / "data" / "processed"
            research.mkdir(parents=True)
            keep = research / "model.json"
            keep.write_text("approved", encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "results/demo"):
                new_output(project, Path("data/processed"))
            path = new_output(project, Path("results/demo/first"))
            original = path / "result.json"
            original.write_text("first run", encoding="utf-8")
            with self.assertRaises(FileExistsError):
                new_output(project, Path("results/demo/first"))
            self.assertEqual(keep.read_text(), "approved")
            self.assertEqual(original.read_text(), "first run")
            self.assertNotEqual(new_output(project), new_output(project))

    def test_redirected_demo_root_cannot_write_research_files(self):
        with TemporaryDirectory() as root:
            project = Path(root)
            research = project / "data" / "processed"
            research.mkdir(parents=True)
            (project / "results").mkdir()
            try:
                (project / "results" / "demo").symlink_to(research, target_is_directory=True)
            except (OSError, NotImplementedError):
                self.skipTest("Directory symlinks are unavailable")
            with self.assertRaisesRegex(ValueError, "must not redirect"):
                new_output(project, Path("results/demo/custom_run"))
            self.assertEqual(list(research.iterdir()), [])


class DemoSparkTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.temp = TemporaryDirectory()
        cls.addClassCleanup(cls.temp.cleanup)
        cls.root = Path(cls.temp.name)
        cls.raw = cls.root / "synthetic_inputs"
        demo.generate(cls.raw)
        cls.spark = create_spark("Demo fixtures", "local[2]", "2g", 4)
        cls.addClassCleanup(cls.spark.stop)
        cls.spark.sparkContext.setLogLevel("ERROR")
        cls.history, _, cls.quality = pipeline.load_history(cls.spark, cls.raw, cls.root)
        cls.features, cls.evidence = pipeline.feature_grid(cls.spark, cls.raw, cls.history)

    def test_only_demo_inputs_wide_to_long_roundtrip_and_join(self):
        self.assertFalse((self.root / "data").exists())
        self.assertEqual(self.quality["wide_rows"], 54)
        self.assertEqual(self.quality["long_rows"], 8370)
        self.assertEqual(self.quality["unique_long_keys"], 8370)
        self.assertGreater(self.quality["zero_sales"], 0)
        self.assertEqual(self.quality["calendar_missing"], 0)
        self.assertEqual(self.quality["price_missing"], 0)
        self.assertTrue(self.quality["parquet_reload_matches"])

    def test_external_vintages_missing_fuel_and_complete_28_day_grid(self):
        self.assertEqual(self.evidence["availability_violations"], 0)
        self.assertGreater(self.evidence["fuel_missing_rows"], 0)
        self.assertEqual(len(self.evidence["external_snapshot"]), (len(demo.TRAIN) + 2) * 3)
        for row in self.evidence["external_snapshot"]:
            self.assertLessEqual(row["weather_date"], row["origin_date"])
            self.assertLess(row["unemployment_vintage"], row["origin_date"])
            if row["fuel_available_date"]:
                self.assertLess(row["fuel_available_date"], row["origin_date"])
        test = self.features.filter("split = 'test'")
        self.assertNotIn("label_sales", test.columns)
        self.assertEqual({row.horizon for row in test.select("horizon").distinct().collect()}, set(range(1, 29)))
        self.assertEqual(self.evidence["test_rows"], 1512)

    def test_future_sales_cannot_change_origin_features(self):
        origin = self.spark.createDataFrame([(demo.TEST, "test")], "origin_date date, split string")
        changed = self.history.withColumn("sales", F.when(F.col("date") > demo.TEST, 999999).otherwise(F.col("sales")))
        actual = sales_at_origins(self.history, origin)
        canary = sales_at_origins(changed, origin)
        self.assertCountEqual(actual.collect(), canary.collect())

    def test_models_must_share_evaluation_keys_and_metrics_use_actuals(self):
        test = self.features.filter("split = 'test'")
        variants = self.spark.createDataFrame([(name,) for name in MODELS], "model string")
        forecast = predictions(test, "baseline_sales", 0.0).crossJoin(F.broadcast(variants))
        pipeline.validate_prediction_keys(forecast, test, 1512)
        with self.assertRaisesRegex(ValueError, "Logical result differs"):
            pipeline.validate_prediction_keys(forecast.filter(~((F.col("model") == "A") & (F.col("horizon") == 28))),
                                              test, 1512)
        metrics = test_metrics(self.spark.createDataFrame(
            [(0, 2.0, 2.0), (4, 3.0, 3.0)], "label_sales int, prediction double, raw_prediction double")).first()
        self.assertEqual(metrics.mae, 1.5)
        self.assertAlmostEqual(metrics.rmse, 2.5 ** 0.5)
        self.assertEqual(metrics.wape, 75.0)
