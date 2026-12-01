"""Causal windows, label keys and model feature contracts."""
from datetime import timedelta
import json
from pathlib import Path
import statistics
import unittest

from pyspark.sql import functions as F

from src.features.m5_features import (
    KEY, TEST, VALIDATION, build_labels, choose_origins, expand_features, external_features,
    refit_rows, sales_at_origins, sensitivity_rows, split_violation, weather_at_origins,
)
from src.preprocessing.spark_session import create_spark


class FeatureTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = create_spark("M5 feature tests", "local[2]", "2g", 4)
        cls.spark.sparkContext.setLogLevel("ERROR")
        cls.start = VALIDATION - timedelta(days=30)
        cls.history = cls.spark.createDataFrame([
            ("item", "dept", "cat", "store", "CA", cls.start + timedelta(days=i), i, i % 9)
            for i in range(61)
        ], "item_id string, dept_id string, cat_id string, store_id string, state_id string, "
           "date date, day_index int, sales int")
        cls.origin = cls.spark.createDataFrame([(VALIDATION, "validation")], "origin_date date, split string")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_sales_windows_and_zero(self):
        early = self.start + timedelta(days=9)
        origins = self.origin.unionByName(self.spark.createDataFrame([(early, "train")], self.origin.schema))
        actual_early, row = sales_at_origins(self.history, origins).orderBy("origin_date").collect()
        self.assertEqual(actual_early.sales_origin, 0)
        self.assertIsNone(actual_early.sales_lag_28)
        self.assertIsNone(actual_early.sales_mean_28)
        for delta in (1, 7, 14, 28):
            self.assertEqual(row[f"sales_lag_{delta}"], (30 - delta) % 9)
        for n in (7, 14, 28):
            values = [i % 9 for i in range(31 - n, 31)]
            self.assertAlmostEqual(row[f"sales_mean_{n}"], statistics.mean(values))
            if n != 14:
                self.assertAlmostEqual(row[f"sales_std_{n}"], statistics.pstdev(values))
                self.assertEqual(row[f"sales_sum_{n}"], sum(values))
        self.assertAlmostEqual(row.sales_zero_ratio_28, 3 / 28)

    def test_future_sales_changes_only_labels_and_baseline_repeats(self):
        altered = self.history.withColumn("sales", F.when(F.col("date") > VALIDATION, 999).otherwise(F.col("sales")))
        later = self.spark.createDataFrame([(TEST, "test")], self.origin.schema)
        origins = self.origin.unionByName(later)
        features = expand_features(sales_at_origins(self.history, origins)).filter(F.col("origin_date") == VALIDATION)
        before = features.orderBy("horizon").collect()
        after = (expand_features(sales_at_origins(altered, origins))
                 .filter(F.col("origin_date") == VALIDATION).orderBy("horizon").collect())
        self.assertEqual(before, after)
        self.assertEqual([row.horizon for row in before], list(range(1, 29)))
        for row in before:
            offset = (row.horizon - 1) % 7
            self.assertEqual(row.baseline_reference_date, VALIDATION + timedelta(days=offset - 6))
            self.assertLessEqual(row.baseline_reference_date, VALIDATION)
            self.assertEqual(row.baseline_sales, (24 + offset) % 9)
            self.assertEqual(row.target_date, VALIDATION + timedelta(days=row.horizon))
        original_labels = build_labels(features, self.history).orderBy("horizon").collect()
        modified_labels = build_labels(features, altered).orderBy("horizon").collect()
        self.assertEqual([row.label_sales for row in original_labels], [i % 9 for i in range(31, 59)])
        self.assertEqual([row.label_sales for row in modified_labels], [999] * 28)
        self.assertNotIn("label_sales", features.columns)

    def test_weather_rolling_future_perturbation(self):
        weather = self.history.select(
            "state_id", "date", F.col("day_index").cast("double").alias("temp_mean_c"),
            (F.col("day_index") + 10.0).alias("temp_max_c"),
            F.pmod("day_index", F.lit(2)).cast("double").alias("precip_mm"))
        changed = weather.withColumns({
            name: F.when(F.col("date") > VALIDATION, 999.0).otherwise(F.col(name))
            for name in ("temp_mean_c", "temp_max_c", "precip_mm")
        })
        future_origin = self.spark.createDataFrame([(TEST, "test")], self.origin.schema)
        origins = self.origin.unionByName(future_origin)
        earlier = lambda frame: weather_at_origins(frame, origins).filter(F.col("origin_date") == VALIDATION).first()
        row = earlier(weather)
        self.assertEqual(row, earlier(changed))
        self.assertEqual((row.weather_mean_c_7, row.weather_max_mean_c_28), (27.0, 26.5))
        self.assertEqual((row.weather_precip_sum_mm_7, row.weather_wet_days_28), (3.0, 14))

    def test_split_boundaries_refit_and_origin_sample(self):
        rows = [
            ("train", VALIDATION - timedelta(days=28), VALIDATION, 28),
            ("train", VALIDATION - timedelta(days=27), VALIDATION + timedelta(days=1), 28),
            ("refit", TEST - timedelta(days=28), TEST, 28),
            ("refit", TEST - timedelta(days=27), TEST + timedelta(days=1), 28),
            ("validation", VALIDATION, TEST, 28),
            ("test", TEST, TEST + timedelta(days=1), 1),
        ]
        data = self.spark.createDataFrame([(*r, i) for i, r in enumerate(rows)],
                                         "split string, origin_date date, target_date date, horizon int, id int")
        self.assertEqual({r.id for r in data.filter(split_violation()).collect()}, {1, 3})
        self.assertEqual({r.id for r in refit_rows(data).collect()}, {0, 2, 4})
        pool = [self.start + timedelta(days=7 * i) for i in range(262)]
        self.assertEqual(choose_origins(pool, 8), choose_origins(pool[::-1], 8))
        self.assertEqual(choose_origins(pool, 64)[::63], [pool[0], pool[-1]])

    def test_fuel_null_and_common_sensitivity(self):
        schema = ("origin_date date, state_id string, padd_id string, unemployment double, cpi double, "
                  "unemployment_month date, unemployment_vintage date, cpi_month date, cpi_vintage date, "
                  "fuel_price double, fuel_observation_date date, fuel_available_date date, fuel_source_id string, "
                  "fuel_version string, split string")
        rows = []
        for i, split in enumerate(("train", "train", "validation", "test")):
            origin = self.start + timedelta(days=i)
            for state, padd in (("CA", "R50"), ("TX", "R30"), ("WI", "R20")):
                fuel = (None,) * 5 if i != 1 and state == "WI" else (
                    3.0, origin - timedelta(days=6), origin - timedelta(days=4), "eia", "1")
                rows.append((origin, state, padd, 4.5, 123.0, origin, origin, origin, origin, *fuel, split))
        raw = self.spark.createDataFrame(rows, schema)
        common = external_features(raw).join(raw.select("origin_date", "state_id", "split"), ["origin_date", "state_id"])
        details = {(r.origin_date, r.state_id): r for r in common.collect()}
        missing = details[(self.start, "WI")]
        self.assertEqual(missing.fuel_missing, 1)
        self.assertIsNone(missing.fuel_price)
        self.assertIsNone(missing.fuel_observation_age_days)
        self.assertIsNone(missing.fuel_release_age_days)
        observed = details[(self.start, "CA")]
        self.assertEqual((observed.fuel_missing, observed.fuel_observation_age_days, observed.fuel_release_age_days),
                         (0, 6, 4))
        self.assertFalse(observed.fuel_common_origin)
        self.assertEqual({r.split: r["count"] for r in sensitivity_rows(common).groupBy("split").count().collect()},
                         {"train": 3, "validation": 3, "test": 3})

    def test_model_allowlists_share_keys_exclude_audit_and_product_price(self):
        config = json.loads(Path("configs/m5_features.json").read_text())
        models = {name: set(cols) for name, cols in config["models"].items()}
        self.assertEqual(config["key"], KEY)
        self.assertEqual({name: len(cols) for name, cols in models.items()},
                         {"A": 24, "B": 35, "C": 28, "D": 28, "E": 43})
        self.assertEqual(models["E"], models["B"] | models["C"] | models["D"])
        for name, prefix in (("B", ("temp_", "precip_", "weather_")),
                             ("C", ("unemployment", "cpi")), ("D", ("fuel_",))):
            self.assertEqual(models[name] & models["A"], models["A"])
            self.assertTrue(all(col.startswith(prefix) for col in models[name] - models["A"]))
        excluded = {*config["excluded"], "label_sales", "origin_date", "target_date", "baseline_sales",
                    "fuel_common_origin", "fuel_available_date", "fuel_source_id"}
        self.assertFalse(models["E"] & excluded)
        self.assertFalse(any("price" in name for name in models["E"] - {"fuel_price"}))
