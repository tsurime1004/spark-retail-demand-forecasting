"""Tests for nested validation samples, fold isolation and common model selection."""
from copy import deepcopy
from datetime import date, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from pyspark.sql import functions as F

from scripts.run_m5_etl import new_path
from src.features.m5_features import KEY, TEST
from src.features.m5_validation_samples import nested_series
from src.models.m5_pilot import fit_preprocessor, join_examples, predictions
from src.models.m5_validation import check_origin, fold_violation, summarize_folds, train_origin_sample, winner
from src.preprocessing.spark_session import create_spark

ORIGIN = date(2015, 9, 27)
FUEL_NULLS = {name: -1 for name in ("fuel_price", "fuel_observation_age_days", "fuel_release_age_days")}


def candidate(name, wape, iterations, depth):
    return {"validation_origin": "2016-03-27", "counts": {"validation": 12},
            "config": {"gbt": {"maxIter": iterations, "maxDepth": depth}},
            "models": {model: {"overall": {"wape": wape, "mae": 0.1, "rmse": 0.2,
                                          "actual_total": 10, "absolute_error_total": wape / 10},
                              "vs_model_a": {"wape_reduction_pp": 0}}
                       for model in name}}


class ValidationPolicyTest(unittest.TestCase):
    def test_train_origin_selection_cannot_cross_fold_or_final_test(self):
        pool = [ORIGIN - timedelta(days=7 * n) for n in range(12)]
        actual = train_origin_sample(pool, ORIGIN, 12)
        self.assertEqual(max(actual), ORIGIN - timedelta(days=28))
        with self.assertRaisesRegex(ValueError, "cutoff"):
            train_origin_sample(pool, ORIGIN, 12, explicit=[ORIGIN - timedelta(days=21), ORIGIN])
        with self.assertRaisesRegex(ValueError, "final test"):
            check_origin(TEST)

    def test_common_candidate_tie_breaking_and_test_rejection(self):
        a, b = candidate("ABCDE", 70.0000005, 10, 3), candidate("ABCDE", 70.0, 20, 4)
        choice, rates = winner({"1": a, "2": b}, 0.000001)
        self.assertEqual(choice, "1")
        self.assertLess(rates["2"], rates["1"])
        with self.assertRaisesRegex(ValueError, "validation-only"):
            winner({"1": a | {"counts": {"test": 10}}}, 0.01)

    def test_pooled_wape_weights_by_actual_sales(self):
        a = candidate("A", 50.0, 10, 3)
        b = deepcopy(a)
        b["validation_origin"] = ORIGIN.isoformat()
        b["models"]["A"]["overall"].update(wape=10.0, actual_total=90, absolute_error_total=9)
        score = summarize_folds([a, b])["A"]
        self.assertEqual(score["wape"]["mean"], 30)
        self.assertEqual(score["wape"]["std_population"], 20)
        self.assertEqual(score["pooled_wape"], 14)

    def test_existing_output_is_protected(self):
        with TemporaryDirectory() as directory:
            base = Path(directory)
            new_path(base / "new", base)
            (base / "new").mkdir()
            with self.assertRaises(FileExistsError):
                new_path(base / "new", base)


class ValidationSparkTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = create_spark("Scale validation tests", "local[2]", "2g", 4)
        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_sampling_is_nested_reproducible_and_retains_prior(self):
        rows = [(f"s{i % 4}", f"item{i:02}", f"cat{i % 3}") for i in range(60)]
        schema = "store_id string, item_id string, cat_id string"
        original = self.spark.createDataFrame(rows[:5], schema)
        population = self.spark.createDataFrame(rows, schema)
        smaller = nested_series(population, original, 20, 42)
        bigger = nested_series(population.orderBy(F.desc("store_id")), original, 40, 42)
        self.assertCountEqual(smaller.collect(), nested_series(population.repartition(3), original, 20, 42).collect())
        self.assertEqual(smaller.join(bigger, ["store_id", "item_id"], "left_anti").count(), 0)
        self.assertEqual(original.join(smaller, ["store_id", "item_id"], "left_anti").count(), 0)

    def test_fold_boundaries_use_entire_training_horizon(self):
        rows = [(ORIGIN - timedelta(days=28), "train", 28), (ORIGIN - timedelta(days=27), "train", 1),
                (ORIGIN, "validation", 28), (TEST, "test", 1)]
        data = self.spark.createDataFrame([
            (i, day, split, horizon, day + timedelta(days=horizon)) for i, (day, split, horizon) in enumerate(rows)
        ], "id int, origin_date date, split string, horizon int, target_date date")
        self.assertEqual({r.id for r in data.filter(fold_violation(ORIGIN)).collect()}, {1, 3})

    def test_fold_sensitive_models_use_same_keys_and_train_only_encoding(self):
        rows = [
            (ORIGIN - timedelta(days=35), "train", False, "unproved"),
            (ORIGIN - timedelta(days=28), "train", True, "known"),
            (ORIGIN, "validation", False, "held_out"),
            (TEST, "test", True, "final"),
        ]
        frame = self.spark.createDataFrame([
            (day, "store", "item", 1, day + timedelta(days=1), split, "CA", group, 1, day, common, 3.0, 6, 2, 1)
            for day, split, common, group in rows
        ], "origin_date date, store_id string, item_id string, horizon int, target_date date, split string, "
           "state_id string, cat_id string, baseline_sales int, baseline_reference_date date, fuel_common_origin boolean, "
           "fuel_price double, fuel_observation_age_days int, fuel_release_age_days int, label_sales int")
        features, labels = frame.drop("label_sales"), frame.select(*KEY, "target_date", "split", "label_sales")
        common = join_examples(features, labels, list(FUEL_NULLS), ORIGIN, fuel_common=True)
        self.assertEqual({row.cat_id for row in common.collect()}, {"known", "held_out"})
        fit, levels = fit_preprocessor(common, ["cat_id"], FUEL_NULLS, 32)
        self.assertEqual(levels, {"cat_id": 1})
        encoded = fit.transform(common)
        self.assertEqual({row.cat_id: row.idx_cat_id for row in encoded.collect()}, {"known": 0, "held_out": 1})
        self.assertEqual(predictions(encoded, "baseline_sales", ORIGIN).select("cat_id").first()[0], "held_out")
