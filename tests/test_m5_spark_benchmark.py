"""Small contracts for Spark benchmark workloads and evidence."""
from copy import deepcopy
from datetime import date
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from scripts.run_m5_benchmark import CONFIG, execution_plan, protected_checksums, schedule, spark_for
from scripts.run_m5_etl import new_path
from src.benchmarks.m5_benchmark import (
    FORMAT_SCHEMA, check_same, format_query, join_query, signature, speedup, stats,
    summarize, throughput, validate_config, validate_plan,
)


class BenchmarkPolicyTest(unittest.TestCase):
    def test_config_and_reproducible_schedule(self):
        cfg = json.loads(CONFIG.read_text())
        validate_config(cfg)
        self.assertEqual(list(schedule(cfg)), list(schedule(cfg)))
        self.assertEqual(sum(suite == "F" for suite, _, _ in schedule(cfg)), 12)
        bad = deepcopy(cfg)
        bad["repeats"] = 2
        with self.assertRaisesRegex(ValueError, "three"):
            validate_config(bad)

    def test_repeated_stats_and_failed_trial(self):
        rows = [{"kind": "measured", "condition": "p", "status": "ok",
                 "seconds": n, "result": {}} for n in (1, 2, 3)]
        rows += [{"kind": "warmup", "condition": "p", "status": "ok", "seconds": 20},
                 {"kind": "measured", "condition": "p", "status": "failed", "seconds": 50}]
        result = summarize(rows, 3)["p"]
        self.assertEqual(result["metrics"]["seconds"], {"mean": 2, "median": 2, "stdev_sample": 1.0,
                                                       "min": 1, "max": 3})
        self.assertEqual(result["failed_count"], 1)
        self.assertTrue(result["complete"])
        self.assertFalse(summarize(rows[:2], 3)["p"]["complete"])
        self.assertIsNone(stats([1])["stdev_sample"])
        self.assertEqual(throughput(80, 4), 20)
        self.assertEqual(speedup(8, 4, 4), {"speedup": 2.0, "efficiency_pct": 50.0})

    def test_output_protection_and_input_fingerprint(self):
        with TemporaryDirectory() as name:
            base = Path(name)
            model = base / "reference"
            model.mkdir()
            output = base / "output"
            new_path(output, base)
            file = model / "predictions"
            file.write_text("frozen")
            cfg = {"protected_prediction": str(model)}
            expected = protected_checksums(cfg)
            with self.assertRaises(FileExistsError):
                new_path(model, base)
            output.mkdir()
            self.assertEqual(protected_checksums(cfg), expected)
            file.write_text("modified")
            with self.assertRaisesRegex(ValueError, "Logical result"):
                check_same(protected_checksums(cfg), expected)


class BenchmarkSparkTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.temp = TemporaryDirectory()
        cls.target = Path(cls.temp.name)
        for name in ("events", "scratch"):
            (cls.target / name).mkdir()
        config = {"spark": {"master": "local[2]", "driver_memory": "2g", "shuffle_partitions": 4, "aqe": True}}
        cls.spark = spark_for(config, "B", None, cls.target)
        cls.spark.sparkContext.setLogLevel("ERROR")
        cls.data = cls.spark.createDataFrame([
            ("d_1", date(2015, 1, 1), "CA_1", "a", "CA", "FOODS", 2, 1),
            ("d_2", date(2015, 1, 2), "WI_1", "b", "WI", "FOODS", 3, 1),
        ], FORMAT_SCHEMA)

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()
        cls.temp.cleanup()

    def test_strategies_and_recorded_settings_are_real(self):
        cal = self.spark.createDataFrame([("d_1", 1), ("d_2", 1)], "d string, calendar_week int")
        results = []
        for strategy in ("BroadcastHashJoin", "SortMergeJoin"):
            query = join_query(self.data, cal, strategy)
            results.append(signature(query.collect()))
            plan = execution_plan(query).toString()
            validate_plan(plan, strategy=strategy, partitions=4)
            with self.assertRaises(ValueError):
                validate_plan(plan, partitions=5)
        self.assertEqual(results[0], results[1])
        self.assertEqual(self.spark.conf.get("spark.sql.adaptive.enabled"), "false")
        self.assertEqual(self.spark.conf.get("spark.sql.autoBroadcastJoinThreshold"), "-1")

    def test_csv_parquet_matching_and_exact_difference(self):
        csv_path, parq = self.target / "data.csv", self.target / "data.parquet"
        self.data.write.option("header", True).csv(str(csv_path))
        self.data.write.parquet(str(parq))
        left = self.spark.read.schema(FORMAT_SCHEMA).option("header", True).csv(str(csv_path))
        right = self.spark.read.parquet(str(parq))
        for operation in ("full", "projection", "filtered"):
            first = signature(format_query(left, operation).collect())
            other = signature(format_query(right, operation).collect())
            check_same(first, other)
        altered = signature(format_query(right.filter("sales = 2"), "full").collect())
        with self.assertRaisesRegex(ValueError, "Logical result"):
            check_same(altered, signature(format_query(left, "full").collect()))
