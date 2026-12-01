"""Validation of scale-up constraints and reproducible sample membership."""
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from scripts.run_m5_etl import SCALES, block_groups, measure, new_path, validate_totals
from src.preprocessing.m5_etl import DAYS, IDS, SERIES, stratified_sample, to_long
from src.preprocessing.spark_session import create_spark


class M5ScaleTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = create_spark("M5 scale tests", "local[2]", "2g", 2)
        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_stratified_samples_are_reproducible_and_nested(self):
        rows = [(f"item_{i}", "dept", f"cat_{i % 3}", f"store_{i % 2}", "CA") for i in range(30)]
        frame = self.spark.createDataFrame(rows, IDS)
        def keys(wide, size):
            return {tuple(row) for row in stratified_sample(wide, size).select(*SERIES).collect()}
        sample = keys(frame, 10)
        self.assertEqual(len(sample), 10)
        self.assertEqual(sample, keys(frame.repartition(3), 10))
        self.assertTrue(sample < keys(frame, 15))

    def test_day_blocks_partition_the_full_range(self):
        for size in (128, 256):
            blocks = block_groups("posexplode", size)
            self.assertEqual([day for block in blocks for day in block], DAYS)
            self.assertTrue(all(0 < len(block) <= size for block in blocks))
        self.assertEqual(SCALES[100] * len(DAYS), 59_181_090)

    def test_full_day_quality_detects_a_duplicate_and_missing_day(self):
        base = self.spark.createDataFrame([("item", "dept", "cat", "store", "CA")], IDS)
        wide = base.selectExpr(*IDS, *(f"{i % 2} AS {day}" for i, day in enumerate(DAYS)))
        long = to_long(wide, DAYS, "posexplode", 256)
        result = measure(long)
        validate_totals(result, {"rows": 1941, "sales": 970, "zeros": 971, "series": 1})
        altered = long.filter("d <> 'd_1941'").unionByName(long.filter("d = 'd_1'"))
        with self.assertRaises(ValueError):
            validate_totals(measure(altered), {"rows": 1941, "sales": 970, "zeros": 971, "series": 1})

    def test_output_path_guard(self):
        with TemporaryDirectory() as folder:
            base = Path(folder)
            new_path(base / "sample", base)
            (base / "sample").mkdir()
            with self.assertRaises(FileExistsError):
                new_path(base / "sample", base)
            with self.assertRaises(ValueError):
                new_path(base.parent / "outside", base)
