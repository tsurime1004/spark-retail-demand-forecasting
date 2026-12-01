"""Small Spark fixtures for historical M5 preprocessing."""
from datetime import date
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from src.preprocessing.m5_etl import (
    IDS, LONG_KEY, PRICE_KEY, join_history, require_unique, sales_summary,
    to_long, validate_calendar, validate_wide,
)
from src.preprocessing.spark_session import create_spark


class M5ETLTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = create_spark("M5 ETL tests", "local[2]", "2g", 2)
        cls.spark.sparkContext.setLogLevel("ERROR")
        cls.days = ["d_1", "d_2", "d_3"]
        cls.wide = cls.spark.createDataFrame(
            [("i1", "dept", "cat", "store", "CA", 0, 3, 1),
             ("i2", "dept", "cat", "store", "CA", 2, 0, 8)],
            ", ".join([*(f"{name} string" for name in IDS), *(f"{name} int" for name in cls.days)]),
        )
        cls.calendar = cls.spark.createDataFrame(
            [("d_1", date(2011, 1, 29), 1), ("d_2", date(2011, 1, 30), 1),
             ("d_3", date(2011, 1, 31), 2)], "d string, date date, wm_yr_wk int",
        )
        cls.prices = cls.spark.createDataFrame(
            [("store", "i1", 1, Decimal("1.50"))],
            "store_id string, item_id string, wm_yr_wk int, sell_price decimal(10,2)",
        )

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_conversion(self):
        expected = {("i1", "d_1", 0), ("i1", "d_2", 3), ("i1", "d_3", 1),
                    ("i2", "d_1", 2), ("i2", "d_2", 0), ("i2", "d_3", 8)}
        for method in ("posexplode", "explode", "unpivot"):
            with self.subTest(method=method):
                long = to_long(self.wide, self.days, method, 2)
                actual = long.select("item_id", "d", "sales").collect()
                self.assertEqual({tuple(row) for row in actual}, expected)
                self.assertTrue(all(row.day_index == int(row.d[2:]) for row in long.select("d", "day_index").collect()))
                self.assertEqual(require_unique(long, LONG_KEY, method), 6)
                totals = sales_summary(long)
                self.assertEqual((totals["sales"], totals["zeros"]), (14, 2))

    def test_reject_bad_sales(self):
        validate_wide(self.wide, self.days)
        for bad in ("CAST(NULL AS INT)", "-1"):
            with self.subTest(bad=bad), self.assertRaisesRegex(ValueError, "negative"):
                validate_wide(self.wide.selectExpr(*IDS, f"{bad} AS d_1", "d_2", "d_3"), self.days)

    def test_join_and_parquet(self):
        validate_calendar(self.calendar, self.days)
        long = to_long(self.wide, self.days, "posexplode", 2)
        joined = join_history(long, self.calendar, self.prices)
        self.assertEqual(sales_summary(joined), sales_summary(long))
        self.assertEqual(joined.filter("historical_sell_price IS NULL").count(), 4)
        self.assertEqual(joined.filter("date IS NULL").count(), 0)
        with TemporaryDirectory() as directory:
            output = str(Path(directory) / "joined")
            joined.write.parquet(output)
            restored = self.spark.read.parquet(output)
            self.assertEqual(restored.schema.simpleString(), joined.schema.simpleString())
            self.assertCountEqual(restored.collect(), joined.collect())

    def test_duplicate_keys(self):
        with self.assertRaisesRegex(ValueError, "duplicate"):
            require_unique(self.prices.union(self.prices), PRICE_KEY, "prices")
        with self.assertRaisesRegex(ValueError, "duplicate"):
            validate_calendar(self.calendar.union(self.calendar.limit(1)), self.days)


if __name__ == "__main__":
    unittest.main()
