"""Regression tests for external availability at an origin."""
from datetime import date
import unittest

from pyspark.sql import functions as F

from src.preprocessing.external_data import asof_economics, asof_fuel, asof_weather, state_mapping
from src.preprocessing.spark_session import create_spark


def d(value):
    return date.fromisoformat(value)


class ExternalDataTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = create_spark("External availability tests", "local[2]", "2g", 4)
        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_weather_excludes_changed_future_days(self):
        query = self.spark.createDataFrame([(d("2016-04-24"), "CA")], "origin_date date, state_id string")
        weather = self.spark.createDataFrame([
            ("CA", d("2016-04-24"), 12.0, 20.0, 0.0),
            ("CA", d("2016-04-25"), 13.0, 21.0, 4.0),
        ], "state_id string, date date, temp_mean_c double, temp_max_c double, precip_mm double")
        changed = weather.withColumn("temp_mean_c", F.when(F.col("date") > d("2016-04-24"), 99.0)
                                     .otherwise(F.col("temp_mean_c")))
        before = asof_weather(query, weather).first()
        self.assertEqual(before.weather_date, d("2016-04-24"))
        self.assertEqual(before.temp_mean_c, 12.0)
        self.assertEqual(before, asof_weather(query, changed).first())

    def test_economics_release_and_revision_boundaries(self):
        query = self.spark.createDataFrame(
            [(d(f"2016-03-{n:02}"), "CAUR") for n in (5, 6, 10, 11)],
            "origin_date date, series_id string")
        vintages = self.spark.createDataFrame([
            ("CAUR", d("2016-02-01"), d("2016-03-05"), d("2016-03-09"), 5.5),
            ("CAUR", d("2016-02-01"), d("2016-03-10"), None, 5.4),
        ], "series_id string, observation_month date, valid_from date, valid_to date, value double")
        values = [row.value for row in asof_economics(query, vintages).orderBy("origin_date").collect()]
        self.assertEqual(values, [None, 5.5, 5.5, 5.4])
        earlier = query.filter("origin_date = '2016-03-10'")
        changed = vintages.withColumn("value", F.when(F.col("valid_to").isNull(), 99.0).otherwise(F.col("value")))
        self.assertEqual(asof_economics(earlier, changed).first().value, 5.5)

    def test_fuel_boundaries_missing_proof_and_versions(self):
        schema = ("padd_id string, observation_date date, available_date date, price double, "
                  "source_id string, version string, release_evidence string, source_url string, sha256 string")
        def row(observed, available, price, version="v1", evidence="official_report"):
            return ("R50", d(observed), d(available) if available else None, price,
                    "report", version, evidence, "https://www.eia.gov/report", "checksum")
        vintages = self.spark.createDataFrame([
            row("2016-04-11", "2016-04-13", 2.3),
            row("2016-04-18", "2016-04-20", 2.5),
            row("2016-04-18", "2016-04-20", 2.6, "v2"),
            row("2016-04-18", "2016-04-21", 2.7, "v3"),
            row("2016-04-25", "2016-04-22", 9.0),
            row("2016-04-18", "2016-04-19", 7.0, evidence="unverified"),
            row("2016-04-18", None, 8.0),
        ], schema)
        query = self.spark.createDataFrame(
            [(d(f"2016-04-{n:02}"), "R50") for n in (13, 20, 21, 24)], "origin_date date, padd_id string")
        values = [r.price for r in asof_fuel(query, vintages).orderBy("origin_date").collect()]
        self.assertEqual(values, [None, 2.3, 2.6, 2.7])
        selected = query.filter("origin_date = '2016-04-21'")
        changed = vintages.withColumn("price", F.when(F.col("available_date") >= d("2016-04-21"), 99.0)
                                       .otherwise(F.col("price")))
        self.assertEqual(asof_fuel(selected, changed).first().price, 2.6)

    def test_region_mapping_preserves_left_join_rows(self):
        mapping = state_mapping(self.spark)
        self.assertEqual({r.state_id: r.padd_id for r in mapping.collect()}, {"CA": "R50", "TX": "R30", "WI": "R20"})
        sales = self.spark.createDataFrame([("CA", 1), ("TX", 2), ("WI", 3), ("other", 4)], "state_id string, id int")
        restored = sales.join(mapping, "state_id", "left").orderBy("id").collect()
        self.assertEqual([r.id for r in restored], [1, 2, 3, 4])
        self.assertEqual([r.padd_id for r in restored], ["R50", "R30", "R20", None])
