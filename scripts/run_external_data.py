"""Build external Parquet dimensions and origin-level availability."""
import argparse
import json
from pathlib import Path
import math

from pyspark.sql import Window, functions as F

from scripts.run_m5_etl import new_path
from src.ingestion.download_fuel_archive import releases
from src.preprocessing.external_data import (
    CITY_STATES, WEATHER_COLS, availability, economics_table, forecast_origins, fuel_table,
    state_mapping, weather_tables,
)
from src.preprocessing.m5_etl import require_unique
from src.preprocessing.spark_session import create_spark


def write_table(spark, root, name, frame, keys):
    rows = require_unique(frame, keys, name)
    path = root / name
    frame.coalesce(1).write.mode("errorifexists").parquet(str(path))
    restored = spark.read.parquet(str(path))
    if (rows != require_unique(restored, keys, name)
            or restored.schema.simpleString() != frame.schema.simpleString()
            or restored.exceptAll(frame).count()):
        raise ValueError(f"Parquet verification failed: {name}")
    return restored, {"rows": rows, "bytes": sum(p.stat().st_size for p in path.glob("*.parquet")),
                      "schema": restored.schema.simpleString(), "path": str(path)}


def weather_check(raw, state):
    report = []
    for region in ("CA", "TX", "WI"):
        cities = [city for city, region_id in CITY_STATES.items() if region == region_id]
        for day in ("2010-01-01", "2016-03-27", "2016-05-22"):
            parts = []
            for city in cities:
                land = json.loads((raw / f"{city}.json").read_text())["daily"]
                era5 = json.loads((raw / f"{city}_era5.json").read_text())["daily"]
                i = land["time"].index(day)
                if day != era5["time"][i]:
                    raise ValueError("Archive date arrays differ")
                parts.append((land["temperature_2m_mean"][i], land["temperature_2m_max"][i],
                              era5["precipitation_sum"][i]))
            row = state.filter((F.col("state_id") == region) & (F.col("date") == day)).first()
            for col, values in zip(WEATHER_COLS, zip(*parts), strict=True):
                if not math.isclose(row[col], math.fsum(values) / 3, abs_tol=1e-9):
                    raise ValueError("Independent city-file aggregate comparison failed")
            report.append(row.asDict())
    return report


def audit_fuel(fuel, current):
    key = ["padd_id", "observation_date"]
    require_unique(current, key, "current EIA")
    sequence = Window.partitionBy(*key).orderBy("available_date", "version")
    comparisons = (fuel.withColumn("prev", F.lag("price").over(sequence))
                   .groupBy(*key).agg(F.count("*").alias("report_versions"),
                                      F.min("available_date").alias("first_evidence"),
                                      F.count(F.when(F.col("price") != F.col("prev"), 1)).alias("revision_steps")))
    mismatches = (fuel.join(current, key).filter("price <> current_price").groupBy(*key)
                  .agg(F.count("*").alias("differing_report_rows")))
    rows = (current.join(comparisons, key, "left").join(mismatches, key, "left")
            .groupBy("padd_id").agg(
                F.count("*").alias("expected_weeks"),
                F.count("first_evidence").alias("proved_by_report"),
                F.min(F.when(F.col("first_evidence").isNotNull(), F.col("observation_date"))).alias("first_week"),
                F.max(F.when(F.col("first_evidence").isNotNull(), F.col("observation_date"))).alias("last_week"),
                F.min("first_evidence").alias("earliest_report"),
                F.count(F.when(F.col("revision_steps") > 0, 1)).alias("revised_weeks"),
                F.sum("revision_steps").alias("revision_steps"),
                F.count("differing_report_rows").alias("weeks_differ_from_current"),
                F.coalesce(F.sum("differing_report_rows"), F.lit(0)).alias("report_rows_differ_from_current")))
    gaps = current.join(comparisons, key, "left_anti").orderBy(*key).collect()
    return [row.asDict() for row in rows.orderBy("padd_id").collect()], [row.asDict() for row in gaps]


def check_availability(spark, table, m5):
    future = ("weather_date > origin_date OR (unemployment_vintage >= origin_date) "
              "OR (cpi_vintage >= origin_date) OR fuel_available_date >= origin_date "
              "OR fuel_observation_date > origin_date")
    if table.filter(future).count():
        raise ValueError("Future value in availability snapshot")
    coverage = table.groupBy("split", "state_id").agg(
        F.count("*").alias("origins"), F.count("weather_date").alias("weather"),
        F.count("unemployment").alias("unemployment"), F.count("cpi").alias("cpi"),
        F.count("fuel_price").alias("fuel"),
        F.max(F.datediff("origin_date", "fuel_observation_date")).alias("max_fuel_age_days"))
    examples = table.filter("origin_date IN ('2011-02-27', '2012-01-08', '2016-03-27', '2016-04-24')")
    sample = (spark.read.parquet(str(m5))
              .filter("item_id = 'HOBBIES_1_001' AND store_id IN ('CA_1','TX_1','WI_1') "
                      "AND date IN ('2011-02-28','2016-03-28','2016-04-25')")
              .select("store_id", "item_id", "state_id", "date", "sales")
              .withColumn("origin_date", F.date_sub("date", 1)))
    before = require_unique(sample, ["store_id", "item_id", "date"], "M5 sample")
    joined = sample.join(F.broadcast(table), ["state_id", "origin_date"], "left")
    after = require_unique(joined, ["store_id", "item_id", "date"], "M5 sample joined")
    if (before != 9 or after != before or joined.filter(future).count()
            or joined.filter("weather_date IS NULL OR unemployment IS NULL OR cpi IS NULL").count()
            or joined.filter("state_id = 'CA' AND padd_id <> 'R50' OR state_id = 'TX' AND padd_id <> 'R30' "
                             "OR state_id = 'WI' AND padd_id <> 'R20'").count()):
        raise ValueError("Unexpected sample join or external mapping")
    return ([r.asDict() for r in coverage.orderBy("split", "state_id").collect()],
            [r.asDict() for r in examples.orderBy("origin_date", "state_id").collect()],
            [r.asDict() for r in joined.select("store_id", "date", "origin_date", "padd_id", "fuel_price").collect()])


def run(spark, args):
    raw = Path("data/raw")
    tables = {}
    city, weather = weather_tables(spark, raw / "weather")
    _, tables["weather_city_daily"] = write_table(spark, args.output, "weather_city_daily", city, ["city_id", "date"])
    weather, tables["weather_state_daily"] = write_table(spark, args.output, "weather_state_daily", weather, ["state_id", "date"])
    weather_examples = weather_check(raw / "weather", weather)
    economics, economics_audit = economics_table(spark, raw / "economics")
    economics, tables["economics_vintage"] = write_table(
        spark, args.output, "economics_vintage", economics, ["series_id", "observation_month", "valid_from"])
    fuel, current = fuel_table(spark, raw / "fuel")
    fuel, tables["fuel_publication"] = write_table(
        spark, args.output, "fuel_publication", fuel,
        ["padd_id", "observation_date", "available_date", "source_id", "version"])
    fuel_coverage, missing = audit_fuel(fuel, current)
    latest = availability(forecast_origins(spark), state_mapping(spark), weather, economics, fuel)
    latest, tables["origin_state_availability"] = write_table(
        spark, args.output, "origin_state_availability", latest, ["origin_date", "state_id"])
    coverage, origins, joined = check_availability(spark, latest, args.m5)
    archive = raw / "fuel/wpsr_archive"
    dates = releases((archive / "index.html").read_bytes())
    saved = sorted(archive.glob("*_table14.csv"))
    return {"tables": tables, "weather_samples": weather_examples, "economics": economics_audit,
            "fuel_coverage": fuel_coverage, "missing_fuel_weeks": missing, "origin_coverage": coverage,
            "origins": origins, "m5_sample": joined, "archive": {
                "listed": len(dates), "reports": len(saved), "first_report": saved[0].name[:10],
                "last_report": saved[-1].name[:10], "bytes": sum(p.stat().st_size for p in saved),
                "missing_reports": [day for day in dates if not (archive / f"{day}_table14.csv").exists()],
            }}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--m5", type=Path, default=Path("data/processed/m5_history_task032"))
    args = parser.parse_args()
    new_path(args.output, Path("data/processed"))
    args.output.mkdir(parents=True)
    spark = create_spark("External data dimensions", "local[4]", "4g", 8)
    try:
        report = run(spark, args)
        (args.output / "validation.json").write_text(json.dumps(report, indent=2, default=str) + "\n")
        print(json.dumps(report["tables"], indent=2, default=str))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
