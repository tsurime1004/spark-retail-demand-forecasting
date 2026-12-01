"""Validate M5 and write a bounded historical ETL sample."""
import argparse
import json
from pathlib import Path
from time import perf_counter

from pyspark import StorageLevel
from pyspark.sql import functions as F

from src.preprocessing.m5_etl import (
    CALENDAR_SCHEMA, DAYS, PRICE_KEY, PRICE_SCHEMA, SALES_SCHEMA, SERIES, IDS,
    join_history, read_csv, require_unique, sales_summary, stratified_sample,
    to_long, validate_calendar, validate_wide, wide_summary,
)
from src.preprocessing.spark_session import create_spark


def log(stage, **values):
    print(json.dumps({"stage": stage, **values}, default=str), flush=True)


def run(spark, args):
    began = perf_counter()
    sales = read_csv(spark, args.raw / "sales_train_evaluation.csv", SALES_SCHEMA)
    calendar = read_csv(spark, args.raw / "calendar.csv", CALENDAR_SCHEMA)
    prices = read_csv(spark, args.raw / "sell_prices.csv", PRICE_SCHEMA)
    series = require_unique(sales, SERIES, "sales")
    require_unique(sales, ["id"], "sales")
    validate_calendar(calendar, DAYS)
    price_rows = require_unique(prices, PRICE_KEY, "prices")
    if prices.filter(F.col("sell_price").isNull() | (F.col("sell_price") <= 0)).limit(1).count():
        raise ValueError("Missing or invalid raw selling price")
    validate_wide(sales, DAYS)
    log("input_validation", series=series, prices=price_rows, seconds=perf_counter() - began)

    sample = stratified_sample(sales, args.sample_size).persist(StorageLevel.MEMORY_AND_DISK)
    require_unique(sample, SERIES, "sample")
    strata = sample.groupBy("state_id", "store_id", "cat_id").count().orderBy("state_id", "store_id", "cat_id")
    composition = [row.asDict() for row in strata.collect()]
    sample_size = sum(row["count"] for row in composition)
    if sample_size != args.sample_size or sample_size >= series:
        raise ValueError("Expected a bounded sample of the requested size")
    expected = wide_summary(sample, DAYS)
    check_days = [DAYS[index] for index in (0, 127, 128, 255, 256, len(DAYS) - 1)]
    reference_cells = sample.unpivot(IDS, check_days, "d", "sales").select(*IDS, "d", "sales")
    log("sample", series=sample_size, days=len(DAYS), composition=composition, **expected)

    reference = None
    for method, block in (("posexplode", 128), ("posexplode", 256), ("explode", 0), ("unpivot", 0)):
        start = perf_counter()
        long = to_long(sample, DAYS, method, block)
        stats = sales_summary(long)
        seconds = perf_counter() - start
        if (stats["rows"] != sample_size * len(DAYS) or stats["invalid"]
                or stats["keys"] != stats["rows"] or stats["days"] != len(DAYS)
                or any(stats[key] != expected[key] for key in expected)):
            raise ValueError(f"Conversion failed invariants: {method} {block}")
        if reference is not None and reference != stats:
            raise ValueError("Conversion does not agree with the reference")
        reference = stats
        observed = long.filter(F.col("d").isin(check_days)).select(*IDS, "d", "sales")
        if reference_cells.exceptAll(observed).limit(1).count():
            raise ValueError("Converted rows do not agree with Wide sample cells")
        log("conversion", method=method, block_size=block, seconds=seconds,
            checked_cells=sample_size * len(check_days), **stats)

    start = perf_counter()
    long = to_long(sample, DAYS, "posexplode", args.block_size)
    sample_prices = prices.join(F.broadcast(sample.select(*SERIES)), SERIES, "left_semi")
    joined = join_history(long, calendar, sample_prices).persist(StorageLevel.MEMORY_AND_DISK)
    joined_stats = sales_summary(joined)
    if joined_stats != reference:
        raise ValueError("Left Join changed the original sales rows or values")
    missing = F.col("historical_sell_price").isNull()
    quality = joined.agg(
        F.count(F.when(F.col("date").isNull(), 1)).alias("calendar_missing"),
        F.count(F.when(missing, 1)).alias("price_missing"),
        F.count(F.when(missing & (F.col("sales") == 0), 1)).alias("missing_on_zero"),
        F.count(F.when(missing & (F.col("sales") > 0), 1)).alias("missing_on_positive"),
    ).first().asDict()
    if quality["calendar_missing"]:
        raise ValueError("Calendar Left Join has missing dates")
    first_sale = joined.groupBy(*SERIES).agg(
        F.min(F.when(F.col("sales") > 0, F.col("date"))).alias("first_sale_date"),
        F.min(F.when(F.col("sales") > 0, F.col("wm_yr_wk"))).alias("first_sale_week"),
    )
    first_price = sample_prices.groupBy(*SERIES).agg(F.min("wm_yr_wk").alias("first_price_week"))
    timing = (first_sale.join(first_price, SERIES, "left")
              .withColumn("relation",
                    F.when(F.col("first_price_week").isNull(), "no_price")
                    .when(F.col("first_sale_week").isNull(), "no_positive_sale")
                    .when(F.col("first_price_week") < F.col("first_sale_week"), "price_before_sale")
                    .when(F.col("first_price_week") > F.col("first_sale_week"), "price_after_sale")
                    .otherwise("same_week")))
    relations = {row.relation: row["count"] for row in timing.groupBy("relation").count().collect()}
    log("join", seconds=perf_counter() - start, **joined_stats, **quality,
        price_missing_ratio=quality["price_missing"] / joined_stats["rows"], first_price_relations=relations)

    start = perf_counter()
    physical = joined.coalesce(args.output_files)
    physical.write.mode("errorifexists").parquet(str(args.output))
    restored = spark.read.parquet(str(args.output))
    if restored.schema.simpleString() != joined.schema.simpleString() or sales_summary(restored) != joined_stats:
        raise ValueError("Parquet readback changed the schema or sales totals")
    if (restored.filter(missing).count() != quality["price_missing"]
            or restored.exceptAll(joined).limit(1).count()):
        raise ValueError("Parquet readback changed historical data or null prices")
    files = sorted(args.output.glob("*.parquet"))
    log("parquet", seconds=perf_counter() - start, files=len(files),
        bytes=sum(f.stat().st_size for f in files), file_bytes=[f.stat().st_size for f in files],
        directory_partition_columns=[], schema=restored.schema.simpleString())
    joined.unpersist()
    sample.unpersist()
    log("finished", seconds=perf_counter() - began)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--raw", type=Path, default=Path("data/raw/m5"))
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--sample-size", type=int, default=300)
    parser.add_argument("--block-size", type=int, choices=(128, 256), default=256)
    parser.add_argument("--output-files", type=int, default=2)
    parser.add_argument("--master", default="local[8]")
    parser.add_argument("--driver-memory", default="12g")
    parser.add_argument("--shuffle-partitions", type=int, default=32)
    parser.add_argument("--aqe", action=argparse.BooleanOptionalAction, default=True)
    args = parser.parse_args()
    interim = Path("data/interim").resolve()
    processed = Path("data/processed").resolve()
    if not 1 <= args.sample_size <= 304 or min(args.output_files, args.shuffle_partitions) < 1:
        parser.error("Sample size must be 1–304 and file and shuffle counts must be positive")
    if not any(base in args.output.resolve().parents for base in (interim, processed)):
        parser.error("Output must be a new sample directory under data/interim or data/processed")
    if args.output.exists():
        parser.error("Output already exists")
    spark = create_spark("M5 sample ETL", args.master, args.driver_memory, args.shuffle_partitions, args.aqe)
    jvm_pid = spark.sparkContext._jvm.java.lang.ProcessHandle.current().pid()
    log("spark", version=spark.version, master=spark.sparkContext.master,
        driver_memory=spark.sparkContext.getConf().get("spark.driver.memory"),
        shuffle=spark.conf.get("spark.sql.shuffle.partitions"), aqe=spark.conf.get("spark.sql.adaptive.enabled"))
    try:
        run(spark, args)
    finally:
        status = Path(f"/proc/{jvm_pid}/status")
        if status.is_file():
            high_water = next((line.split()[1] for line in status.read_text().splitlines()
                               if line.startswith("VmHWM:")), None)
            log("jvm_resources", peak_rss_kib=int(high_water) if high_water else None)
        spark.stop()


if __name__ == "__main__":
    main()
