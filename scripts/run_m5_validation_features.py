"""Build train/validation-only M5 features for scale and rolling-origin experiments."""
import argparse
from datetime import date
import json
from pathlib import Path
import resource
import shutil
import threading
from time import monotonic

from pyspark import StorageLevel
from pyspark.sql import functions as F

from scripts.run_m5_etl import GIB, monitor, new_path
from scripts.run_m5_features import assert_empty, profile_features, validate_snapshot
from scripts.run_m5_model_pilot import peak_rss, watch_models
from scripts.summarize_m5_etl import event_metrics
from src.features.m5_features import (
    KEY, build_labels, expand_features, external_features, sales_at_origins, sensitivity_rows, weather_at_origins,
)
from src.features.m5_validation_samples import nested_series
from src.models.m5_validation import check_origin, fold_violation, train_origin_sample
from src.preprocessing.m5_etl import IDS, SERIES, require_unique
from src.preprocessing.spark_session import create_spark


def fingerprint(frame):
    # Two independent additive row checksums plus the row count avoid a full wide-table shuffle.
    return frame.agg(F.count("*").alias("rows"),
                     F.sum(F.xxhash64(*frame.columns).cast("decimal(38,0)")).alias("checksum"),
                     F.sum(F.xxhash64(F.lit("reload"), *frame.columns).cast("decimal(38,0)"))
                     .alias("second_checksum")).first()


def save_table(spark, frame, path, partitions):
    before = fingerprint(frame)
    frame.repartition(partitions, "origin_date", "store_id", "item_id").write.mode("errorifexists").parquet(str(path))
    restored = spark.read.parquet(str(path))
    rows = require_unique(restored, KEY, path.name)
    if (rows != before.rows or restored.schema.simpleString() != frame.schema.simpleString()
            or fingerprint(restored) != before):
        raise ValueError(f"Parquet reload mismatch: {path}")
    return restored, {"path": str(path), "rows": rows, "files": len(list(path.glob("*.parquet"))),
                      "bytes": sum(p.stat().st_size for p in path.glob("*.parquet")),
                      "schema": restored.schema.simpleString()}


def split_counts(frame):
    return {row.split: row.rows for row in frame.groupBy("split").agg(F.count("*").alias("rows")).collect()}


def distributions(frame):
    result = {}
    for keys in (("state_id",), ("cat_id",), ("store_id", "cat_id")):
        result["/".join(keys)] = [row.asDict() for row in frame.groupBy(*keys).count().orderBy(*keys).collect()]
    return result


def run(spark, args, cfg):
    history_full = spark.read.parquet("data/processed/m5_history_task032").select(*IDS, "date", "day_index", "sales")
    population = history_full.filter("date = DATE '2011-01-29'").select(*IDS)
    if require_unique(population, SERIES, "population") != 30490:
        raise ValueError("Unexpected static population")
    original = spark.read.parquet("data/interim/m5_etl_sample_task031_final").select(*SERIES).distinct()
    sample = nested_series(population, original, args.series, cfg["sample_seed"])
    sample = sample.persist(StorageLevel.MEMORY_AND_DISK)
    if require_unique(sample, SERIES, "sample") != args.series:
        raise ValueError("Incorrect nested sample size")
    assert_empty(original.join(sample, SERIES, "left_anti"), "An original sample series is missing")
    sample.write.mode("errorifexists").parquet(str(args.output / "sample"))
    # A compact, stable-order manifest records all series, without collecting the sales data.
    sample.orderBy(*SERIES).coalesce(1).write.mode("errorifexists").option("header", True).csv(
        str(args.output / "sample_csv"))
    population_counts, sample_counts = distributions(population), distributions(sample)

    external = Path("data/processed/task033_external")
    archived = spark.read.parquet(str(external / "origin_state_availability"))
    pool = [r.origin_date for r in archived.filter("split = 'train'").select("origin_date").distinct().collect()]
    explicit = [date.fromisoformat(day) for day in args.train_origins.split(",")] if args.train_origins else None
    train = train_origin_sample(pool, args.validation_origin, cfg["origin_count"], explicit)
    origin_values = [(day, "train") for day in train] + [(args.validation_origin, "validation")]
    origins = spark.createDataFrame(origin_values, "origin_date date, split string")
    snapshot = archived.join(F.broadcast(origins.select("origin_date")), "origin_date")
    weather = spark.read.parquet(str(external / "weather_state_daily"))
    validate_snapshot(spark, external, weather, origins, snapshot)
    validation_available = snapshot.filter(F.col("origin_date") == args.validation_origin).select(
        "state_id", "unemployment", "cpi", "fuel_price", "unemployment_vintage", "cpi_vintage",
        "fuel_observation_date", "fuel_available_date").orderBy("state_id").collect()
    if len(validation_available) != 3 or any(
            row.unemployment is None or row.cpi is None or row.fuel_price is None for row in validation_available):
        raise ValueError("Validation external coverage is incomplete")
    print("Availability:", [row.asDict() for row in validation_available], flush=True)
    max_target = F.date_add(F.lit(args.validation_origin), 28)
    history = (history_full.filter(F.col("date") <= max_target)
               .join(F.broadcast(sample.select(*SERIES)), SERIES, "left_semi").persist(StorageLevel.DISK_ONLY))
    history_rows = history.count()

    start = monotonic()
    anchors = (sales_at_origins(history, origins)
               .join(F.broadcast(weather_at_origins(weather, origins)), ["state_id", "origin_date"], "left")
               .join(F.broadcast(external_features(snapshot)), ["state_id", "origin_date"], "left"))
    features = expand_features(anchors).persist(StorageLevel.DISK_ONLY)
    spec = json.loads(Path("configs/m5_features.json").read_text())
    columns = sorted(set().union(*map(set, spec["models"].values())))
    if not set(columns) <= set(features.columns) or set(spec["excluded"]) & set(features.columns):
        raise ValueError("Feature contract mismatch")
    assert_empty(features.filter(fold_violation(args.validation_origin)), "Invalid feature dates or split")
    assert_empty(features.filter(
        "baseline_reference_date > origin_date OR baseline_sales IS NULL OR "
        "weather_observation_date IS NULL OR weather_observation_date > origin_date OR "
        "cpi IS NULL OR unemployment IS NULL OR cpi_vintage IS NULL OR unemployment_vintage IS NULL OR "
        "cpi_vintage >= origin_date OR unemployment_vintage >= origin_date OR "
        "fuel_observation_date > origin_date OR fuel_available_date >= origin_date OR fuel_missing IS NULL OR "
        "fuel_missing <> CAST(fuel_price IS NULL AS INT) OR "
        "(fuel_missing = 0 AND (fuel_observation_date IS NULL OR fuel_available_date IS NULL "
        "OR fuel_version IS NULL OR fuel_source_id IS NULL))"), "External availability/date violation")
    saved_features, feature_info = save_table(spark, features, args.output / "features", args.files)
    features.unpersist(blocking=True)
    features = saved_features
    feature_seconds = monotonic() - start

    start = monotonic()
    labels = build_labels(features, history).persist(StorageLevel.DISK_ONLY)
    assert_empty(labels.filter(fold_violation(args.validation_origin) | F.col("label_sales").isNull()
                               | (F.col("label_sales") < 0)), "Invalid label dates, split or values")
    saved_labels, label_info = save_table(spark, labels, args.output / "labels", args.files)
    labels.unpersist(blocking=True)
    history.unpersist(blocking=True)
    label_seconds = monotonic() - start

    first = {"train": len(train) * args.series * 28, "validation": args.series * 28}
    if split_counts(features) != first or split_counts(saved_labels) != first:
        raise ValueError(f"Incorrect split volumes; expected {first}")
    coverage = features.groupBy("origin_date", "split", "horizon").agg(F.count("*").alias("rows")).collect()
    if len(coverage) != (len(train) + 1) * 28 or any(row.rows != args.series for row in coverage):
        raise ValueError("Missing origin/horizon rows")
    quality = saved_labels.groupBy("split").agg(F.avg((F.col("label_sales") == 0).cast("double")).alias("zero_ratio"),
                                                F.min("target_date").alias("first_target"),
                                                F.max("target_date").alias("last_target")).collect()
    feature_groups = features.groupBy("split", "state_id", "cat_id").agg(
        F.count("*").alias("rows"), F.sum("fuel_missing").alias("fuel_missing_rows")).orderBy(
        "split", "state_id", "cat_id").collect()
    metrics = profile_features(features, columns)
    for row in metrics:
        if any(stats["nulls"] for col, stats in row.items() if col != "split" and col not in (
            "fuel_price", "fuel_observation_age_days", "fuel_release_age_days")):
            raise ValueError("Unexpected model feature null")
    return {"series": args.series, "history_rows": history_rows, "split_counts": first,
            "train_origins": train, "validation_origin": args.validation_origin,
            "validation_availability": [row.asDict() for row in validation_available],
            "population": population_counts, "sample": sample_counts,
            "tables": [feature_info, label_info], "feature_seconds": feature_seconds, "label_seconds": label_seconds,
            "quality": [r.asDict() for r in quality], "groups": [r.asDict() for r in feature_groups],
            "feature_quality": metrics, "origin_horizon_coverage": len(coverage),
            "sensitivity_counts": split_counts(sensitivity_rows(features))}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--series", required=True, type=int)
    parser.add_argument("--validation-origin", type=date.fromisoformat, default=date(2016, 3, 27))
    parser.add_argument("--train-origins", help="Optional comma-separated YYYY-MM-DD training origins")
    parser.add_argument("--shuffle", type=int, default=32)
    parser.add_argument("--files", type=int, default=16)
    args = parser.parse_args()
    cfg = json.loads(Path("configs/m5_model_validation.json").read_text())
    check_origin(args.validation_origin)
    if args.series not in cfg["series"].values() or not 1 <= args.files <= args.shuffle:
        parser.error("Unsupported sample size or file count")
    new_path(args.output, Path("data/processed"))
    host = Path("/mnt/c")
    if min(shutil.disk_usage(".").free, shutil.disk_usage(host).free if host.is_mount() else float("inf")) < 30 * GIB:
        raise ValueError("Insufficient starting disk space")
    args.output.mkdir()
    events, scratch = [(args.output / sub).resolve() for sub in ("events", "scratch")]
    events.mkdir()
    scratch.mkdir()
    start = monotonic()
    spark = create_spark("M5 validation features", shuffle_partitions=args.shuffle, extra_config={
        "spark.eventLog.enabled": "true", "spark.eventLog.dir": events.as_uri(), "spark.local.dir": str(scratch)})
    stop, peaks, active = threading.Event(), {}, {}
    pid = spark.sparkContext._jvm.java.lang.ProcessHandle.current().pid()
    threads = [threading.Thread(target=fn, args=data, daemon=True) for fn, data in (
        (monitor, (args.output, args.output, pid, stop, peaks)),
        (watch_models, (pid, stop, active, {"max_run_seconds": cfg["max_feature_seconds"]}, start)))]
    for thread in threads:
        thread.start()
    try:
        report = run(spark, args, cfg)
        report["total_seconds"] = monotonic() - start
    finally:
        stop.set()
        for thread in threads:
            thread.join()
        peaks["jvm_peak_rss_kib"] = peak_rss(pid, "VmHWM")
        peaks["python_peak_rss_kib"] = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        (args.output / "resources.json").write_text(json.dumps(peaks | active) + "\n")
        spark.stop()
    report.update(resources=peaks, events=event_metrics(events), shuffle=args.shuffle, output_files=args.files)
    (args.output / "feature_summary.json").write_text(json.dumps(report, default=str, indent=2) + "\n")


if __name__ == "__main__":
    main()
