"""Create bounded shared M5 feature and label tables."""
import argparse
import json
import os
from pathlib import Path
import resource
import shutil
import threading
from time import monotonic

from pyspark import StorageLevel
from pyspark.sql import functions as F, types as T

from scripts.run_external_data import write_table
from scripts.run_m5_etl import GIB, monitor, new_path
from src.features.m5_features import (
    KEY, build_labels, choose_origins, expand_features, external_features, refit_rows,
    sales_at_origins, sensitivity_rows, split_violation, weather_at_origins,
)
from src.preprocessing.external_data import availability, state_mapping
from src.preprocessing.m5_etl import IDS, SERIES, read_csv, CALENDAR_SCHEMA, require_unique
from src.preprocessing.spark_session import create_spark


def assert_empty(frame, message):
    if frame.limit(1).count():
        raise ValueError(message)


def validate_snapshot(spark, external, weather, origins, snapshot):
    city = spark.read.parquet(str(external / "weather_city_daily"))
    if city.count() != 21006:
        raise ValueError("Unexpected city weather count")
    economics = spark.read.parquet(str(external / "economics_vintage"))
    fuel = spark.read.parquet(str(external / "fuel_publication"))
    projected = availability(origins.select("origin_date", "split"), state_mapping(spark), weather, economics, fuel)
    cols = ["origin_date", "state_id", "padd_id", "weather_date", "unemployment", "cpi",
            "unemployment_vintage", "cpi_vintage", "fuel_price", "fuel_observation_date",
            "fuel_available_date", "fuel_source_id", "fuel_version"]
    assert_empty(snapshot.select(*cols).exceptAll(projected.select(*cols)), "Stored As-of snapshot differs from source")
    assert_empty(projected.select(*cols).exceptAll(snapshot.select(*cols)), "Stored As-of snapshot lacks source rows")


def profile_features(features, candidates):
    kinds = {field.name: field.dataType for field in features.schema.fields}
    aggregates = []
    for name in candidates:
        value = F.col(name)
        numeric = isinstance(kinds[name], T.NumericType)
        invalid = F.isnan(value.cast("double")) | (F.abs(value.cast("double")) == float("inf"))
        terms = [F.count(F.when(value.isNull(), 1)).alias("nulls"), F.min(value).alias("min"),
                 F.max(value).alias("max")]
        if numeric:
            terms.extend([F.avg(value).alias("mean"), F.count(F.when(invalid, 1)).alias("non_finite")])
        aggregates.append(F.struct(*terms).alias(name))
    rows = [row.asDict(recursive=True) for row in features.groupBy("split").agg(*aggregates).collect()]
    if any(stats.get("non_finite") for row in rows for name, stats in row.items() if name != "split"):
        raise ValueError("NaN or infinite feature")
    return rows


def run(spark, args):
    began = monotonic()
    m5 = Path("data/processed/m5_history_task032")
    external = Path("data/processed/task033_external")
    sample = spark.read.parquet("data/interim/m5_etl_sample_task031_final").select(*SERIES).distinct()
    if sample.count() != 300:
        raise ValueError("The Task 03-1 exact sample must have 300 series")
    history = (spark.read.parquet(str(m5)).select(*IDS, "date", "day_index", "sales")
               .join(F.broadcast(sample), SERIES, "left_semi").persist(StorageLevel.MEMORY_AND_DISK))
    if history.count() != 582300:
        raise ValueError("Incomplete sampled M5 history")
    archived = spark.read.parquet(str(external / "origin_state_availability"))
    catalog = archived.select("origin_date", "split").distinct()
    pool = [r.origin_date for r in catalog.filter("split = 'train'").collect()]
    if len(pool) != 262:
        raise ValueError("Training candidate size changed")
    selected = choose_origins(pool, {"A": 8, "B": 64}[args.stage])
    origins = catalog.filter((F.col("origin_date").isin(selected)) | F.col("split").isin("validation", "test"))
    if args.include_refit:
        origins = origins.unionByName(catalog.filter("split = 'refit'"))
    selected_snapshot = archived.join(F.broadcast(origins.select("origin_date")), "origin_date")
    weather = spark.read.parquet(str(external / "weather_state_daily"))
    validate_snapshot(spark, external, weather, origins, selected_snapshot)
    # Audit-only calendar candidates are separate from the model input and output tables.
    calendar = read_csv(spark, Path("data/raw/m5/calendar.csv"), CALENDAR_SCHEMA)
    require_unique(calendar, ["date"], "target calendar")
    volume = (catalog.filter("split = 'refit'").orderBy("origin_date").collect())
    metadata = {"train_candidates": sorted(pool), "selected_train": selected,
                "extra_refit_origins": [row.origin_date for row in volume]}
    start = monotonic()
    sales = sales_at_origins(history, origins)
    wx = weather_at_origins(weather, origins)
    ext = external_features(selected_snapshot)
    anchors = (sales.join(F.broadcast(wx), ["state_id", "origin_date"], "left")
               .join(F.broadcast(ext), ["state_id", "origin_date"], "left"))
    features = expand_features(anchors).persist(StorageLevel.MEMORY_AND_DISK)
    config = json.loads(Path("configs/m5_features.json").read_text())
    candidates = sorted({name for columns in config["models"].values() for name in columns})
    if not set(candidates) <= set(features.columns) or set(config["excluded"]) & set(features.columns):
        raise ValueError("Model allowlist mismatch")
    assert_empty(features.filter(split_violation()), "Invalid split or horizon")
    assert_empty(features.filter(
        "baseline_reference_date > origin_date OR baseline_sales IS NULL OR "
        "weather_observation_date IS NULL OR weather_observation_date > origin_date OR "
        "cpi IS NULL OR unemployment IS NULL OR cpi_vintage >= origin_date OR "
        "unemployment_vintage >= origin_date OR fuel_observation_date > origin_date OR "
        "fuel_available_date >= origin_date OR fuel_missing IS NULL OR "
        "fuel_missing <> CAST(fuel_price IS NULL AS INT) OR "
        "(fuel_missing = 0 AND (fuel_observation_date IS NULL OR fuel_available_date IS NULL "
        "OR fuel_source_id IS NULL OR fuel_version IS NULL))"), "Origin availability check failed")
    assert_empty(features.select("target_date").distinct().join(calendar.selectExpr("date AS target_date"),
                                                                "target_date", "left_anti"), "Unknown target day")
    features, feature_info = write_table(spark, args.output, "features", features, KEY)
    feature_seconds = monotonic() - start

    start = monotonic()
    labels = build_labels(features, history).persist(StorageLevel.MEMORY_AND_DISK)
    assert_empty(labels.filter(split_violation() | F.col("label_sales").isNull() | (F.col("label_sales") < 0)),
                 "Invalid labels or split")
    labels, label_info = write_table(spark, args.output, "labels", labels, KEY)
    if feature_info["rows"] != label_info["rows"]:
        raise ValueError("Feature and label row counts differ")
    label_seconds = monotonic() - start
    joined = labels.join(features.select(*KEY, "state_id", "cat_id", "fuel_common_origin", "fuel_missing"), KEY)
    by_horizon = joined.groupBy("split", "horizon").count()
    split_counts = {
        r.split: r["count"] for r in origins.groupBy("split").count().collect()
    }
    horizon_quality = []
    for r in by_horizon.orderBy("split", "horizon").collect():
        if r["count"] != split_counts[r.split] * 300:
            raise ValueError("Wrong horizon count")
        horizon_quality.append(r.asDict())
    if len(horizon_quality) != 28 * len(split_counts) or feature_info["rows"] != 8400 * sum(split_counts.values()):
        raise ValueError("Horizon or total count mismatch")
    quality = joined.groupBy("split").agg(
        F.count("*").alias("rows"), F.countDistinct(*SERIES).alias("series"),
        F.countDistinct("origin_date").alias("origins"),
        F.avg((F.col("label_sales") == 0).cast("double")).alias("zero_ratio"),
        F.avg("fuel_missing").alias("fuel_missing_ratio"),
        F.sum("fuel_missing").alias("fuel_missing_rows"),
        F.min("target_date").alias("first_target"), F.max("target_date").alias("last_target"))
    group_stats = joined.groupBy("split", "state_id", "cat_id").count()
    metadata.update({
        "tables": [feature_info, label_info], "feature_seconds": feature_seconds, "label_seconds": label_seconds,
        "elapsed_seconds": monotonic() - began, "split_counts": [r.asDict() for r in quality.collect()],
        "horizon_counts": horizon_quality, "distribution": [r.asDict() for r in group_stats.collect()],
        "feature_quality": profile_features(features, candidates),
        "model_columns": config["models"], "common_rows_per_model": feature_info["rows"],
        "sensitivity_counts": [r.asDict() for r in sensitivity_rows(features).groupBy("split").count().collect()],
        "refit_rows_in_current_output_after_selection": refit_rows(features).count(),
        "all_candidate_fuel_common": archived.filter("split = 'train'").groupBy("origin_date")
           .agg(F.count("fuel_price").alias("regions")).filter("regions = 3").count(),
    })
    metadata["elapsed_seconds"] = monotonic() - began
    return metadata


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--stage", choices=("A", "B"), required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--include-refit", action="store_true")
    args = parser.parse_args()
    new_path(args.output, Path("data/processed"))
    if min(shutil.disk_usage(".").free, shutil.disk_usage("/mnt/c").free) < 30 * GIB:
        raise ValueError("Insufficient starting disk space")
    args.output.mkdir()
    events = (args.output / "events").resolve()
    scratch = (args.output / "scratch" / "spark").resolve()
    for path in (events, scratch):
        path.mkdir(parents=True)
    start = monotonic()
    spark = create_spark("M5 28-day features", "local[8]", "12g", 32, True, {
        "spark.eventLog.enabled": "true", "spark.eventLog.dir": events.as_uri(),
        "spark.eventLog.compress": "false", "spark.local.dir": str(scratch),
    })
    pid = spark.sparkContext._jvm.java.lang.ProcessHandle.current().pid()
    stop, peaks = threading.Event(), {}
    thread = threading.Thread(target=monitor, args=(args.output, args.output, pid, stop, peaks), daemon=True)
    thread.start()
    try:
        report = run(spark, args)
        if peaks.get("abort"):
            raise RuntimeError(peaks["abort"])
        report["total_seconds_before_stop"] = monotonic() - start
    finally:
        stop.set()
        thread.join()
        status = Path(f"/proc/{pid}/status")
        if status.exists():
            peaks["jvm_peak_rss_kib"] = int(next(line.split()[1] for line in status.read_text().splitlines()
                                                 if line.startswith("VmHWM:")))
        peaks["python_peak_rss_kib"] = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        spark.stop()
    report["resources"] = peaks
    from scripts.summarize_m5_etl import event_metrics
    report["events"] = event_metrics(events)
    (args.output / "validation.json").write_text(json.dumps(report, default=str, indent=2) + "\n")
    print(json.dumps({"stage": args.stage, "counts": report["split_counts"], "resources": peaks}, default=str))


if __name__ == "__main__":
    main()
