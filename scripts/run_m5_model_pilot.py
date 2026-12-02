"""Run the Stage A or B validation-only Spark MLlib pilot."""
import argparse
from datetime import date
import json
import os
from pathlib import Path
import resource
import shutil
import signal
import threading
from time import monotonic

from pyspark import StorageLevel
from pyspark.ml import PipelineModel
from pyspark.ml.functions import vector_to_array
from pyspark.ml.regression import GBTRegressor
from pyspark.sql import functions as F

from scripts.run_m5_etl import GIB, monitor, new_path
from scripts.summarize_m5_etl import event_metrics
from src.features.m5_features import KEY, VALIDATION
from src.models.m5_pilot import assembler, compare, evaluate, fit_preprocessor, join_examples, model_columns, predictions
from src.models.m5_validation import check_origin
from src.preprocessing.m5_etl import require_unique
from src.preprocessing.spark_session import create_spark

STAGES = {"A": (67200, "AE"), "B": (537600, "ABCDE")}
OUTPUT = Path("data/processed")


def json_write(path, data):
    path.write_text(json.dumps(data, ensure_ascii=False, indent=2, allow_nan=False) + "\n", encoding="utf-8")


def directory_bytes(path):
    return sum(file.stat().st_size for file in path.rglob("*") if file.is_file())


def peak_rss(pid, field="VmRSS"):
    status = Path(f"/proc/{pid}/status")
    if status.exists():
        return next((int(line.split()[1]) for line in status.read_text().splitlines()
                     if line.startswith(f"{field}:")), None)
    return None


def watch_models(pid, stop, active, config, start):
    while not stop.is_set():
        segment = active.get("segment")
        now = monotonic()
        if now - start > config["max_run_seconds"] or (
                segment and now - segment["start"] > config["max_model_seconds"]):
            active["abort"] = "Pilot time limit exceeded"
            os.kill(pid, signal.SIGTERM)
            return
        if segment:
            rss = peak_rss(pid)
            if rss is not None:
                segment["jvm_sampled_rss_kib"] = max(segment.get("jvm_sampled_rss_kib", 0), rss)
        stop.wait(1)


def metrics_by_model(events, names):
    stages = {}
    results = {name: dict(tasks=0, failed_tasks=0, task_gc_ms=0, shuffle_read_bytes=0,
                          shuffle_write_bytes=0, memory_spill_bytes=0, disk_spill_bytes=0)
               for name in names}
    for path in sorted(events.iterdir()):
        if path.name.startswith(".") or not path.is_file():
            continue
        with path.open() as source:
            for line in source:
                row = json.loads(line)
                kind = row["Event"]
                if kind == "SparkListenerJobStart":
                    group = (row.get("Properties") or {}).get("spark.jobGroup.id")
                    if group in results:
                        for stage in row["Stage IDs"]:
                            stages.setdefault(stage, group)
                if kind != "SparkListenerTaskEnd" or row["Stage ID"] not in stages:
                    continue
                totals = results[stages[row["Stage ID"]]]
                m = row.get("Task Metrics", {})
                read = m.get("Shuffle Read Metrics", {})
                totals["tasks"] += 1
                totals["failed_tasks"] += row.get("Task End Reason", {}).get("Reason") != "Success"
                totals["task_gc_ms"] += m.get("JVM GC Time", 0)
                totals["shuffle_read_bytes"] += read.get("Remote Bytes Read", 0) + read.get("Local Bytes Read", 0)
                totals["shuffle_write_bytes"] += m.get("Shuffle Write Metrics", {}).get("Shuffle Bytes Written", 0)
                totals["memory_spill_bytes"] += m.get("Memory Bytes Spilled", 0)
                totals["disk_spill_bytes"] += m.get("Disk Bytes Spilled", 0)
    return results


def score_and_save(frame, validation, location, series_count):
    if (require_unique(frame, KEY, "validation predictions") != series_count * 28
            or frame.join(validation.select(*KEY), KEY, "left_anti").limit(1).count()
            or frame.filter("prediction IS NULL OR isnan(raw_prediction) OR abs(raw_prediction) = double('Infinity')")
            .limit(1).count()):
        raise ValueError("Invalid validation predictions")
    overall = evaluate(frame).first().asDict()
    results = {"overall": overall}
    for group in ("horizon", "state_id", "cat_id"):
        results[group] = [row.asDict() for row in evaluate(frame, group).orderBy(group).collect()]
    if len(results["horizon"]) != 28 or any(row["rows"] != series_count for row in results["horizon"]):
        raise ValueError("Invalid validation horizon coverage")
    frame.coalesce(1).write.mode("errorifexists").parquet(str(location / "predictions"))
    results["prediction_bytes"] = directory_bytes(location / "predictions")
    return results


def run_model(name, columns, categorical, params, encoded_train, encoded_valid, valid, fitted, output,
              validation_origin, series_count):
    output.mkdir()
    start = monotonic()
    if name == "SeasonalNaive":
        prediction = predictions(valid, "baseline_sales", validation_origin).persist(StorageLevel.MEMORY_AND_DISK)
        try:
            prediction.count()
            elapsed_prediction = monotonic() - start
            start = monotonic()
            return score_and_save(prediction, valid, output, series_count) | {
                "predict_seconds": elapsed_prediction, "evaluate_save_seconds": monotonic() - start}
        finally:
            prediction.unpersist(blocking=True)

    vectorizer = assembler(columns, categorical)
    train = vectorizer.transform(encoded_train).select("features", "label_sales").persist(StorageLevel.MEMORY_AND_DISK)
    valid_vectors = vectorizer.transform(encoded_valid)
    prediction = None
    try:
        summary = train.agg(F.count("*").alias("rows"),
                            F.max(F.size(vector_to_array("features"))).alias("dimension")).first()
        if summary.rows != encoded_train.count():
            raise ValueError("Vector assembly changed training count")
        dimension = summary.dimension
        vector_seconds = monotonic() - start
        start = monotonic()
        model = GBTRegressor(labelCol="label_sales", **params).fit(train)
        fit_seconds = monotonic() - start
        train.unpersist(blocking=True)
        start = monotonic()
        prediction = predictions(model.transform(valid_vectors), "prediction", validation_origin).persist(StorageLevel.MEMORY_AND_DISK)
        prediction.agg(F.sum("raw_prediction")).first()
        predict_seconds = monotonic() - start
        start = monotonic()
        scores = score_and_save(prediction, valid, output, series_count)
        evaluate_save_seconds = monotonic() - start
        start = monotonic()
        model_path = output / "model"
        PipelineModel([*fitted.stages, vectorizer, model]).save(str(model_path))
        loaded = PipelineModel.load(str(model_path))
        before = prediction.select(*KEY, "raw_prediction")
        after = predictions(loaded.transform(valid), "prediction", validation_origin).select(*KEY, "raw_prediction")
        if after.exceptAll(before).limit(1).count() or before.exceptAll(after).limit(1).count():
            raise ValueError("Reloaded model predictions changed")
        return scores | {"training_seconds": fit_seconds, "vector_seconds": vector_seconds,
                         "predict_seconds": predict_seconds, "evaluate_save_seconds": evaluate_save_seconds,
                         "model_save_reload_seconds": monotonic() - start, "vector_dimension": dimension,
                         "features": columns, "model_bytes": directory_bytes(model_path)}
    finally:
        train.unpersist(blocking=True)
        if prediction is not None:
            prediction.unpersist(blocking=True)


def run(spark, stage, output, config, active, *, source=None, series_count=300, train_origins=None,
        validation_origin=VALIDATION, sequence=None, partitions=8, fuel_common=False):
    begin = monotonic()
    spec = json.loads(Path("configs/m5_features.json").read_text())
    models = model_columns(spec, config["excluded_features"])
    columns = list(dict.fromkeys(col for model in models.values() for col in model))
    categorical = [col for col in spec["categorical"] if col in columns]
    check_origin(validation_origin)
    if source is None:
        source = OUTPUT / f"task04_stage_{stage.lower()}"
        expected, default_sequence = STAGES[stage]
        sequence = sequence or default_sequence
        train_origins = expected // (series_count * 28)
    cache = StorageLevel.DISK_ONLY if series_count > 3049 else StorageLevel.MEMORY_AND_DISK
    joined = join_examples(spark.read.parquet(str(source / "features")),
                           spark.read.parquet(str(source / "labels")), columns, validation_origin, fuel_common)
    joined = joined.repartition(partitions, *KEY).sortWithinPartitions(*KEY).persist(cache)
    groups = {row.split: row for row in joined.groupBy("split").agg(
        F.count("*").alias("rows"), F.countDistinct("origin_date").alias("origins"),
        F.countDistinct("store_id", "item_id").alias("series"),
        F.sum("fuel_missing").alias("fuel_missing_rows")).collect()}
    counts = {name: row.rows for name, row in groups.items()}
    if (counts != {"train": series_count * train_origins * 28, "validation": series_count * 28}
            or groups["train"].origins != train_origins
            or any(row.series != series_count for row in groups.values())):
        raise ValueError(f"Unexpected pilot split: {counts}")
    item_count = joined.filter("split = 'train'").select("item_id").distinct().count()
    load_seconds = monotonic() - begin
    start = monotonic()
    fitted, levels = fit_preprocessor(joined, categorical, config["fuel_nulls"], config["gbt"]["maxBins"])
    encoded = fitted.transform(joined).persist(cache)
    encoded_splits = {row.split: row["count"] for row in encoded.groupBy("split").count().collect()}
    if encoded_splits != counts or encoded.select(*KEY, "split").exceptAll(joined.select(*KEY, "split")).limit(1).count():
        raise ValueError("Preprocessing changed pilot keys")
    if encoded.filter("fuel_missing IS NULL OR fuel_missing <> CAST(fuel_price IS NULL AS INT) "
                      "OR imputed_fuel_price IS NULL OR imputed_fuel_observation_age_days IS NULL "
                      "OR imputed_fuel_release_age_days IS NULL").limit(1).count():
        raise ValueError("Fuel missing-value encoding failed")
    if series_count > 300:
        valid = joined.filter("split = 'validation'").persist(StorageLevel.MEMORY_AND_DISK)
        valid.count()
        joined.unpersist(blocking=True)
    else:
        valid = joined.filter("split = 'validation'")
    encoding_seconds = monotonic() - start
    encoded_train = encoded.filter("split = 'train'")
    encoded_valid = encoded.filter("split = 'validation'")
    report = {"stage": stage, "config": config, "counts": counts, "levels": levels, "item_count": item_count,
              "load_seconds": load_seconds, "encoding_seconds": encoding_seconds, "models": {},
              "validation_origin": validation_origin.isoformat(), "train_origins": train_origins,
              "series": series_count, "input": str(source), "series_partitions": partitions,
              "fuel_common": fuel_common, "train_fuel_missing_rows": groups["train"].fuel_missing_rows}
    for name in ["SeasonalNaive", *sequence]:
        print(f"Starting {name}", flush=True)
        spark.sparkContext.setJobGroup(name, f"pilot {name}", interruptOnCancel=True)
        segment = {"start": monotonic()}
        active["segment"] = segment
        try:
            result = run_model(name, models.get(name), categorical, config["gbt"],
                               encoded_train, encoded_valid, valid, fitted, output / name, validation_origin, series_count)
            result["pipeline_seconds"] = monotonic() - segment["start"]
            result["jvm_sampled_rss_kib"] = segment.get("jvm_sampled_rss_kib")
            report["models"][name] = result
            json_write(output / name / "validation_metrics.json", result)
            print(f"Completed {name}: {result['overall']}", flush=True)
        finally:
            active.pop("segment", None)
            spark.sparkContext.setLocalProperty("spark.jobGroup.id", None)
    for result in report["models"].values():
        result["vs_baseline"] = compare(result["overall"], report["models"]["SeasonalNaive"]["overall"])
        result["vs_model_a"] = compare(result["overall"], report["models"]["A"]["overall"])
    encoded.unpersist(blocking=True)
    valid.unpersist(blocking=True)
    joined.unpersist(blocking=True)
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--stage", choices="ABCDE", required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--source", type=Path)
    parser.add_argument("--series", type=int, default=300)
    parser.add_argument("--origins", type=int)
    parser.add_argument("--validation-origin", type=date.fromisoformat, default=VALIDATION)
    parser.add_argument("--models", choices=("AE", "ABCDE", "AEBCD", "ADE"))
    parser.add_argument("--candidate", choices="1234")
    parser.add_argument("--partitions", type=int, default=8)
    parser.add_argument("--shuffle", type=int)
    parser.add_argument("--fuel-common", action="store_true")
    args = parser.parse_args()
    if args.source and (not args.origins or not args.models):
        parser.error("--source requires --origins and --models")
    if args.stage not in STAGES and not args.source:
        parser.error("Stages C, D and E require --source")
    check_origin(args.validation_origin)
    config = json.loads(Path("configs/m5_model_pilot.json").read_text())
    if args.candidate:
        validation = json.loads(Path("configs/m5_model_validation.json").read_text())
        config["gbt"].update(validation["candidates"][args.candidate])
        config.update({k: validation[k] for k in ("max_model_seconds", "max_run_seconds")})
    if args.shuffle:
        config["spark"]["shuffle_partitions"] = args.shuffle
    new_path(args.output, OUTPUT)
    host = Path("/mnt/c")
    if min(shutil.disk_usage(OUTPUT).free, shutil.disk_usage(host).free if host.is_mount() else float("inf")) < 30 * GIB:
        raise RuntimeError("Insufficient initial disk space")
    args.output.mkdir()
    events, scratch = [(args.output / sub).resolve() for sub in ("events", "scratch")]
    events.mkdir()
    scratch.mkdir()
    start = monotonic()
    spark = create_spark(f"M5 model pilot {args.stage}", **config["spark"], extra_config={
        "spark.eventLog.enabled": "true", "spark.eventLog.dir": events.as_uri(), "spark.local.dir": str(scratch)})
    pid = spark.sparkContext._jvm.java.lang.ProcessHandle.current().pid()
    samples, active, stop = {}, {}, threading.Event()
    workers = [threading.Thread(target=target, args=args_, daemon=True) for target, args_ in (
        (monitor, (args.output, args.output, pid, stop, samples)),
        (watch_models, (pid, stop, active, config, start)))]
    for worker in workers:
        worker.start()
    try:
        report = run(spark, args.stage, args.output, config, active, source=args.source, series_count=args.series,
                     train_origins=args.origins, validation_origin=args.validation_origin, sequence=args.models,
                     partitions=args.partitions, fuel_common=args.fuel_common)
        report["total_seconds_before_stop"] = monotonic() - start
    finally:
        stop.set()
        for worker in workers:
            worker.join()
        samples["jvm_peak_rss_kib"] = peak_rss(pid, "VmHWM")
        samples["python_driver_peak_rss_kib"] = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        json_write(args.output / "resources.json", samples | active)
        spark.stop()
    if "abort" in samples or "abort" in active:
        raise RuntimeError(samples.get("abort") or active["abort"])
    report["resources"] = samples
    report["events"] = event_metrics(events)
    by_model = metrics_by_model(events, report["models"])
    for name, result in report["models"].items():
        result["events"] = by_model[name]
        json_write(args.output / name / "validation_metrics.json", result)
    json_write(args.output / "pilot_summary.json", report)


if __name__ == "__main__":
    main()
