"""Freeze, prepare, fit, predict, and finally unlock the M5 holdout."""
import argparse
import csv
from datetime import date, datetime, timedelta
from pathlib import Path
import resource
import shutil
import subprocess
import threading
from time import monotonic
from zoneinfo import ZoneInfo

from pyspark import StorageLevel
from pyspark.ml import PipelineModel
from pyspark.ml.functions import vector_to_array
from pyspark.ml.regression import GBTRegressor
from pyspark.sql import functions as F

from scripts.run_m5_etl import GIB, monitor, new_path
from scripts.run_m5_features import profile_features, validate_snapshot
from scripts.run_m5_model_pilot import directory_bytes, metrics_by_model, peak_rss, watch_models
from scripts.run_m5_validation_features import save_table
from scripts.summarize_m5_etl import event_metrics
from src.features.m5_features import (
    END, KEY, TEST, build_labels, expand_features, external_features, sales_at_origins, weather_at_origins,
)
from src.models.m5_final import (
    CONTEXT, EXAMPLE_KEY, MODELS, artifact_hashes, assert_empty, checked_grid, feature_importance,
    file_hash, horizon_week, open_holdout, origin_plan, predictions, read_json, test_metrics,
    validate_artifacts, write_json,
)
from src.models.m5_pilot import assembler, compare, fit_preprocessor, model_columns
from src.preprocessing.m5_etl import IDS, SERIES, require_unique
from src.preprocessing.spark_session import create_spark

CONFIG = Path("configs/m5_final_evaluation.json")
FEATURES = Path("configs/m5_features.json")
OUTPUT = Path("data/processed")
CODE_INPUTS = (CONFIG, FEATURES, Path(__file__), Path("src/models/m5_final.py"))
PREPARED = ("train_features", "train_labels", "test_features")


def freeze(root):
    new_path(root, OUTPUT)
    cfg = read_json(CONFIG)
    source = Path(cfg["sample_source"])
    settings = read_json(FEATURES)
    prior = read_json(source / "feature_summary.json")
    previous = read_json(Path(cfg["previous_validation"]))
    previous_run = previous["model_runs"]["d"]
    if previous["candidates"]["selected"] != "4" or cfg["gbt"] != previous_run["config"]["gbt"]:
        raise ValueError("Final GBT differs from the validated common settings")
    origins = origin_plan(prior["train_origins"], cfg["additional_train_origins"], TEST)
    features = model_columns(settings, cfg["excluded_features"])
    if (len(prior["train_origins"]) != 64 or len(origins) != 68
            or cfg["test_origin"] != TEST.isoformat() or cfg["train_label_cutoff"] != TEST.isoformat()
            or cfg["horizons"] != 28 or cfg["test_start"] != (TEST + timedelta(days=1)).isoformat()
            or cfg["test_end"] != END.isoformat() or cfg["evaluation"]["models"] != list(MODELS)
            or cfg["evaluation"]["prediction_floor"] != 0 or cfg["evaluation"]["rounding"] is not None
            or prior["series"] != cfg["series"]
            or cfg["expected_train_rows"] != cfg["series"] * len(origins) * 28
            or cfg["expected_test_rows"] != cfg["series"] * 28
            or {k: len(v) for k, v in features.items()} != cfg["expected_dimensions"]):
        raise ValueError("Unexpected final experiment design")
    [sample_csv] = list((source / "sample_csv").glob("part-*.csv"))
    with sample_csv.open(encoding="utf-8", newline="") as sample:
        keys = [(row["store_id"], row["item_id"]) for row in csv.DictReader(sample)]
    if len(keys) != cfg["series"] or len(set(keys)) != len(keys):
        raise ValueError("Invalid frozen sample manifest")
    root.mkdir()
    shutil.copyfile(sample_csv, root / "sample.csv")
    code_paths = [*CODE_INPUTS, Path(cfg["previous_validation"]), source / "feature_summary.json",
                  OUTPUT / "task051_stage_b" / "pilot_summary.json"]
    write_json(root / "frozen.json", {
        "frozen_at": now(), "git_head": subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip(),
        "config": cfg, "base_train_origins": prior["train_origins"], "train_origins": [str(day) for day in origins],
        "allowed_features": features, "categorical": settings["categorical"], "feature_key": KEY,
        "sample_sha256": file_hash(root / "sample.csv"),
        "source_artifacts": artifact_hashes(source, ("sample", "features", "labels")),
        "external_artifacts": artifact_hashes(Path(cfg["external_source"]),
            ("weather_city_daily", "weather_state_daily", "origin_state_availability", "economics_vintage", "fuel_publication")),
        "history_file_sizes": {p.name: p.stat().st_size for p in sorted(Path(cfg["history_source"]).glob("*.parquet"))},
        "code_and_source_sha256": {str(path): file_hash(path) for path in code_paths},
    })
    with (root / "frozen.sha256").open("x", encoding="utf-8") as receipt:
        receipt.write(file_hash(root / "frozen.json") + "\n")


def now():
    return datetime.now(ZoneInfo("Asia/Seoul")).isoformat(timespec="seconds")


def verify_freeze(root):
    if (root / "frozen.sha256").read_text().strip() != file_hash(root / "frozen.json"):
        raise ValueError("Frozen manifest checksum changed")
    frozen = read_json(root / "frozen.json")
    for path, digest in frozen["code_and_source_sha256"].items():
        if file_hash(Path(path)) != digest:
            raise ValueError(f"Frozen file changed: {path}")
    if file_hash(root / "sample.csv") != frozen["sample_sha256"]:
        raise ValueError("Frozen sample manifest changed")
    return frozen


def sample_keys(spark, root):
    schema = "store_id string, item_id string, dept_id string, cat_id string, state_id string"
    return spark.read.option("header", True).option("enforceSchema", False).schema(schema).csv(str(root / "sample.csv"))


def history_for(spark, cfg, sample, upper, lower=None):
    source = Path(cfg["history_source"])
    dates = F.col("date") <= upper
    if lower is not None:
        dates &= F.col("date") >= lower
    return (spark.read.parquet(str(source)).filter(dates).select(*IDS, "date", "day_index", "sales")
            .join(F.broadcast(sample.select(*SERIES)), SERIES, "left_semi"))


def label_quality(frame):
    quality = frame.agg(
        F.count("*").alias("rows"),
        F.min("target_date").alias("first_target"), F.max("target_date").alias("last_target"),
        F.sum(F.when(F.col("label_sales") == 0, 1).otherwise(0)).alias("zeros"),
        F.sum("label_sales").alias("actual_total"),
        F.count(F.when(F.col("label_sales").isNull() | (F.col("label_sales") < 0), 1)).alias("invalid")).first()
    if quality.invalid or not quality.rows:
        raise ValueError("Empty or invalid sales labels")
    return quality.asDict()


def feature_quality(frame, columns):
    values = profile_features(frame, columns)
    for row in values:
        if any(v["nulls"] for key, v in row.items() if key not in
               ("split", "fuel_price", "fuel_observation_age_days", "fuel_release_age_days")):
            raise ValueError("Unexpected feature null")
    assert_empty(frame.filter(
        "baseline_sales IS NULL OR baseline_reference_date <> date_add(origin_date, pmod(horizon - 1, 7) - 6) OR "
        "baseline_reference_date IS NULL OR weather_observation_date IS NULL OR weather_observation_date > origin_date OR "
        "unemployment_vintage IS NULL OR cpi_vintage IS NULL OR unemployment_vintage >= origin_date OR "
        "cpi_vintage >= origin_date OR fuel_missing <> CAST(fuel_price IS NULL AS INT) OR "
        "fuel_observation_date > origin_date OR fuel_available_date >= origin_date OR "
        "(fuel_missing = 0 AND (fuel_available_date IS NULL OR fuel_observation_date IS NULL OR "
        "fuel_source_id IS NULL OR fuel_version IS NULL))"), "Invalid final external or seasonal baseline boundary")
    return values


def prepare(spark, root, phase, frozen, active):
    t0 = monotonic()
    cfg = frozen["config"]
    source, external = Path(cfg["sample_source"]), Path(cfg["external_source"])
    if (artifact_hashes(source, ("sample", "features", "labels")) != frozen["source_artifacts"]
            or artifact_hashes(external, ("weather_city_daily", "weather_state_daily", "origin_state_availability",
                                         "economics_vintage", "fuel_publication")) != frozen["external_artifacts"]):
        raise ValueError("Frozen validation inputs changed")
    sample = sample_keys(spark, root).persist()
    previous_sample = spark.read.parquet(str(source / "sample")).select(*IDS)
    if require_unique(sample, SERIES, "frozen sample") != cfg["series"] or previous_sample.count() != cfg["series"]:
        raise ValueError("Wrong frozen sample size")
    assert_empty(sample.select(*IDS).exceptAll(previous_sample), "Frozen cohort differs from Stage D")
    extra = [date.fromisoformat(day) for day in cfg["additional_train_origins"]]
    origins = spark.createDataFrame([(day, "train") for day in extra] + [(TEST, "test")],
                                    "origin_date date, split string")
    history = history_for(spark, cfg, sample, TEST).persist(StorageLevel.DISK_ONLY)
    weather = spark.read.parquet(str(external / "weather_state_daily"))
    archived = spark.read.parquet(str(external / "origin_state_availability"))
    snap = archived.join(F.broadcast(origins.select("origin_date")), "origin_date")
    validate_snapshot(spark, external, weather, origins, snap)
    final_sources = snap.filter(F.col("origin_date") == TEST).select(
        "state_id", "padd_id", "weather_date", "unemployment", "unemployment_month", "unemployment_vintage",
        "cpi", "cpi_month", "cpi_vintage", "fuel_price", "fuel_observation_date", "fuel_available_date",
        "fuel_source_id", "fuel_version").orderBy("state_id").collect()
    if len(final_sources) != 3 or any(row.fuel_price is None or row.cpi is None
                                     or row.unemployment is None for row in final_sources):
        raise ValueError("Incomplete final-origin external inputs")

    anchors = (sales_at_origins(history, origins)
               .join(F.broadcast(weather_at_origins(weather, origins)), ["state_id", "origin_date"], "left")
               .join(F.broadcast(external_features(snap)), ["state_id", "origin_date"], "left"))
    generated = expand_features(anchors).persist(StorageLevel.DISK_ONLY)
    base = spark.read.parquet(str(source / "features")).filter("split = 'train'")
    new_train = generated.filter("split = 'train'")
    if base.schema.simpleString() != new_train.select(*base.columns).schema.simpleString():
        raise ValueError("Final feature schema differs from validation")
    train, train_info = save_table(spark, base.unionByName(new_train), phase / "train_features", cfg["feature_files"])
    test, test_info = save_table(spark, generated.filter("split = 'test'"), phase / "test_features", 8)
    columns = sorted({name for names in frozen["allowed_features"].values() for name in names})
    old_origins = [date.fromisoformat(day) for day in frozen["base_train_origins"]]
    all_origins = [date.fromisoformat(day) for day in frozen["train_origins"]]
    train_rows = checked_grid(train, sample, all_origins, "train", TEST)
    test_rows = checked_grid(test, sample, [TEST], "test", END)
    if train_rows != cfg["expected_train_rows"] or test_rows != cfg["expected_test_rows"]:
        raise ValueError("Wrong final feature counts")
    if "label_sales" in test.columns:
        raise ValueError("Test features contain a label")
    feature_profile = feature_quality(train, columns) + feature_quality(test, columns)
    feature_seconds = monotonic() - t0

    t0 = monotonic()
    base_labels = spark.read.parquet(str(source / "labels")).filter(
        (F.col("split") == "train") & F.col("origin_date").isin(old_origins))
    new_labels = build_labels(new_train, history)
    labels, labels_info = save_table(spark, base_labels.unionByName(new_labels), phase / "train_labels", cfg["feature_files"])
    if checked_grid(labels, sample, all_origins, "train", TEST) != train_rows:
        raise ValueError("Wrong train label count")
    quality = label_quality(labels)
    history.unpersist()
    generated.unpersist()
    sample.unpersist()
    return {"series": cfg["series"], "train_rows": train_rows, "test_rows": test_rows, "labels": quality,
            "features": feature_profile, "external_at_test_origin": [row.asDict() for row in final_sources],
            "tables": [train_info, labels_info, test_info], "feature_seconds": feature_seconds,
            "train_label_seconds": monotonic() - t0}


def fit(spark, root, phase, frozen, active):
    t0 = monotonic()
    prep = validate_artifacts(root, "prepare", PREPARED)
    cfg = frozen["config"]
    source = root / "prepare"
    columns = sorted({name for names in frozen["allowed_features"].values() for name in names})
    cats = [name for name in frozen["categorical"] if name in columns]
    train = (spark.read.parquet(str(source / "train_features")).select(*EXAMPLE_KEY, *[
                 c for c in columns if c not in EXAMPLE_KEY])
             .join(spark.read.parquet(str(source / "train_labels")), EXAMPLE_KEY, "inner")
             .repartition(cfg["gbt_partitions"], *KEY).sortWithinPartitions(*KEY)
             .persist(StorageLevel.MEMORY_AND_DISK))
    bounds = train.agg(F.count("*").alias("rows"), F.max("target_date").alias("last_label"),
                       F.countDistinct("origin_date").alias("origins"), F.countDistinct(*SERIES).alias("series"),
                       F.count(F.when(F.col("split") != "train", 1)).alias("other_split")).first()
    if (bounds.rows != cfg["expected_train_rows"] or bounds.last_label != TEST or bounds.origins != 68
            or bounds.series != cfg["series"] or bounds.other_split):
        raise ValueError("Final training input is incomplete or outside time bounds")
    load_seconds = monotonic() - t0
    t0 = monotonic()
    prep_model, levels = fit_preprocessor(train, cats, cfg["fuel_nulls"], cfg["gbt"]["maxBins"])
    encoded = prep_model.transform(train).persist(StorageLevel.MEMORY_AND_DISK)
    if encoded.count() != prep["train_rows"]:
        raise ValueError("Final encoding changed training count")
    probe = (train.filter("horizon = 1").orderBy(*KEY).limit(128)
             .drop("label_sales").persist(StorageLevel.MEMORY_AND_DISK))
    probe.count()
    train.unpersist(blocking=True)
    encoding_seconds = monotonic() - t0
    all_models, importance = {}, {}
    for name, allowed in frozen["allowed_features"].items():
        print(f"Start {name}", flush=True)
        spark.sparkContext.setJobGroup(name, f"Final fit {name}", interruptOnCancel=True)
        segment = {"start": monotonic()}
        active["segment"] = segment
        vectorizer = assembler(allowed, cats)
        vectors = vectorizer.transform(encoded).select("features", "label_sales").persist(StorageLevel.MEMORY_AND_DISK)
        try:
            shape = vectors.agg(F.count("*").alias("rows"),
                                F.max(F.size(vector_to_array("features"))).alias("dim")).first()
            if shape.rows != prep["train_rows"] or shape.dim != cfg["expected_dimensions"][name]:
                raise ValueError(f"Wrong training vector shape for {name}")
            vector_seconds = monotonic() - segment["start"]
            t0 = monotonic()
            learner = GBTRegressor(labelCol="label_sales", **cfg["gbt"]).fit(vectors)
            fit_seconds = monotonic() - t0
            importance[name] = feature_importance(allowed, vectorizer, vectors.schema, learner.featureImportances)
            vectors.unpersist(blocking=True)
            t0 = monotonic()
            pipeline = PipelineModel([*prep_model.stages, vectorizer, learner])
            target = phase / name
            pipeline.save(str(target))
            loaded = PipelineModel.load(str(target))
            before = pipeline.transform(probe).select(*KEY, "prediction")
            after = loaded.transform(probe).select(*KEY, "prediction")
            assert_empty(before.exceptAll(after), f"Reloading {name} changed training probe predictions")
            all_models[name] = {"train_rows": shape.rows, "dimension": shape.dim, "vector_seconds": vector_seconds,
                                "fit_seconds": fit_seconds, "save_reload_seconds": monotonic() - t0,
                                "bytes": directory_bytes(target), "probe_rows": 128,
                                "sampled_jvm_rss_kib": segment.get("jvm_sampled_rss_kib")}
            print(f"Saved {name}: {all_models[name]}", flush=True)
        finally:
            vectors.unpersist(blocking=True)
            active.pop("segment", None)
            spark.sparkContext.setLocalProperty("spark.jobGroup.id", None)
    encoded.unpersist()
    probe.unpersist()
    write_json(phase / "importance.json", importance)
    return {"models": all_models, "levels": levels, "load_join_seconds": load_seconds,
            "importance_sha256": file_hash(phase / "importance.json"),
            "encoding_seconds": encoding_seconds, "preparation_sha256": file_hash(source / "manifest.json")}


def predict(spark, root, phase, frozen, active):
    trained = validate_artifacts(root, "fit", tuple(MODELS[1:]))
    validate_artifacts(root, "prepare", PREPARED)
    prep_digest = file_hash(root / "prepare" / "manifest.json")
    if list(trained["models"]) != list(MODELS[1:]) or trained["preparation_sha256"] != prep_digest:
        raise ValueError("Final trained pipeline does not match frozen preparation")
    cfg = frozen["config"]
    test = spark.read.parquet(str(root / "prepare" / "test_features")).persist()
    if {"label_sales", "label", "prediction"}.intersection(test.columns) or test.count() != cfg["expected_test_rows"]:
        raise ValueError("Wrong sealed unlabeled holdout feature view")
    sample = sample_keys(spark, root).select(*SERIES)
    rows, model_times = {}, {}
    for name in MODELS:
        t0 = monotonic()
        spark.sparkContext.setJobGroup(name, f"Final predict {name}", interruptOnCancel=True)
        if name == "SeasonalNaive":
            frame = predictions(test, "baseline_sales", cfg["evaluation"]["prediction_floor"])
        else:
            loaded = PipelineModel.load(str(root / "fit" / name))
            frame = predictions(loaded.transform(test), "prediction", cfg["evaluation"]["prediction_floor"])
        frame = frame.persist(StorageLevel.MEMORY_AND_DISK)
        assert_empty(frame.filter("raw_prediction IS NULL OR isnan(raw_prediction) OR "
                                  "abs(raw_prediction) = double('Infinity')"), "Missing/nonfinite prediction")
        rows[name] = checked_grid(frame, sample, [TEST], "test", END)
        assert_empty(frame.select(*CONTEXT).exceptAll(test.select(*CONTEXT)), "Prediction context changed")
        pred_time = monotonic() - t0
        t0 = monotonic()
        saved, info = save_table(spark, frame, phase / name, 8)
        model_times[name] = {"predict_seconds": pred_time, "write_verify_seconds": monotonic() - t0,
                             "rows": info["rows"], "bytes": info["bytes"]}
        frame.unpersist(blocking=True)
        spark.sparkContext.setLocalProperty("spark.jobGroup.id", None)
    test.unpersist()
    return {"rows": rows, "models": model_times, "preparation_sha256": prep_digest,
            "training_sha256": file_hash(root / "fit" / "manifest.json")}


def validation_comparison(cfg):
    prior = read_json(Path(cfg["previous_validation"]))
    pilot = read_json(OUTPUT / "task051_stage_b" / "pilot_summary.json")
    sources = {f"validation_{name}": summary for name, summary in prior["model_runs"].items()
               if name in ("c_initial", "c_selected", "d", "d_fuel")}
    sources["pilot_original"] = pilot
    compare_runs = {name: {"series": run.get("series", 300), "split_counts": run["counts"],
                           "validation_origin": run.get("validation_origin", "2016-03-27"),
                           "gbt": run["config"]["gbt"],
                           "overall": {model: metrics["overall"] for model, metrics in run["models"].items()}}
                    for name, run in sources.items()}
    return {"runs": compare_runs, "rolling_300": prior["rolling_summary"]["b"],
            "rolling_3049": prior["rolling_summary"]["d"]}


def evaluate(spark, root, phase, frozen, active):
    cfg = frozen["config"]
    sample = sample_keys(spark, root).select(*SERIES)
    features = spark.read.parquet(str(root / "prepare" / "test_features")).select(*EXAMPLE_KEY)
    t0 = monotonic()

    def load_labels():
        start = date.fromisoformat(cfg["test_start"])
        write_json(phase / "holdout_opened.json", {"at": now(), "source": cfg["history_source"],
            "start": start, "end": END, "prediction_manifest_sha256": file_hash(root / "predict" / "manifest.json")})
        return build_labels(features, history_for(spark, cfg, sample, END, lower=start))

    labels = open_holdout(root, load_labels)
    labels, info = save_table(spark, labels, phase / "test_labels", 8)
    if checked_grid(labels, sample, [TEST], "test", END) != cfg["expected_test_rows"]:
        raise ValueError("Final test label coverage changed")
    label_stats = label_quality(labels)
    labels = labels.persist()
    label_time = monotonic() - t0

    t0 = monotonic()
    reports = {}
    for name in MODELS:
        spark.sparkContext.setJobGroup(name, f"Final evaluation {name}", interruptOnCancel=True)
        prediction = spark.read.parquet(str(root / "predict" / name))
        matched = horizon_week(prediction.join(labels, EXAMPLE_KEY, "inner")).persist()
        if matched.count() != cfg["expected_test_rows"]:
            raise ValueError("Final prediction-label keys do not match")
        overall = test_metrics(matched).first().asDict()
        grouped = {group: [row.asDict() for row in test_metrics(matched, group).orderBy(group).collect()]
                   for group in cfg["evaluation"]["groups"]}
        for group, groups in grouped.items():
            if sum(row["rows"] for row in groups) != overall["rows"] or sum(
                    row["actual_total"] for row in groups) != overall["actual_total"]:
                raise ValueError(f"Wrong test grouping: {group}")
        if {g["week"] for g in grouped["week"]} != {1, 2, 3, 4} or len(grouped["horizon"]) != 28:
            raise ValueError("Missing final weekly or horizon metrics")
        reports[name] = {"overall": overall, "groups": grouped}
        matched.unpersist(blocking=True)
        spark.sparkContext.setLocalProperty("spark.jobGroup.id", None)
    for name, report in reports.items():
        report["vs_baseline"] = compare(report["overall"], reports["SeasonalNaive"]["overall"])
        report["vs_model_a"] = compare(report["overall"], reports["A"]["overall"])
    labels.unpersist()
    result = {"experiment": cfg["experiment"], "settings": cfg, "frozen_sha256": file_hash(root / "frozen.json"),
              "predictions_manifest_sha256": file_hash(root / "predict" / "manifest.json"),
              "finished_at": now(), "source_validation": cfg["previous_validation"],
              "models": reports, "labels": label_stats, "test_labels": info,
              "test_label_sha256": artifact_hashes(phase, ("test_labels",)),
              "label_load_join_seconds": label_time, "evaluate_seconds": monotonic() - t0,
              "validation_comparison": validation_comparison(cfg),
              "feature_importance": read_json(root / "fit" / "importance.json")}
    write_json(phase / "test_metrics.json", result)
    return {"test_metrics_sha256": file_hash(phase / "test_metrics.json"), "test_rows": info["rows"],
            "label_load_join_seconds": label_time, "evaluate_seconds": result["evaluate_seconds"]}


PHASES = {"prepare": (prepare, PREPARED), "fit": (fit, MODELS[1:]), "predict": (predict, MODELS),
          "evaluate": (evaluate, ("test_labels",))}


def execute_phase(mode, root):
    frozen = verify_freeze(root)
    config = frozen["config"]
    phase = root / mode
    new_path(phase, root)
    history = Path(config["history_source"])
    if {p.name: p.stat().st_size for p in sorted(history.glob("*.parquet"))} != frozen["history_file_sizes"]:
        raise ValueError("M5 history file inventory changed")
    host = Path("/mnt/c")
    if min(shutil.disk_usage(OUTPUT).free, shutil.disk_usage(host).free if host.is_mount() else float("inf")) < 30 * GIB:
        raise RuntimeError("Insufficient initial free disk space")
    phase.mkdir()
    events, scratch = [(phase / name).resolve() for name in ("events", "scratch")]
    events.mkdir()
    scratch.mkdir()
    started_at, start = now(), monotonic()
    spark = create_spark(f"M5 final {mode}", **config["spark"], extra_config={
        "spark.eventLog.enabled": "true", "spark.eventLog.dir": events.as_uri(), "spark.local.dir": str(scratch)})
    pid = spark.sparkContext._jvm.java.lang.ProcessHandle.current().pid()
    resources, active, stop = {}, {}, threading.Event()
    policy = {"max_run_seconds": config["max_feature_seconds"] if mode == "prepare" else config["max_run_seconds"],
              "max_model_seconds": config["max_model_seconds"]}
    threads = [threading.Thread(target=fn, args=values, daemon=True) for fn, values in (
        (monitor, (phase, phase, pid, stop, resources)),
        (watch_models, (pid, stop, active, policy, start)))]
    for thread in threads:
        thread.start()
    step, names = PHASES[mode]
    try:
        report = step(spark, root, phase, frozen, active)
        report["seconds_before_shutdown"] = monotonic() - start
    finally:
        stop.set()
        for thread in threads:
            thread.join()
        resources["jvm_peak_rss_kib"] = peak_rss(pid, "VmHWM")
        resources["python_driver_peak_rss_kib"] = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        write_json(phase / "resources.json", resources | active)
        spark.stop()
    if "abort" in resources or "abort" in active:
        raise RuntimeError(resources.get("abort") or active["abort"])
    report.update(experiment=config["experiment"], frozen_sha256=file_hash(root / "frozen.json"),
                  started_at=started_at, finished_at=now(), resources=resources, events=event_metrics(events),
                  artifacts=artifact_hashes(phase, names))
    if mode in ("fit", "predict", "evaluate"):
        report["model_events"] = metrics_by_model(events, MODELS if mode != "fit" else MODELS[1:])
    write_json(phase / "manifest.json", report)
    print(f"Completed {mode} in {report['seconds_before_shutdown']:.2f}s", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("phase", choices=("freeze", *PHASES))
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if not args.output.resolve().is_relative_to(OUTPUT.resolve()) or args.output.resolve() == OUTPUT.resolve():
        parser.error("Output must be a new experiment subdirectory under data/processed")
    if args.phase == "freeze":
        freeze(args.output)
    else:
        execute_phase(args.phase, args.output)


if __name__ == "__main__":
    main()
