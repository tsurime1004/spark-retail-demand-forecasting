"""Final holdout protocol, key checks, and metric/importance definitions."""
from datetime import date, timedelta
import hashlib
import json

from pyspark.sql import functions as F

from src.features.m5_features import KEY
from src.preprocessing.m5_etl import SERIES, require_unique

MODELS = ("SeasonalNaive", "A", "B", "C", "D", "E")
EXAMPLE_KEY = [*KEY, "target_date", "split"]
CONTEXT = [*EXAMPLE_KEY, "state_id", "cat_id"]


def origin_plan(existing, extra, cutoff):
    base = [date.fromisoformat(day) for day in existing]
    additions = [date.fromisoformat(day) for day in extra]
    if len(base + additions) != len(set(base + additions)):
        raise ValueError("Duplicate training origin")
    if any(day + timedelta(days=28) > cutoff for day in base + additions):
        raise ValueError("A training label crosses the cutoff")
    return sorted(base + additions)


def file_hash(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def read_json(path):
    return json.loads(path.read_text(encoding="utf-8"))


def write_json(path, content):
    with path.open("x", encoding="utf-8") as stream:
        json.dump(content, stream, ensure_ascii=False, indent=2, allow_nan=False, default=str)
        stream.write("\n")


def artifact_hashes(root, names):
    files = {}
    for name in names:
        directory = root / name
        if not directory.is_dir():
            raise ValueError(f"Missing artifact directory: {directory}")
        entries = [path for path in directory.rglob("*") if path.is_file()]
        if not entries:
            raise ValueError(f"Empty artifact directory: {directory}")
        files.update({path.relative_to(root).as_posix(): file_hash(path) for path in sorted(entries)})
    return files


def validate_artifacts(root, phase, names):
    manifest = read_json(root / phase / "manifest.json")
    frozen = file_hash(root / "frozen.json")
    if manifest["frozen_sha256"] != frozen or manifest["artifacts"] != artifact_hashes(root / phase, names):
        raise ValueError(f"Frozen settings or {phase} artifacts changed")
    return manifest


def open_holdout(root, loader):
    """The sole final-label entry point. The caller provides the deferred reader."""
    preparation = validate_artifacts(root, "prepare", ("train_features", "train_labels", "test_features"))
    trained = validate_artifacts(root, "fit", tuple(MODELS[1:]))
    predictions = validate_artifacts(root, "predict", MODELS)
    if (trained["preparation_sha256"] != file_hash(root / "prepare" / "manifest.json")
            or trained["importance_sha256"] != file_hash(root / "fit" / "importance.json")
            or predictions["training_sha256"] != file_hash(root / "fit" / "manifest.json")
            or predictions["preparation_sha256"] != file_hash(root / "prepare" / "manifest.json")
            or list(trained["models"]) != list(MODELS[1:])
            or list(predictions["rows"]) != list(MODELS)
            or any(n != preparation["test_rows"] for n in predictions["rows"].values())):
        raise ValueError("Holdout requires every sealed model and complete prediction grid")
    return loader()


def assert_empty(frame, message):
    if frame.limit(1).count():
        raise ValueError(message)


def checked_grid(frame, sample, origins, split, cutoff):
    n = require_unique(sample, SERIES, "sample series")
    rows = require_unique(frame, KEY, f"{split} grid")
    day = F.col("origin_date")
    target = F.col("target_date")
    horizon = F.col("horizon")
    valid = (day.isin(origins) & (F.col("split") == split) & horizon.between(1, 28)
             & (target == F.date_add(day, horizon)) & (target <= cutoff))
    assert_empty(frame.filter(~F.coalesce(valid, F.lit(False))), f"Invalid {split} date or horizon")
    assert_empty(frame.select(*SERIES).distinct().join(sample, SERIES, "left_anti"), "Unexpected series")
    if rows != n * len(origins) * 28:
        raise ValueError(f"Incomplete {split} grid: {rows}; expected {n * len(origins) * 28}")
    return rows


def predictions(frame, raw_column, floor):
    return (frame.select(*CONTEXT, F.col(raw_column).cast("double").alias("raw_prediction"))
            .withColumn("prediction", F.greatest(F.col("raw_prediction"), F.lit(floor))))


def test_metrics(frame, *groups):
    error = F.col("prediction") - F.col("label_sales")
    return (frame.groupBy(*groups).agg(
        F.count("*").alias("rows"),
        F.sum("label_sales").alias("actual_total"),
        F.sum("prediction").alias("prediction_total"),
        F.sum("raw_prediction").alias("raw_prediction_total"),
        F.sum(error).alias("bias_units"),
        F.avg(error).alias("mean_signed_error"),
        F.count(F.when(F.col("raw_prediction") < 0, 1)).alias("negative_raw"),
        F.avg(F.abs(error)).alias("mae"),
        F.sqrt(F.avg(error * error)).alias("rmse"),
        F.sum(F.abs(error)).alias("absolute_error_total"))
        .withColumns({
            "wape": F.when(F.col("actual_total") > 0, 100 * F.col("absolute_error_total") / F.col("actual_total")),
            "bias_pct": F.when(F.col("actual_total") > 0, 100 * F.col("bias_units") / F.col("actual_total")),
        }))


def horizon_week(frame):
    return frame.withColumn("week", (F.floor((F.col("horizon") - 1) / 7) + 1).cast("int"))


def importance_group(name):
    if name == "horizon":
        return "horizon"
    if name in {"dept_id", "cat_id", "store_id", "state_id"}:
        return "series_categories"
    for group, prefixes in (
        ("sales", ("sales_",)), ("calendar", ("target_",)),
        ("weather", ("weather_", "temp_", "precip_")), ("economics", ("unemployment", "cpi")),
        ("fuel", ("fuel_",)),
    ):
        if name.startswith(prefixes):
            return group
    raise ValueError(f"Unmapped feature group: {name}")


def feature_importance(expected, vectorizer, schema, values):
    declared = list(vectorizer.getInputCols())
    metadata = schema["features"].metadata["ml_attr"]
    attrs = sorted((attr for values_list in metadata["attrs"].values() for attr in values_list),
                   key=lambda attr: attr["idx"])
    if (len(expected) != len(declared) or len(expected) != len(values)
            or [(attr["idx"], attr["name"]) for attr in attrs] != list(enumerate(declared))):
        raise ValueError("GBT feature importance metadata does not match assembler indices")
    groups = dict.fromkeys(("sales", "calendar", "series_categories", "weather", "economics", "fuel", "horizon"), 0.0)
    entries = []
    for idx, (name, inp, value) in enumerate(zip(expected, declared, values, strict=True)):
        if inp not in {name, f"idx_{name}", f"imputed_{name}"}:
            raise ValueError(f"Wrong input for GBT index {idx}")
        group = importance_group(name)
        level = float(value)
        groups[group] += level
        entries.append({"index": idx, "feature": name, "assembled_input": inp, "group": group, "importance": level})
    return {"features": entries, "top_10": sorted(entries, key=lambda row: (-row["importance"], row["index"]))[:10],
            "groups": groups}
