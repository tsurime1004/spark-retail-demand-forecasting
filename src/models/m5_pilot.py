"""Validation-only M5 forecasting with Spark MLlib."""
from datetime import timedelta
from math import isfinite

from pyspark.ml import Pipeline
from pyspark.ml.feature import SQLTransformer, StringIndexer, VectorAssembler
from pyspark.sql import functions as F

from src.features.m5_features import KEY, VALIDATION, sensitivity_rows
from src.models.m5_validation import check_origin, fold_violation
from src.preprocessing.m5_etl import require_unique

AUDIT_COLUMNS = {
    "origin_date", "target_date", "split", "label_sales", "baseline_sales", "baseline_reference_date",
    "weather_observation_date", "padd_id", "unemployment_month", "unemployment_vintage", "cpi_month",
    "cpi_vintage", "fuel_observation_date", "fuel_available_date", "fuel_source_id", "fuel_version",
    "fuel_common_origin",
}
FUEL_FIELDS = ("fuel_price", "fuel_observation_age_days", "fuel_release_age_days")


def model_columns(config, exclusions):
    lists = config["models"]
    if config["key"] != KEY or set(lists) != set("ABCDE"):
        raise ValueError("Unexpected feature contract")
    forbidden = AUDIT_COLUMNS | set(config["excluded"])
    if not set(exclusions) <= set(lists["A"]):
        raise ValueError("Pilot exclusions must apply to all models")
    for model, names in lists.items():
        if (len(names) != len(set(names)) or not set(lists["A"]) <= set(names)
                or any(name in forbidden or ("price" in name and name != "fuel_price") for name in names)):
            raise ValueError(f"Invalid feature list for {model}")
    return {model: [name for name in names if name not in exclusions] for model, names in lists.items()}


def training_and_validation(frame):
    return frame.filter(F.col("split").isin("train", "validation"))


def join_examples(features, labels, columns, validation_origin=VALIDATION, fuel_common=False):
    # Apply a positive split filter to both scans before joining or projecting the label.
    keys = [*KEY, "target_date", "split"]
    prefix = [*keys, "state_id", "cat_id", "baseline_sales", "baseline_reference_date"]
    if fuel_common:
        prefix.append("fuel_common_origin")
    features = training_and_validation(features).select(*dict.fromkeys([*prefix, *columns]))
    labels = training_and_validation(labels).select(*keys, "label_sales")
    count = require_unique(features, KEY, "features (train/validation)")
    if require_unique(labels, KEY, "labels (train/validation)") != count:
        raise ValueError("Feature and label input counts differ")
    joined = features.join(labels, keys, "inner")
    if joined.count() != count:
        raise ValueError("Feature and label keys or dates do not match")
    invalid = (fold_violation(validation_origin) | F.col("target_date").isNull() | F.col("label_sales").isNull()
               | (F.col("label_sales") < 0) | F.col("baseline_reference_date").isNull()
               | (F.col("baseline_reference_date") > F.col("origin_date")) | F.col("baseline_sales").isNull())
    if joined.filter(invalid).limit(1).count():
        raise ValueError("Invalid pilot dates, labels or baseline")
    return sensitivity_rows(joined).drop("fuel_common_origin") if fuel_common else joined


def fit_preprocessor(frame, categorical, fuel_nulls, max_bins):
    if set(fuel_nulls) != set(FUEL_FIELDS) or any(not isfinite(x) or x >= 0 for x in fuel_nulls.values()):
        raise ValueError("Fuel missing values require finite, negative sentinels")
    imputed = ", ".join(f"coalesce({name}, {float(fuel_nulls[name])}D) AS imputed_{name}" for name in FUEL_FIELDS)
    indexer = StringIndexer(inputCols=categorical, outputCols=[f"idx_{name}" for name in categorical],
                            handleInvalid="keep", stringOrderType="alphabetAsc")
    preprocessor = Pipeline(stages=[SQLTransformer(statement=f"SELECT *, {imputed} FROM __THIS__"), indexer])
    # All label and evaluation columns are excluded from the estimator's fit projection.
    fitted = preprocessor.fit(frame.filter(F.col("split") == "train").select(*categorical, *FUEL_FIELDS))
    cardinalities = dict(zip(categorical, map(len, fitted.stages[-1].labelsArray)))
    if not cardinalities or max(cardinalities.values()) + 1 > max_bins:
        raise ValueError(f"maxBins={max_bins} cannot represent training levels and unknown bucket: {cardinalities}")
    return fitted, cardinalities


def assembler(columns, categorical):
    inputs = [f"idx_{name}" if name in categorical else f"imputed_{name}" if name in FUEL_FIELDS else name
              for name in columns]
    return VectorAssembler(inputCols=inputs, outputCol="features", handleInvalid="error")


def predictions(frame, raw_column, validation_origin=VALIDATION):
    # Restrict scoring and artifacts to the single validation window.
    check_origin(validation_origin)
    frame = frame.filter((F.col("split") == "validation") & (F.col("origin_date") == F.lit(validation_origin))
                         & F.col("target_date").between(F.date_add(F.lit(validation_origin), 1), F.lit(validation_origin + timedelta(days=28))))
    return frame.select(*KEY, "target_date", "split", "state_id", "cat_id", "label_sales",
                        F.col(raw_column).cast("double").alias("raw_prediction")).withColumn(
        "prediction", F.when(F.col("raw_prediction").isNotNull(),
                             F.greatest(F.lit(0.0), F.col("raw_prediction"))))


def evaluate(frame, *groups):
    frame = frame.filter(F.col("split") == "validation")
    error = F.col("prediction") - F.col("label_sales")
    metrics = frame.groupBy(*groups).agg(
        F.count("*").alias("rows"), F.sum("label_sales").alias("actual_total"),
        F.sum("prediction").alias("prediction_total"), F.sum("raw_prediction").alias("raw_prediction_total"),
        F.count(F.when(F.col("raw_prediction") < 0, 1)).alias("negative_raw"),
        F.avg(F.abs(error)).alias("mae"), F.sqrt(F.avg(error * error)).alias("rmse"),
        F.sum(F.abs(error)).alias("absolute_error_total"))
    return metrics.withColumn("wape", F.when(F.col("actual_total") > 0,
                                             100 * F.col("absolute_error_total") / F.col("actual_total")))


def compare(metrics, reference):
    return {f"{name}_reduction_pct": (
        100 * (reference[name] - metrics[name]) / reference[name]
        if reference[name] and metrics[name] is not None else None)
        for name in ("mae", "rmse", "wape")} | {
            "wape_reduction_pp": reference["wape"] - metrics["wape"]
            if reference["wape"] is not None and metrics["wape"] is not None else None}
