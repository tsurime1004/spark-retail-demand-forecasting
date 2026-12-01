"""Causal feature windows and 28-day M5 labels."""
from datetime import date

from pyspark.sql import Window, functions as F

from src.preprocessing.m5_etl import IDS, SERIES

KEY = ["origin_date", "store_id", "item_id", "horizon"]
VALIDATION = date(2016, 3, 27)
TEST = date(2016, 4, 24)
END = date(2016, 5, 22)


def choose_origins(candidates, size):
    ordered = sorted(set(candidates))
    if not 2 <= size <= len(ordered):
        raise ValueError("Origin sample size must be between two and the candidate count")
    return [ordered[i * (len(ordered) - 1) // (size - 1)] for i in range(size)]


def refit_rows(frame):
    """Use only after model selection, with fit/validation candidates cut before test labels."""
    return frame.filter(F.col("split").isin("train", "refit", "validation")
                        & ~split_violation())


def sensitivity_rows(frame):
    return frame.filter((F.col("split") != "train") | F.col("fuel_common_origin"))


def sales_at_origins(history, origins):
    bound = origins.agg(F.max("origin_date")).first()[0]
    history = history.filter(F.col("date") <= bound).select(*IDS, "date", "day_index", "sales")
    axis = Window.partitionBy(*SERIES).orderBy("day_index")
    expressions = [F.col("sales").alias("sales_origin")]
    for offset in (1, 7, 14, 28):
        expressions.append(F.max("sales").over(axis.rangeBetween(-offset, -offset)).alias(f"sales_lag_{offset}"))
    for size in (7, 14, 28):
        window = axis.rangeBetween(1-size, 0)
        complete = F.count("sales").over(window) == size
        expressions.append(F.when(complete, F.avg("sales").over(window)).alias(f"sales_mean_{size}"))
        if size != 14:
            expressions += [
                F.when(complete, F.stddev_pop("sales").over(window)).alias(f"sales_std_{size}"),
                F.when(complete, F.sum("sales").over(window)).alias(f"sales_sum_{size}"),
            ]
    window = axis.rangeBetween(-27, 0)
    expressions.append(F.when(F.count("sales").over(window) == 28,
                              F.avg((F.col("sales") == 0).cast("double")).over(window)).alias("sales_zero_ratio_28"))
    baseline = F.array(*(F.max("sales").over(axis.rangeBetween(-offset, -offset))
                         for offset in range(6, -1, -1)))
    computed = history.select(*IDS, F.col("date").alias("origin_date"), *expressions,
                              baseline.alias("_baseline"))
    return computed.join(F.broadcast(origins), "origin_date", "inner")


def weather_at_origins(weather, origins):
    bound = origins.agg(F.max("origin_date")).first()[0]
    weather = weather.filter(F.col("date") <= bound).withColumn("_day", F.datediff("date", F.lit("1970-01-01")))
    axis = Window.partitionBy("state_id").orderBy("_day")
    metrics = []
    for size in (7, 28):
        window = axis.rangeBetween(1-size, 0)
        complete = F.count("precip_mm").over(window) == size
        for col, operation, name in (
            ("temp_mean_c", F.avg, "weather_mean_c"),
            ("temp_max_c", F.avg, "weather_max_mean_c"),
            ("precip_mm", F.sum, "weather_precip_sum_mm"),
            ((F.col("precip_mm") > 0).cast("int"), F.sum, "weather_wet_days"),
        ):
            metrics.append(F.when(complete, operation(col).over(window)).alias(f"{name}_{size}"))
    return (weather.select("state_id", F.col("date").alias("origin_date"),
                           F.col("date").alias("weather_observation_date"),
                           "temp_mean_c", "temp_max_c", "precip_mm", *metrics)
            .join(F.broadcast(origins.select("origin_date")), "origin_date", "inner"))


def external_features(snapshot):
    common = snapshot.groupBy("origin_date").agg(
        (F.countDistinct(F.when(F.col("fuel_price").isNotNull(), F.col("state_id"))) == 3)
        .alias("fuel_common_origin"))
    return (snapshot.select("origin_date", "state_id", "padd_id", "unemployment", "cpi",
                            "unemployment_month", "unemployment_vintage", "cpi_month", "cpi_vintage",
                            "fuel_price", "fuel_observation_date", "fuel_available_date", "fuel_source_id",
                            "fuel_version")
            .join(common, "origin_date")
            .withColumns({
                "unemployment_age_days": F.datediff("origin_date", "unemployment_month"),
                "cpi_age_days": F.datediff("origin_date", "cpi_month"),
                "fuel_missing": F.col("fuel_price").isNull().cast("int"),
                "fuel_observation_age_days": F.datediff("origin_date", "fuel_observation_date"),
                "fuel_release_age_days": F.datediff("origin_date", "fuel_available_date"),
            }))


def horizons(origins):
    return (origins.withColumn("horizon", F.explode(F.sequence(F.lit(1), F.lit(28))))
            .withColumn("target_date", F.date_add("origin_date", "horizon")))


def expand_features(anchors):
    frame = horizons(anchors)
    offset = F.pmod(F.col("horizon") - 1, F.lit(7))
    return (frame.withColumns({
        "baseline_sales": F.element_at("_baseline", offset + 1),
        "baseline_reference_date": F.date_add("origin_date", offset - 6),
        "target_weekday": F.dayofweek("target_date"),
        "target_month": F.month("target_date"),
        "target_day_of_year": F.dayofyear("target_date"),
        "target_weekend": F.dayofweek("target_date").isin(1, 7).cast("int"),
    }).withColumn("target_season", F.when(F.col("target_month").isin(12, 1, 2), "winter")
                  .when(F.col("target_month").isin(3, 4, 5), "spring")
                  .when(F.col("target_month").isin(6, 7, 8), "summer").otherwise("autumn"))
            .drop("_baseline"))


def build_labels(keys, history):
    truth = history.select(*SERIES, F.col("date").alias("target_date"), F.col("sales").alias("label_sales"))
    return keys.select(*KEY, "target_date", "split").join(truth, [*SERIES, "target_date"], "left")


def split_violation():
    split = F.col("split")
    origin = F.col("origin_date")
    target = F.col("target_date")
    return (~split.isin("train", "refit", "validation", "test")
            | (split.isin("train", "refit") & (target > F.when(split == "train", F.lit(VALIDATION)).otherwise(F.lit(TEST))))
            | ((split == "validation") & ((origin != F.lit(VALIDATION)) | (target > F.lit(TEST))))
            | ((split == "test") & ((origin != F.lit(TEST)) | (target > F.lit(END))))
            | ~F.col("horizon").between(1, 28) | (target != F.date_add("origin_date", "horizon")))
