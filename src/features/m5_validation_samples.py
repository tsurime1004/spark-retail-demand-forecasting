"""Deterministic nested sampling using static M5 series metadata."""
from pyspark.sql import Window, functions as F

from src.preprocessing.m5_etl import SERIES


def nested_series(population, original, size, seed):
    original = original.select(*SERIES).distinct()
    marked = population.join(original.withColumn("_original", F.lit(1)), SERIES, "left")
    strata = Window.partitionBy("store_id", "cat_id")
    hashed = F.xxhash64(F.lit(seed), *SERIES)
    ranked = marked.withColumn("_rank", F.row_number().over(strata.orderBy(hashed, *SERIES)))
    ranked = ranked.withColumn("_position", (F.col("_rank") - 0.5) / F.count("*").over(strata))
    return (ranked.orderBy(F.col("_original").desc_nulls_last(), "_position", hashed, *SERIES)
            .limit(size).drop("_rank", "_position", "_original"))
