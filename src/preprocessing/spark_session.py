"""Shared Spark settings for local preprocessing commands."""

from pyspark.sql import SparkSession


def create_spark(name, master="local[8]", driver_memory="12g", shuffle_partitions=32, aqe=True, extra_config=None):
    builder = (
        SparkSession.builder.appName(name)
        .master(master)
        .config("spark.driver.memory", driver_memory)
        .config("spark.sql.shuffle.partitions", shuffle_partitions)
        .config("spark.sql.adaptive.enabled", str(aqe).lower())
    )
    for key, value in (extra_config or {}).items():
        builder.config(key, value)
    return builder.getOrCreate()
