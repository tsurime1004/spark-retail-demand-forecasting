"""Spark DataFrame transformations for the M5 historical sales tables."""

import csv
from functools import reduce

from pyspark.sql import Window, functions as F, types as T

IDS = ["item_id", "dept_id", "cat_id", "store_id", "state_id"]
SERIES = ["store_id", "item_id"]
PRICE_KEY = [*SERIES, "wm_yr_wk"]
LONG_KEY = [*SERIES, "d"]
DAYS = [f"d_{day}" for day in range(1, 1942)]
SALES_SCHEMA = [("id", "string"), *((name, "string") for name in IDS),
                *((day, "int") for day in DAYS)]
CALENDAR_SCHEMA = [
    ("date", "date"), ("wm_yr_wk", "int"), ("weekday", "string"),
    ("wday", "int"), ("month", "int"), ("year", "int"), ("d", "string"),
    ("event_name_1", "string"), ("event_type_1", "string"),
    ("event_name_2", "string"), ("event_type_2", "string"),
    ("snap_CA", "int"), ("snap_TX", "int"), ("snap_WI", "int"),
]
PRICE_SCHEMA = [("store_id", "string"), ("item_id", "string"),
                ("wm_yr_wk", "int"), ("sell_price", "decimal(10,2)")]


def read_csv(spark, path, columns):
    with path.open(encoding="utf-8", newline="") as source:
        header = next(csv.reader(source))
    if header != [name for name, _ in columns]:
        raise ValueError(f"{path.name}: unexpected CSV header or day-code sequence")
    schema = ", ".join(f"{name} {kind}" for name, kind in columns)
    return spark.read.csv(str(path), header=True, schema=schema, mode="FAILFAST")


def require_unique(frame, keys, label):
    null_key = reduce(lambda a, b: a | b, (F.col(key).isNull() for key in keys))
    summary = frame.agg(F.count("*").alias("rows"),
                        F.countDistinct(*keys).alias("distinct_keys"),
                        F.count(F.when(null_key, 1)).alias("null_keys")).first()
    if summary.null_keys or summary.rows != summary.distinct_keys:
        raise ValueError(f"{label}: null or duplicate key {keys}")
    return summary.rows


def validate_calendar(calendar, days):
    require_unique(calendar, ["d"], "calendar")
    require_unique(calendar, ["date"], "calendar")
    codes = calendar.select("d", "date", "wm_yr_wk").collect()
    dates = {row.d: row.date for row in codes}
    if any(row.wm_yr_wk is None for row in codes) or set(days) - dates.keys():
        raise ValueError("Calendar does not cover all sales days or has a missing week code")
    ordered = [dates[day] for day in days]
    if any((later - earlier).days != 1 for earlier, later in zip(ordered, ordered[1:])):
        raise ValueError("Calendar sales dates are not consecutive")


def validate_wide(wide, days):
    blocks = [days[i:i + 256] for i in range(0, len(days), 256)]
    checks = [F.exists(F.array(*block), lambda value: value.isNull() | (value < 0))
              for block in blocks]
    bad_cell = reduce(lambda a, b: a | b, checks)
    bad_id = reduce(lambda a, b: a | b, (F.col(name).isNull() for name in IDS))
    if wide.filter(bad_cell | bad_id).limit(1).count():
        raise ValueError("Missing identifier or missing/negative sales cell")


def stratified_sample(wide, size):
    ordering = [F.xxhash64(F.lit(41), *SERIES), *SERIES]
    strata = Window.partitionBy("state_id", "store_id", "cat_id").orderBy(*ordering)
    keys = (wide.select(*IDS).withColumn("stratum_rank", F.row_number().over(strata))
            .orderBy("stratum_rank", *ordering).limit(size).select(*SERIES))
    return wide.join(F.broadcast(keys), SERIES, "left_semi")


def to_long(wide, days, method, block_size=128):
    if method == "unpivot":
        long = wide.unpivot(IDS, days, "d", "sales")
    elif method == "explode":
        values = F.array(*(F.struct(F.lit(day).alias("d"), F.col(day).alias("sales")) for day in days))
        long = wide.select(*IDS, F.explode(values).alias("cell")).select(*IDS, "cell.*")
    elif method == "posexplode":
        outputs = []
        for start in range(0, len(days), block_size):
            block = days[start:start + block_size]
            codes = F.array(*(F.lit(day) for day in block))
            exploded = wide.select(*IDS, F.posexplode(F.array(*block)).alias("position", "sales"))
            outputs.append(exploded.select(*IDS, F.get(codes, "position").alias("d"), "sales"))
        long = reduce(lambda a, b: a.unionByName(b), outputs)
    else:
        raise ValueError(f"Unknown conversion method: {method}")
    return long.select(*IDS, "d", F.substring("d", 3, 10).cast("int").alias("day_index"), "sales")


def join_history(long, calendar, prices):
    """Historical prices are kept as observed values with unknown forecast availability."""
    return (long.join(F.broadcast(calendar), "d", "left")
            .join(prices.withColumnRenamed("sell_price", "historical_sell_price"), PRICE_KEY, "left"))


def sales_summary(frame):
    return frame.agg(
        F.count("*").alias("rows"),
        F.sum("sales").alias("sales"),
        F.count(F.when(F.col("sales") == 0, 1)).alias("zeros"),
        F.count(F.when(F.col("sales").isNull() | (F.col("sales") < 0)
                       | F.col("day_index").isNull()
                       | (F.col("d") != F.concat(F.lit("d_"), F.col("day_index"))), 1)).alias("invalid"),
        F.countDistinct(*LONG_KEY).alias("keys"),
        F.countDistinct("d").alias("days"),
        F.sum(F.xxhash64(*IDS, "d", "sales").cast(T.DecimalType(38, 0))).alias("checksum"),
    ).first().asDict()


def wide_summary(wide, days):
    values = F.array(*days)
    return wide.agg(
        F.sum(F.aggregate(values, F.lit(0).cast("long"), lambda a, b: a + b)).alias("sales"),
        F.sum(F.size(F.filter(values, lambda value: value == 0))).alias("zeros"),
    ).first().asDict()
