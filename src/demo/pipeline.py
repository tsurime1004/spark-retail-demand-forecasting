"""Run the M5-shaped Spark demonstration on locally generated data only."""
from functools import reduce
from time import monotonic

from pyspark.ml.regression import GBTRegressor
from pyspark.sql import functions as F

from src.benchmarks.m5_benchmark import (
    FORMAT_COLUMNS, FORMAT_SCHEMA, check_same, file_info, format_query, join_query, signature, validate_plan,
)
from src.demo import synthetic as demo
from src.features.m5_features import (
    KEY, build_labels, expand_features, external_features, sales_at_origins, weather_at_origins,
)
from src.models.m5_final import EXAMPLE_KEY, MODELS, assert_empty, checked_grid, predictions, test_metrics
from src.models.m5_pilot import FUEL_FIELDS, assembler, fit_preprocessor, model_columns
from src.preprocessing.external_data import availability, state_mapping
from src.preprocessing.m5_etl import (
    CALENDAR_SCHEMA, PRICE_KEY, PRICE_SCHEMA, SERIES, join_history, read_csv, require_unique,
    sales_summary, to_long, validate_calendar, validate_wide, wide_summary,
)

GBT = {"maxIter": 2, "maxDepth": 2, "stepSize": 0.1, "subsamplingRate": 1.0, "maxBins": 32, "seed": demo.SEED}


def input_table(spark, raw, name, schema):
    return read_csv(spark, raw / f"{name}.csv", schema)


def load_history(spark, raw, output):
    demand = input_table(spark, raw, "sales_train_evaluation", demo.DEMAND)
    calendar = input_table(spark, raw, "calendar", CALENDAR_SCHEMA)
    prices = input_table(spark, raw, "sell_prices", PRICE_SCHEMA)
    if require_unique(demand, SERIES, "synthetic Wide") != demo.SERIES:
        raise ValueError("Unexpected synthetic series count")
    validate_wide(demand, demo.DAYS)
    validate_calendar(calendar, demo.DAYS)
    require_unique(prices, PRICE_KEY, "synthetic weekly prices")
    expected = wide_summary(demand, demo.DAYS)
    long = to_long(demand, demo.DAYS, "posexplode", 64)
    converted = sales_summary(long)
    check_same({k: converted[k] for k in ("sales", "zeros")}, expected)
    check_same(converted["rows"], demo.SERIES * len(demo.DAYS))
    check_same(converted["keys"], converted["rows"])
    check_same(converted["invalid"], 0)
    history = join_history(long, calendar, prices)
    parquet = output / "history"
    history.coalesce(2).write.mode("errorifexists").parquet(str(parquet))
    loaded = spark.read.parquet(str(parquet)).persist()
    check_same(loaded.dtypes, history.dtypes)
    check_same(sales_summary(loaded), converted)
    missing = loaded.agg(F.count(F.when(F.col("date").isNull(), 1)).alias("calendar_missing"),
                         F.count(F.when(F.col("historical_sell_price").isNull(), 1)).alias("price_missing")).first().asDict()
    check_same(missing, {"calendar_missing": 0, "price_missing": 0})
    quality = {"synthetic_data": True, "wide_rows": demo.SERIES, "long_rows": converted["rows"],
               "unique_long_keys": converted["keys"], "sales_total": converted["sales"],
               "zero_sales": converted["zeros"], "invalid_sales": converted["invalid"], **missing,
               "parquet": file_info(parquet, "*.parquet"), "parquet_reload_matches": True}
    return loaded, calendar, quality


def feature_grid(spark, raw, history):
    days = [(origin, "train") for origin in demo.TRAIN] + [(demo.VALIDATION, "validation"), (demo.TEST, "test")]
    origins = spark.createDataFrame(days, "origin_date date, split string")
    weather = input_table(spark, raw, "weather", demo.WEATHER)
    economics = input_table(spark, raw, "economics", demo.ECONOMICS)
    fuel = input_table(spark, raw, "fuel", demo.FUEL)
    observed = availability(origins, state_mapping(spark), weather, economics, fuel).persist()
    check_same(require_unique(observed, ["origin_date", "state_id"], "synthetic external availability"), len(days) * 3)
    snapshot = observed.select("origin_date", "state_id", "weather_date", "unemployment_month", "unemployment_vintage",
                               "cpi_month", "cpi_vintage", "fuel_observation_date", "fuel_available_date",
                               "fuel_source_id").orderBy("origin_date", "state_id")
    snapshots = [row.asDict() for row in snapshot.collect()]
    history_at_origin = sales_at_origins(history.filter(F.col("date") <= demo.TEST), origins)
    anchors = (history_at_origin
               .join(F.broadcast(weather_at_origins(weather, origins)), ["origin_date", "state_id"], "left")
               .join(F.broadcast(external_features(observed)), ["origin_date", "state_id"], "left"))
    features = expand_features(anchors).persist()
    evidence = features.agg(
        F.count("*").alias("feature_rows"),
        F.sum("fuel_missing").alias("fuel_missing_rows"),
        F.count(F.when(
            F.expr("weather_observation_date IS NULL OR weather_observation_date > origin_date OR "
                   "unemployment_vintage IS NULL OR unemployment_vintage >= origin_date OR "
                   "cpi_vintage IS NULL OR cpi_vintage >= origin_date OR "
                   "unemployment_month >= origin_date OR cpi_month >= origin_date OR "
                   "fuel_available_date >= origin_date OR fuel_observation_date > origin_date OR "
                   "(fuel_missing = 0 AND (fuel_available_date IS NULL OR fuel_observation_date IS NULL)) OR "
                   "baseline_sales IS NULL OR baseline_reference_date IS NULL OR "
                   "baseline_reference_date <> date_add(origin_date, pmod(horizon - 1, 7) - 6)"), 1))
        .alias("availability_violations"),
    ).first().asDict()
    check_same(evidence["availability_violations"], 0)
    if not evidence["fuel_missing_rows"]:
        raise ValueError("Missing fuel example was lost")
    sample = history.select(*SERIES).distinct()
    for split, members, cutoff in (
        ("train", demo.TRAIN, demo.VALIDATION), ("validation", [demo.VALIDATION], demo.TEST),
        ("test", [demo.TEST], demo.END),
    ):
        evidence[f"{split}_rows"] = checked_grid(
            features.filter(F.col("split") == split), sample, list(members), split, cutoff)
    observed.unpersist()
    evidence["external_snapshot"] = snapshots
    return features, evidence


def validate_prediction_keys(forecasts, test, rows):
    keys = forecasts.groupBy("model").agg(F.count("*").alias("rows"),
                                          F.countDistinct(*KEY).alias("keys")).collect()
    check_same({r.model: (r.rows, r.keys) for r in keys}, dict.fromkeys(MODELS, (rows, rows)))
    assert_empty(forecasts.join(test.select(*EXAMPLE_KEY), EXAMPLE_KEY, "left_anti"),
                 "Demo models did not predict the same evaluation keys")


def forecast(features, history, spec, output, logger):
    feature_map = model_columns(spec, ["item_id"])
    columns = {col for values in feature_map.values() for col in values}
    if "label_sales" in features.columns or any(name in columns for name in ("historical_sell_price", "item_id")):
        raise ValueError("Protected columns entered the model matrix")
    categorical = [name for name in spec["categorical"] if name in columns]
    train_features = features.filter("split = 'train'")
    known_history = history.filter(F.col("date") <= demo.VALIDATION)
    train_labels = build_labels(train_features, known_history)
    train = train_features.join(train_labels, EXAMPLE_KEY, "inner").persist()
    check_same(train.count(), demo.SERIES * len(demo.TRAIN) * 28)
    assert_empty(train.filter("label_sales IS NULL OR label_sales < 0"), "Invalid demo training label")
    preprocessor, cardinalities = fit_preprocessor(train, categorical, dict.fromkeys(FUEL_FIELDS, -1.0), GBT["maxBins"])
    encoded_train = preprocessor.transform(train).persist()
    test = features.filter("split = 'test'")
    encoded_test = preprocessor.transform(test).persist()
    samples = [predictions(test, "baseline_sales", 0.0).withColumn("model", F.lit(MODELS[0]))]
    fit_times = {}
    for name, allowed in feature_map.items():
        started = monotonic()
        vectorizer = assembler(allowed, categorical)
        training = vectorizer.transform(encoded_train).select("features", "label_sales")
        model = GBTRegressor(labelCol="label_sales", **GBT).fit(training)
        fit_times[name] = monotonic() - started
        scored = predictions(model.transform(vectorizer.transform(encoded_test)), "prediction", 0.0)
        samples.append(scored.withColumn("model", F.lit(name)))
        logger.info("  Demo model %s fitted in %.2fs", name, fit_times[name])
    all_predictions = reduce(lambda a, b: a.unionByName(b), samples).persist()
    rows = demo.SERIES * 28
    validate_prediction_keys(all_predictions, test, rows)
    assert_empty(all_predictions.filter("raw_prediction IS NULL OR isnan(raw_prediction) OR "
                                        "abs(raw_prediction) = double('Infinity')"), "Invalid demo prediction")
    all_predictions.coalesce(1).write.mode("errorifexists").parquet(str(output / "predictions"))

    # These synthetic test labels are used for evaluation only, after all prediction actions.
    test_labels = build_labels(test, history.filter(F.col("date") > demo.TEST))
    evaluated = all_predictions.join(test_labels, EXAMPLE_KEY, "inner").persist()
    assert_empty(evaluated.filter("label_sales IS NULL OR label_sales < 0"), "Invalid synthetic test label")
    evaluations = {row.model: row.asDict() for row in test_metrics(evaluated, "model").collect()}
    check_same({name: item["rows"] for name, item in evaluations.items()}, dict.fromkeys(MODELS, rows))
    for frame in (evaluated, all_predictions, encoded_test, encoded_train, train):
        frame.unpersist()
    return {"synthetic_data": True, "fixed_demo_gbt": GBT, "nominal_cardinalities": cardinalities,
            "feature_counts": {name: len(allowed) for name, allowed in feature_map.items()},
            "fit_seconds": fit_times, "evaluation": [evaluations[name] for name in MODELS],
            "common_prediction_rows_per_model": rows}


def benchmark(spark, history, calendar, output):
    directory = output / "benchmark_data"
    directory.mkdir()
    frame = history.select(*FORMAT_COLUMNS).coalesce(1)
    result, reference = {}, None
    for storage in ("csv", "parquet"):
        path = directory / storage
        (frame.write.mode("errorifexists").format(storage).option("header", True).save(str(path)))
        reader = spark.read.format(storage)
        if storage == "csv":
            reader = reader.schema(FORMAT_SCHEMA).option("header", True).option("mode", "FAILFAST")
        start = monotonic()
        query = format_query(reader.load(str(path)), "full")
        value = signature(query.collect())
        seconds = monotonic() - start
        if reference is not None:
            check_same(value, reference)
        reference = value
        result[storage] = {"seconds": seconds, "rows": value["input_rows"], "result": value,
                           **file_info(path, f"*.{storage}")}
        (output / f"plan_{storage}.txt").write_text(query._jdf.queryExecution().executedPlan().toString(), encoding="utf-8")

    sales = spark.read.parquet(str(directory / "parquet"))
    dim = calendar.select("d", F.col("wm_yr_wk").alias("calendar_week"))
    reference = None
    config_keys = ("spark.sql.adaptive.enabled", "spark.sql.autoBroadcastJoinThreshold",
                   "spark.sql.adaptive.autoBroadcastJoinThreshold")
    prior = {key: spark.conf.get(key) for key in config_keys}
    try:
        for key, value in zip(config_keys, ("false", "-1", "-1"), strict=True):
            spark.conf.set(key, value)
        for strategy in ("SortMergeJoin", "BroadcastHashJoin"):
            start = monotonic()
            query = join_query(sales, dim, strategy)
            groups = query.collect()
            seconds = monotonic() - start
            value = signature(groups)
            if reference is not None:
                check_same(value, reference)
            reference = value
            missing = sum(row.missing_calendar for row in groups)
            check_same(missing, 0)
            plan = query._jdf.queryExecution().executedPlan().toString()
            validate_plan(plan, strategy=strategy)
            (output / f"plan_{strategy}.txt").write_text(plan, encoding="utf-8")
            result[strategy] = {"seconds": seconds, "actual_strategy": strategy, "result": value,
                                "rows": value["input_rows"], "missing_calendar": missing}
    finally:
        for key, value in prior.items():
            if value is None:
                spark.conf.unset(key)
            else:
                spark.conf.set(key, value)
    return {"synthetic_data": True, "repetitions": 1, "formats_match": True, "joins_match": True,
            "join_settings": dict(zip(config_keys, ("false", "-1", "-1"), strict=True)), "measurements": result}
