"""Normalize external sources and select point-in-time data in Spark."""
from datetime import date, timedelta
from decimal import Decimal
import hashlib
import json

from pyspark.sql import Window, functions as F

from src.ingestion.download_economics import SERIES, audit as audit_economics, read_rows
from src.ingestion.download_fuel import PADD_LABELS, REGIONS, history_rows
from src.ingestion.download_fuel_archive import START, END, INDEX, releases, table_records, report_url
from src.ingestion.download_weather import CITIES, UNITS, audit as audit_weather
from src.preprocessing.m5_etl import require_unique

CITY_STATES = {
    "los_angeles": "CA", "san_francisco": "CA", "sacramento": "CA",
    "houston": "TX", "dallas": "TX", "austin": "TX",
    "milwaukee": "WI", "madison": "WI", "green_bay": "WI",
}
STATE_PADD = {"CA": "R50", "TX": "R30", "WI": "R20"}
WEATHER_COLS = ["temp_mean_c", "temp_max_c", "precip_mm"]
ECON_SCHEMA = ("series_id string, observation_month date, valid_from date, valid_to date, "
               "value decimal(12,4), unit string, source string")
FUEL_SCHEMA = ("padd_id string, observation_date date, available_date date, price decimal(8,3), "
               "unit string, source_id string, version string, source_url string, "
               "retrieved_utc string, sha256 string, release_evidence string")


def weather_tables(spark, raw):
    columns = list(UNITS)
    records = []
    for city, state in CITY_STATES.items():
        for suffix, names in (("", columns[:2]), ("_era5", columns[2:])):
            body = (raw / f"{city}{suffix}.json").read_bytes()
            info = audit_weather(city, body, END, {name: UNITS[name] for name in names})
            if any(info["missing"].values()) or any(info["anomalies"].values()):
                raise ValueError(f"Invalid weather values for {city}{suffix}")
            response = json.loads(body)["daily"]
            if not suffix:
                land = response
            else:
                if land["time"] != response["time"]:
                    raise ValueError(f"Weather model dates differ for {city}")
                for day, mean, maximum, precip in zip(land["time"], *(land[c] for c in columns[:2]),
                                                      response[columns[-1]], strict=True):
                    records.append((city, state, date.fromisoformat(day), CITIES[city][2],
                                    float(mean), float(maximum), float(precip)))
    city = spark.createDataFrame(records, "city_id string, state_id string, date date, timezone string, "
                                 "temp_mean_c double, temp_max_c double, precip_mm double")
    state = city.groupBy("state_id", "date").agg(
        F.count("*").alias("city_count"), *(F.avg(name).alias(name) for name in WEATHER_COLS))
    if (require_unique(city, ["city_id", "date"], "weather city") != 21006
            or require_unique(state, ["state_id", "date"], "weather state") != 7002
            or state.filter("city_count <> 3").count()):
        raise ValueError("Incomplete daily weather coverage")
    return city, state


def economics_table(spark, raw):
    observations = []
    audits = {}
    for series in SERIES:
        latest = (raw / f"{series}_latest.csv").read_bytes()
        initial = (raw / f"{series}_initial.zip").read_bytes()
        history = (raw / f"{series}_realtime.zip").read_bytes()
        result = audit_economics(series, latest, initial, history)
        for dataset in ("initial", "latest", "history"):
            values = result[dataset]
            if any(values[k] for k in ("missing_months", "missing_values", "anomalies", "duplicate_keys")):
                raise ValueError(f"Invalid {dataset} observations for {series}")
        if result["initial"]["history_mismatches"] or result["history"]["overlaps"] or result["history"]["internal_gaps"]:
            raise ValueError(f"Invalid archived intervals for {series}")
        fields = ["period_start_date", series, "realtime_start_date", "realtime_end_date"]
        source = json.loads((raw / f"{series}_realtime.zip.metadata.json").read_text())["source"]
        for row in read_rows(history, fields, zipped=True):
            end = row[fields[3]]
            observations.append((
                series, date.fromisoformat(row[fields[0]]), date.fromisoformat(row[fields[2]]),
                date.fromisoformat(end) if end not in ("", ".") else None, Decimal(row[series]),
                "Index 1982-1984=100" if series == "CPIAUCSL" else "Percent", source,
            ))
        audits[series] = result
    table = spark.createDataFrame(observations, ECON_SCHEMA)
    require_unique(table, ["series_id", "observation_month", "valid_from"], "ALFRED")
    return table, audits


def fuel_table(spark, raw):
    archive = raw / "wpsr_archive"
    index = (archive / "index.html").read_bytes()
    index_meta = json.loads((archive / "index.html.json").read_text())
    if index_meta["source_url"] != INDEX or index_meta["sha256"] != hashlib.sha256(index).hexdigest():
        raise ValueError("Invalid archive release index provenance")
    proved_dates = set(releases(index))
    observations = []
    for path in sorted(archive.glob("*_table14.csv")):
        release = date.fromisoformat(path.name[:10])
        if release not in proved_dates:
            raise ValueError(f"Report issue date absent from official release index: {release}")
        body = path.read_bytes()
        meta = json.loads(path.with_suffix(".csv.json").read_text())
        checksum = hashlib.sha256(body).hexdigest()
        if meta["sha256"] != checksum or meta["source_url"] != report_url(release):
            raise ValueError(f"WPSR checksum or source mismatch: {path}")
        for padd, observed, price in table_records(body, release):
            if START <= observed <= END:
                observations.append((padd, observed, release, price, "USD/US gal",
                                     f"WPSR-{release}", "table14", meta["source_url"],
                                     meta["retrieved_utc"], checksum, "official_report"))
    if not observations:
        raise ValueError("No verified WPSR records")
    table = spark.createDataFrame(observations, FUEL_SCHEMA)
    require_unique(table, ["padd_id", "observation_date", "available_date", "source_id", "version"], "WPSR")
    conflicts = (table.groupBy("padd_id", "observation_date", "available_date", "version")
                 .agg(F.countDistinct("price").alias("prices")).filter("prices > 1"))
    if conflicts.count():
        raise ValueError("Conflicting prices at the same report vintage")
    current = []
    for padd in PADD_LABELS:
        path = raw / f"EMM_EPMR_PTE_{padd}_DPG.html"
        for observed, value in history_rows(path.read_bytes(), REGIONS[padd]):
            if START <= observed <= END:
                current.append((padd, observed, Decimal(value)))
    latest = spark.createDataFrame(current, "padd_id string, observation_date date, current_price decimal(8,3)")
    return table, latest


def state_mapping(spark):
    return spark.createDataFrame(list(STATE_PADD.items()), "state_id string, padd_id string")


def pick_one(frame, keys, *order):
    window = Window.partitionBy(*keys).orderBy(*order)
    return frame.withColumn("_rank", F.row_number().over(window)).filter("_rank = 1").drop("_rank")


def asof_economics(queries, data):
    q, v = queries.alias("q"), data.alias("v")
    cutoff = F.date_sub(q.origin_date, 1)
    found = q.join(v, (q.series_id == v.series_id) & (v.observation_month <= cutoff)
                   & (v.valid_from <= cutoff) & (v.valid_to.isNull() | (v.valid_to >= cutoff)), "left")
    return pick_one(found.select("q.*", v.observation_month, v.valid_from, v.valid_to, v.value),
                    ["origin_date", "series_id"], F.desc("observation_month"), F.desc("valid_from"))


def asof_fuel(queries, data):
    q, v = queries.alias("q"), data.alias("v")
    found = q.join(v, (q.padd_id == v.padd_id) & (v.observation_date <= q.origin_date)
                   & (v.available_date < q.origin_date) & (v.release_evidence == "official_report")
                   & v.source_id.isNotNull() & v.source_url.isNotNull() & v.sha256.isNotNull(), "left")
    return pick_one(found.select("q.*", v.observation_date, v.available_date, v.price, v.source_id, v.version),
                    ["origin_date", "padd_id"], F.desc("observation_date"), F.desc("available_date"),
                    F.desc("version"), F.asc("source_id"))


def asof_weather(queries, data):
    q, v = queries.alias("q"), data.alias("v")
    found = q.join(v, (q.state_id == v.state_id) & (v.date <= q.origin_date), "left")
    return pick_one(found.select("q.*", v.date.alias("weather_date"), *(v[name] for name in WEATHER_COLS)),
                    ["origin_date", "state_id"], F.desc("weather_date"))


def forecast_origins(spark):
    first, valid, test = map(date.fromisoformat, ("2011-02-27", "2016-03-27", "2016-04-24"))
    sundays = [first + timedelta(weeks=i) for i in range((valid - first).days // 7)]
    rows = [(day, "train" if day <= date(2016, 2, 28) else "refit") for day in sundays]
    return spark.createDataFrame([*rows, (valid, "validation"), (test, "test")], "origin_date date, split string")


def availability(origins, mapping, weather, economics, fuel):
    query = origins.crossJoin(mapping)
    econ_queries = (query.select("origin_date", F.concat("state_id", F.lit("UR")).alias("series_id"))
                    .unionByName(origins.select("origin_date", F.lit("CPIAUCSL").alias("series_id"))))
    econ = asof_economics(econ_queries, economics)
    unemployment = econ.filter("series_id <> 'CPIAUCSL'").select(
        "origin_date", F.substring("series_id", 1, 2).alias("state_id"),
        F.col("value").alias("unemployment"), F.col("observation_month").alias("unemployment_month"),
        F.col("valid_from").alias("unemployment_vintage"))
    cpi = econ.filter("series_id = 'CPIAUCSL'").select(
        "origin_date", F.col("value").alias("cpi"), F.col("observation_month").alias("cpi_month"),
        F.col("valid_from").alias("cpi_vintage"))
    prices = asof_fuel(query.select("origin_date", "padd_id"), fuel).select(
        "origin_date", "padd_id", F.col("price").alias("fuel_price"),
        F.col("observation_date").alias("fuel_observation_date"),
        F.col("available_date").alias("fuel_available_date"),
        F.col("source_id").alias("fuel_source_id"), F.col("version").alias("fuel_version"))
    return (asof_weather(query, weather).join(unemployment, ["origin_date", "state_id"], "left")
            .join(cpi, "origin_date", "left").join(prices, ["origin_date", "padd_id"], "left"))
