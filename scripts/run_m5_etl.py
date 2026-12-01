"""Stage and validate M5 ETL at 10%, 50%, or 100% scale."""
import argparse
import contextlib
import hashlib
import json
import os
import resource
from pathlib import Path
import shutil
import signal
import threading
from time import monotonic

from pyspark.sql import Observation, functions as F

from src.preprocessing.m5_etl import (
    CALENDAR_SCHEMA, DAYS, IDS, PRICE_KEY, PRICE_SCHEMA, SALES_SCHEMA, SERIES,
    join_history, read_csv, require_unique, stratified_sample, to_long,
    validate_calendar, validate_wide, wide_summary,
)
from src.preprocessing.spark_session import create_spark

GIB = 1024**3
SCALES = {10: 3049, 50: 15245, 100: 30490}
HASH_COLUMNS = [*IDS, "d", "day_index", "sales"]


def log(stage, **values):
    print(json.dumps({"stage": stage, **values}, default=str), flush=True)


def new_path(path, base):
    if not path.resolve().is_relative_to(base.resolve()) or path.resolve() == base.resolve():
        raise ValueError(f"Path must be under {base}: {path}")
    if path.exists():
        raise FileExistsError(path)


def monitor(run_dir, output, pid, stop, peaks):
    while not stop.is_set():
        mem = {}
        for line in Path("/proc/meminfo").read_text().splitlines():
            key, value = line.split(":", 1)
            if key in ("MemTotal", "MemAvailable", "SwapTotal", "SwapFree"):
                mem[key] = int(value.split()[0])
        available = mem["MemAvailable"]
        swap = mem["SwapTotal"] - mem["SwapFree"]
        local = shutil.disk_usage(run_dir).free
        host = shutil.disk_usage("/mnt/c").free if os.path.ismount("/mnt/c") else None
        data_free = shutil.disk_usage(output.parent).free
        scratch = run_dir / "scratch"
        disk = 0
        for path in scratch.rglob("*"):
            with contextlib.suppress(FileNotFoundError):
                if path.is_file():
                    disk += path.stat().st_size
        peaks["system_used_kib"] = max(peaks.get("system_used_kib", 0), mem["MemTotal"] - available)
        peaks["swap_used_kib"] = max(peaks.get("swap_used_kib", 0), swap)
        peaks["scratch_peak_bytes"] = max(peaks.get("scratch_peak_bytes", 0), disk)
        peaks["minimum_local_free_bytes"] = min(peaks.get("minimum_local_free_bytes", local), local)
        if host is not None:
            peaks["minimum_host_free_bytes"] = min(peaks.get("minimum_host_free_bytes", host), host)
        if available < 1024**2 or swap > 2 * 1024**2 or min(local, data_free, host or local) < 12 * GIB:
            reason = "Resource threshold crossed (memory, swap, or disk)"
            peaks["abort"] = reason
            log("resource_abort", reason=reason, available_kib=available, swap_kib=swap,
                local_free=local, host_free=host, output_free=data_free)
            with contextlib.suppress(ProcessLookupError):
                os.kill(pid, signal.SIGTERM)
            return
        stop.wait(2)


def block_groups(method, size):
    return [DAYS] if method != "posexplode" else [DAYS[i:i + size] for i in range(0, len(DAYS), size)]


def measure(frame, check_keys=True):
    bad = (F.col("sales").isNull() | (F.col("sales") < 0) | F.col("d").isNull()
           | F.col("day_index").isNull() | ~F.col("day_index").between(1, len(DAYS))
           | (F.col("d") != F.concat(F.lit("d_"), F.col("day_index"))))
    values = [
        F.count("*").alias("rows"), F.sum("sales").alias("sales"),
        F.count(F.when(F.col("sales") == 0, 1)).alias("zeros"),
        F.count(F.when(bad, 1)).alias("invalid"),
        F.sum(F.xxhash64(*HASH_COLUMNS).cast("decimal(38,0)")).alias("fingerprint"),
    ]
    if not check_keys:
        return frame.agg(*values).first().asDict()
    by_series = frame.groupBy(*SERIES).agg(
        *values, F.size(F.collect_set("day_index")).alias("days"))
    return by_series.agg(
        *(F.sum(column).alias(column) for column in ("rows", "sales", "zeros", "invalid", "fingerprint")),
        F.count("*").alias("series"),
        F.count(F.when((F.col("days") != len(DAYS)) | (F.col("rows") != len(DAYS)), 1)).alias("bad_series"),
    ).first().asDict()


def validate_totals(result, expected):
    if result["invalid"] or result.get("bad_series") or any(result[k] != v for k, v in expected.items()):
        raise ValueError(f"Unexpected totals: {result}, expected {expected}")


def prepare(run_dir, args):
    raw_checksums = {}
    for path in sorted(args.raw.glob("*.csv")):
        with path.open("rb") as source:
            raw_checksums[path.name] = hashlib.file_digest(source, "sha256").hexdigest()
    identity = {
        "scale": args.scale, "method": args.method, "block_size": args.block_size,
        "raw": raw_checksums,
    }
    path = run_dir / "parameters.json"
    if args.resume:
        if json.loads(path.read_text()) != identity:
            raise ValueError("Resume requires the same input checksums, scale and transformation")
    else:
        run_dir.mkdir(parents=True, exist_ok=False)
        path.write_text(json.dumps(identity, indent=2))


def checkpoint(frame, path):
    if (path / "_SUCCESS").exists():
        return
    if path.exists():
        raise FileExistsError(f"Incomplete checkpoint {path}; start another run directory")
    frame.write.mode("errorifexists").parquet(str(path))


def transform(spark, args, sales, run_dir, resume):
    start = monotonic()
    log("phase_start", name="wide")
    wide_path = run_dir / "wide"
    if not (wide_path / "_SUCCESS").exists():
        source = sales if args.scale == 100 else stratified_sample(sales, SCALES[args.scale])
        checkpoint(source, wide_path)
    wide = spark.read.parquet(str(wide_path))
    count = require_unique(wide, SERIES, "staged sales")
    if count != SCALES[args.scale]:
        raise ValueError("Unexpected wide sample size")
    validate_wide(wide, DAYS)
    expected = {"rows": count * len(DAYS), "series": count, **wide_summary(wide, DAYS)}
    if args.scale == 100:
        raw_totals = wide_summary(sales, DAYS)
        log("raw_totals", **raw_totals)
        if raw_totals != {key: expected[key] for key in raw_totals} or raw_totals["zeros"] != 40_241_819:
            raise ValueError("Staging or M5 audit differs from CSV totals")
    log("wide", seconds=monotonic() - start, **expected)

    start = monotonic()
    paths = []
    for index, days in enumerate(block_groups(args.method, args.block_size)):
        block_start = monotonic()
        path = run_dir / "long" / f"block_{index:02d}"
        log("phase_start", name="block", index=index)
        frame = to_long(wide.select(*IDS, *days), days, args.method, args.block_size)
        reused = (path / "_SUCCESS").exists()
        if index == 0:
            (run_dir / f"conversion_plan_{resume}.txt").write_text(frame._jdf.queryExecution().simpleString())
        checkpoint(frame, path)
        paths.append(str(path))
        log("block", index=index, first=days[0], last=days[-1], reused=reused,
            seconds=monotonic() - block_start)
    log("transform", seconds=monotonic() - start, blocks=len(paths))
    long = spark.read.parquet(*paths)
    start = monotonic()
    log("phase_start", name="long_validation")
    summary = measure(long)
    validate_totals(summary, expected)
    days = [DAYS[i] for i in (0, 127, 128, 255, 256, 511, 512, len(DAYS) - 1)]
    keys = wide.select(*SERIES).orderBy(*SERIES).limit(20)
    expected_cells = to_long(wide.join(F.broadcast(keys), SERIES, "left_semi"), days, "unpivot")
    observed = (long.filter(F.col("d").isin(days)).join(F.broadcast(keys), SERIES, "left_semi")
                .select(*expected_cells.columns))
    if expected_cells.exceptAll(observed).count() or observed.exceptAll(expected_cells).count():
        raise ValueError("Source cell comparison failed")
    log("long_validation", seconds=monotonic() - start, checked_cells=20 * len(days), **summary)
    return wide, long, summary


def pricing_quality(history, prices):
    missing = F.col("historical_sell_price").isNull()
    flags = [
        F.count("*").alias("rows"),
        F.count(F.when(F.col("date").isNull(), 1)).alias("calendar_missing"),
        F.count(F.when(missing, 1)).alias("price_missing"),
        F.count(F.when(missing & (F.col("sales") == 0), 1)).alias("missing_on_zero"),
        F.count(F.when(missing & (F.col("sales") > 0), 1)).alias("missing_on_positive"),
    ]
    distributions = [r.asDict() for r in history.groupBy("state_id", "cat_id").agg(*flags).collect()]
    overall = {name: sum(row[name] for row in distributions) for name in
               ("rows", "calendar_missing", "price_missing", "missing_on_zero", "missing_on_positive")}
    sales = history.groupBy(*SERIES).agg(F.min(F.when(F.col("sales") > 0, F.col("wm_yr_wk"))).alias("sale"))
    first = prices.groupBy(*SERIES).agg(F.min("wm_yr_wk").alias("price"))
    relation = (F.when(F.col("price").isNull(), "no_price")
                .when(F.col("sale").isNull(), "no_positive_sale")
                .when(F.col("price") < F.col("sale"), "before")
                .when(F.col("price") > F.col("sale"), "after").otherwise("same_week"))
    relations = {r.relation: r["count"] for r in sales.join(first, SERIES, "left")
                 .select(relation.alias("relation")).groupBy("relation").count().collect()}
    return overall, distributions, relations


def run(spark, args, run_dir, output, attempt):
    start = monotonic()
    log("phase_start", name="source")
    sales = read_csv(spark, args.raw / "sales_train_evaluation.csv", SALES_SCHEMA)
    calendar = read_csv(spark, args.raw / "calendar.csv", CALENDAR_SCHEMA)
    prices = read_csv(spark, args.raw / "sell_prices.csv", PRICE_SCHEMA)
    for keys in (SERIES, ["id"]):
        if require_unique(sales, keys, "sales") != SCALES[100]:
            raise ValueError("Unexpected source series count")
    validate_calendar(calendar, DAYS)
    price_rows = require_unique(prices, PRICE_KEY, "prices")
    if prices.filter(F.col("sell_price").isNull() | (F.col("sell_price") <= 0)).limit(1).count():
        raise ValueError("Invalid source price")
    log("source", price_rows=price_rows, seconds=monotonic() - start)
    wide, long, baseline = transform(spark, args, sales, run_dir, attempt)
    if args.scale != 100:
        prices = prices.join(F.broadcast(wide.select(*SERIES)), SERIES, "left_semi")

    start = monotonic()
    log("phase_start", name="join_and_write")
    joined = join_history(long, calendar, prices)
    # Distribute writes independently of AQE coalescing the join.
    final = joined.repartition(args.output_partitions, *SERIES)
    (run_dir / f"join_plan_{attempt}.txt").write_text(final._jdf.queryExecution().simpleString())
    observed = Observation("final_write")
    payload_hash = F.sum(F.xxhash64(*final.columns).cast("decimal(38,0)")).alias("payload_hash")
    final.observe(observed, payload_hash).write.mode("errorifexists").parquet(str(output))
    log("join_and_write", seconds=monotonic() - start)
    start = monotonic()
    log("phase_start", name="readback")
    history = spark.read.parquet(str(output))
    if history.schema.simpleString() != joined.schema.simpleString():
        raise ValueError("Parquet reload schema differs from the join schema")
    restored = measure(history)
    if history.agg(payload_hash).first().payload_hash != observed.get["payload_hash"]:
        raise ValueError("Parquet payload differs from final write")
    validate_totals(restored, baseline)
    dates = history.agg(F.min("date").alias("first_date"), F.max("date").alias("last_date")).first()
    if (str(dates.first_date), str(dates.last_date)) != ("2011-01-29", "2016-05-22"):
        raise ValueError("Unexpected sales date bounds after reload")
    overall, distributions, first = pricing_quality(history, prices)
    if overall["calendar_missing"] or overall["rows"] != baseline["rows"]:
        raise ValueError("Calendar Join did not preserve input")
    files = [p.stat().st_size for p in output.glob("*.parquet")]
    log("readback", seconds=monotonic() - start, **restored, quality=overall,
        missing_ratio=overall["price_missing"] / restored["rows"], pricing_groups=distributions,
        first_price_relations=first, files=len(files), bytes=sum(files), min_bytes=min(files),
        max_bytes=max(files), mean_bytes=sum(files)/len(files), schema=history.schema.simpleString(),
        first_date=dates.first_date, last_date=dates.last_date, directory_partitions=[])
    (run_dir / f"verified_{attempt}.json").write_text(json.dumps({"output": str(output), **restored}, default=str))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--scale", type=int, choices=SCALES, required=True)
    parser.add_argument("--raw", type=Path, default=Path("data/raw/m5"))
    parser.add_argument("--work", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--method", choices=("posexplode", "explode", "unpivot"), default="posexplode")
    parser.add_argument("--block-size", type=int, default=256)
    parser.add_argument("--output-partitions", type=int, default=12)
    parser.add_argument("--shuffle", type=int, default=32)
    parser.add_argument("--master", default="local[8]")
    parser.add_argument("--driver-memory", default="12g")
    parser.add_argument("--aqe", action=argparse.BooleanOptionalAction, default=True)
    parser.add_argument("--resume", action="store_true")
    args = parser.parse_args()
    if min(args.block_size, args.output_partitions, args.shuffle) < 1:
        parser.error("Partition counts and block size must be positive")
    work, output = args.work.resolve(), args.output.resolve()
    if args.resume:
        if not work.is_relative_to(Path("data/interim").resolve()) or not (work / "parameters.json").is_file():
            parser.error("Resume needs an existing checkpoint directory under data/interim")
    else:
        new_path(work, Path("data/interim"))
    new_path(output, Path("data/processed"))
    if min(shutil.disk_usage(work.parent).free, shutil.disk_usage(output.parent).free) < 30 * GIB:
        parser.error("Initial disk space is below 30 GiB")
    if os.path.ismount("/mnt/c") and shutil.disk_usage("/mnt/c").free < 30 * GIB:
        parser.error("Windows host free space is below 30 GiB")
    began = monotonic()
    prepare(work, args)
    attempt = str(os.getpid())
    events, scratch = [work / name / attempt for name in ("events", "scratch")]
    for path in (events, scratch):
        path.mkdir(parents=True)
    spark = create_spark("M5 scale ETL", args.master, args.driver_memory, args.shuffle, args.aqe, {
        "spark.eventLog.enabled": "true", "spark.eventLog.dir": events.as_uri(),
        "spark.local.dir": str(scratch), "spark.eventLog.compress": "false",
    })
    jvm = spark.sparkContext._jvm
    pid = jvm.java.lang.ProcessHandle.current().pid()
    stop, peaks = threading.Event(), {}
    thread = threading.Thread(target=monitor, args=(work, output, pid, stop, peaks), daemon=True)
    thread.start()
    log("configuration", scale=args.scale, method=args.method, block_size=args.block_size,
        master=args.master, driver_memory=args.driver_memory, shuffle=args.shuffle, aqe=args.aqe,
        output_partitions=args.output_partitions, events=str(events))
    try:
        run(spark, args, work, output, attempt)
        if peaks.get("abort"):
            raise RuntimeError(peaks["abort"])
        log("complete", seconds=monotonic() - began)
    finally:
        stop.set()
        thread.join()
        status = Path(f"/proc/{pid}/status")
        if status.exists():
            peaks["jvm_peak_rss_kib"] = int(next(line.split()[1] for line in status.read_text().splitlines()
                                                 if line.startswith("VmHWM:")))
        peaks["python_peak_rss_kib"] = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        log("resources", **peaks)
        spark.stop()


if __name__ == "__main__":
    main()
