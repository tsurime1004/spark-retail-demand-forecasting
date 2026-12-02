"""Workloads, exact integer result signatures, and benchmark summaries."""
from hashlib import sha256
import json
from math import isfinite
from pathlib import Path
import re
from statistics import mean, median, stdev

from pyspark.sql import functions as F

FORMAT_SCHEMA = "d string, date date, store_id string, item_id string, state_id string, cat_id string, sales int, wm_yr_wk int"
FORMAT_COLUMNS = [definition.split()[0] for definition in FORMAT_SCHEMA.split(", ")]
SOURCE_SCALES = ("10", "50", "100")


def validate_config(cfg):
    if not isinstance(cfg["repeats"], int) or cfg["repeats"] < 3:
        raise ValueError("At least three measured repetitions are required")
    if set(cfg["sources"]) != set(SOURCE_SCALES):
        raise ValueError("Missing nested source")
    if any(info["series"] * 1941 != info["rows"] for info in cfg["sources"].values()):
        raise ValueError("Invalid source size")
    if cfg["shuffle_partitions"] != [4, 8, 16, 32, 64, 96] or cfg["local_threads"] != [1, 4, 8, 16]:
        raise ValueError("Incorrect benchmark factor levels")
    if any(cfg[key] not in SOURCE_SCALES for key in ("format_scale", "local_scale", "cache_scale")):
        raise ValueError("Invalid experiment scale")
    if cfg["max_total_seconds"] < cfg["max_suite_seconds"] or cfg["max_suite_seconds"] < cfg["max_trial_seconds"]:
        raise ValueError("Incorrect time limits")
    if cfg["cache_reuses"] < 2 or cfg["format_files"] < 1:
        raise ValueError("Invalid cache or file settings")
    return cfg


def checksum(rows):
    payload = json.dumps(sorted(tuple(row) for row in rows), separators=(",", ":"), default=str)
    return sha256(payload.encode()).hexdigest()


def signature(rows):
    return {"groups": len(rows), "input_rows": sum(row["rows"] for row in rows),
            "sales_total": sum(row["sales_total"] for row in rows), "sha256": checksum(rows)}


def check_same(actual, expected):
    if actual != expected:
        raise ValueError(f"Logical result differs: {actual} != {expected}")


def format_query(frame, workload):
    if workload == "filtered":
        frame = frame.filter("state_id = 'CA' AND date BETWEEN DATE '2015-01-01' AND DATE '2015-03-31'")
    keys = ["state_id", "cat_id"]
    metrics = [F.count("*").alias("rows"), F.sum("sales").alias("sales_total")]
    if workload == "full":
        metrics.extend(
            F.sum(F.xxhash64(F.lit(salt), *FORMAT_COLUMNS).cast("decimal(38,0)")).alias(f"payload_{salt}")
            for salt in ("first", "second"))
    return frame.groupBy(*keys).agg(*metrics)


def join_query(sales, calendar, strategy):
    if strategy == "SortMergeJoin":
        left, right = sales.hint("merge"), calendar.hint("merge")
    elif strategy == "BroadcastHashJoin":
        left, right = sales, F.broadcast(calendar)
    else:
        raise ValueError(f"Unknown join strategy: {strategy}")
    return left.join(right, "d", "left").groupBy("state_id", "cat_id").agg(
        F.count("*").alias("rows"), F.sum("sales").alias("sales_total"),
        F.sum("calendar_week").alias("week_total"),
        F.count(F.when(F.col("calendar_week").isNull(), 1)).alias("missing_calendar"))


def shuffle_query(frame):
    return frame.groupBy("date", "store_id", "cat_id").agg(
        F.count("*").alias("rows"), F.sum("sales").alias("sales_total"),
        F.sum(F.when(F.col("sales") == 0, 1).otherwise(0)).alias("zero_sales"))


def validate_plan(plan, strategy=None, partitions=None):
    if strategy and (strategy not in plan or any(
            other in plan for other in ("SortMergeJoin", "BroadcastHashJoin") if other != strategy)):
        raise ValueError(f"Physical plan did not use only {strategy}")
    if partitions is not None and not re.search(rf"hashpartitioning\([^\n]*, {partitions}\)", plan, re.IGNORECASE):
        raise ValueError(f"Physical plan does not contain {partitions} shuffle partitions")


def throughput(rows, seconds):
    if rows < 0 or not isfinite(seconds) or seconds <= 0:
        raise ValueError("Invalid throughput denominator")
    return rows / seconds


def stats(values):
    return {"mean": mean(values), "median": median(values), "stdev_sample": stdev(values) if len(values) > 1 else None,
            "min": min(values), "max": max(values)} if values else None


def speedup(serial, parallel, threads):
    return {"speedup": serial / parallel, "efficiency_pct": 100 * serial / parallel / threads}


def summarize(runs, expected):
    grouped = {}
    for row in runs:
        if row["kind"] != "measured":
            continue
        group = grouped.setdefault(row["condition"], {"valid": [], "failed": []})
        group["valid" if row["status"] == "ok" else "failed"].append(row)
    summary = {}
    for key, group in grouped.items():
        valid = group["valid"]
        fields = ("seconds", "throughput_rows_s", "input_bytes", "shuffle_read_bytes", "shuffle_write_bytes",
                  "memory_spill_bytes", "disk_spill_bytes", "task_gc_ms", "tasks", "failed_tasks",
                  "jvm_peak_rss_kib", "system_used_kib", "swap_used_kib", "jvm_cpu_pct_of_one_core",
                  "materialization_seconds", "reuse_seconds", "cache_memory_bytes", "cache_disk_bytes",
                  "broadcast_data_bytes", "sql_execution_wall_seconds_sum")
        counts = {f: stats([r[f] for r in valid if r.get(f) is not None]) for f in fields}
        summary[key] = {"valid_count": len(valid), "failed_count": len(group["failed"]),
                        "complete": len(valid) >= expected, "metrics": counts,
                        "individual_seconds": [r["seconds"] for r in valid],
                        "valid_result": valid[0]["result"] if valid else None}
    return summary


def file_info(path, glob):
    files = sorted(path.glob(glob))
    return {"path": str(path), "files": len(files), "bytes": sum(file.stat().st_size for file in files),
            "file_sizes": {file.name: file.stat().st_size for file in files}}


def read_events(path):
    """Attribute task/SQL events to the job group attached before each measured action."""
    groups, sql_groups, sql_bounds, data = {}, {}, {}, {}

    def metrics(group):
        return data.setdefault(group, {"tasks": 0, "failed_tasks": 0, "task_gc_ms": 0,
            "input_bytes": 0, "input_records": 0, "output_bytes": 0, "shuffle_read_bytes": 0,
            "shuffle_write_bytes": 0, "memory_spill_bytes": 0, "disk_spill_bytes": 0, "task_run_ms": [],
            "sql_execution_wall_seconds_sum": 0.0, "stages": {}})

    for file in sorted(p for p in Path(path).iterdir() if p.is_file() and not p.name.startswith(".")):
        with file.open(encoding="utf-8") as stream:
            for line in stream:
                event = json.loads(line)
                name = event["Event"]
                if name == "SparkListenerJobStart":
                    properties = event.get("Properties") or {}
                    group = properties.get("spark.jobGroup.id")
                    if group:
                        for stage_id in event["Stage IDs"]:
                            groups.setdefault(stage_id, group)
                        sql_id = properties.get("spark.sql.execution.id")
                        if sql_id is not None:
                            sql_groups[int(sql_id)] = group
                elif name.endswith(("SparkListenerSQLExecutionStart", "SparkListenerSQLExecutionEnd")):
                    sql_bounds.setdefault(event["executionId"], {})[name.endswith("Start")] = event["time"]
                elif name == "SparkListenerTaskEnd" and event["Stage ID"] in groups:
                    total = metrics(groups[event["Stage ID"]])
                    task = event.get("Task Metrics", {})
                    source = task.get("Input Metrics", {})
                    shuffle = task.get("Shuffle Read Metrics", {})
                    stage = str(event["Stage ID"])
                    total["stages"][stage] = total["stages"].get(stage, 0) + 1
                    total["tasks"] += 1
                    total["failed_tasks"] += event.get("Task End Reason", {}).get("Reason") != "Success"
                    total["task_gc_ms"] += task.get("JVM GC Time", 0)
                    total["input_bytes"] += source.get("Bytes Read", 0)
                    total["input_records"] += source.get("Records Read", 0)
                    total["output_bytes"] += task.get("Output Metrics", {}).get("Bytes Written", 0)
                    total["shuffle_read_bytes"] += shuffle.get("Remote Bytes Read", 0) + shuffle.get("Local Bytes Read", 0)
                    total["shuffle_write_bytes"] += task.get("Shuffle Write Metrics", {}).get("Shuffle Bytes Written", 0)
                    total["memory_spill_bytes"] += task.get("Memory Bytes Spilled", 0)
                    total["disk_spill_bytes"] += task.get("Disk Bytes Spilled", 0)
                    total["task_run_ms"].append(task.get("Executor Run Time", 0))
    for sql_id, bounds in sql_bounds.items():
        if sql_id in sql_groups and len(bounds) == 2:
            metrics(sql_groups[sql_id])["sql_execution_wall_seconds_sum"] += (bounds[False] - bounds[True]) / 1000
    for total in data.values():
        elapsed = sorted(total.pop("task_run_ms"))
        total["task_time_ms"] = ({"min": elapsed[0], "p50": median(elapsed),
                                 "p95": elapsed[int(0.95 * (len(elapsed) - 1))], "max": elapsed[-1]} if elapsed else None)
    return data
