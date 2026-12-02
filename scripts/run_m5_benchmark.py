"""Run controlled Spark workloads; the parent isolates suites and local master runs."""
import argparse
from datetime import datetime
import json
import os
from pathlib import Path
import platform
import random
import resource
import shutil
import signal
import subprocess
import sys
import threading
from time import monotonic
from zoneinfo import ZoneInfo

from pyspark import StorageLevel
from pyspark.sql import functions as F

from scripts.run_m5_etl import GIB, monitor, new_path
from scripts.run_m5_model_pilot import peak_rss
from src.benchmarks.m5_benchmark import (
    FORMAT_COLUMNS, FORMAT_SCHEMA, SOURCE_SCALES, check_same, file_info, format_query, join_query,
    read_events, shuffle_query, signature, speedup, summarize, throughput, validate_config, validate_plan,
)
from src.models.m5_final import artifact_hashes, file_hash, read_json, write_json
from src.preprocessing.m5_etl import CALENDAR_SCHEMA, SERIES, read_csv, require_unique
from src.preprocessing.spark_session import create_spark

CONFIG = Path("configs/m5_spark_benchmark.json")
OUTPUT = Path("data/processed")
CALENDAR = Path("data/raw/m5/calendar.csv")
SUITES = ("A", "B", "C", "E", "F", "D")


def now():
    return datetime.now(ZoneInfo("Asia/Seoul")).isoformat(timespec="seconds")


def space():
    host = Path("/mnt/c")
    return {"wsl_bytes": shutil.disk_usage(OUTPUT).free,
            "windows_bytes": shutil.disk_usage(host).free if host.is_mount() else None}


def input_checksums(cfg):
    return {scale: artifact_hashes(Path(src["path"]).parent, (Path(src["path"]).name,))
            for scale, src in cfg["sources"].items()} | {"calendar_sha256": file_hash(CALENDAR)}


def protected_checksums(cfg):
    root = Path(cfg["protected_prediction"])
    return artifact_hashes(root.parent, (root.name,))


def source(spark, cfg, scale):
    return spark.read.parquet(cfg["sources"][scale]["path"])


def prepare(spark, cfg, root):
    started = monotonic()
    sets, summaries = {}, {}
    for scale in SOURCE_SCALES:
        src = cfg["sources"][scale]
        wide = spark.read.parquet(src["wide"]).select(*SERIES)
        history = source(spark, cfg, scale)
        keys = history.filter("date = DATE '2011-01-29'").select(*SERIES)
        if require_unique(wide, SERIES, scale) != src["series"] or require_unique(keys, SERIES, scale) != src["series"]:
            raise ValueError(f"Incorrect archived source membership: {scale}")
        if keys.exceptAll(wide).limit(1).count():
            raise ValueError(f"Long and Wide cohorts differ: {scale}")
        sets[scale] = keys
        totals = history.agg(F.count("sales").alias("rows"), F.sum("sales").alias("sales_total"),
                             F.sum(F.when(F.col("sales") == 0, 1).otherwise(0)).alias("zeros")).first().asDict()
        check_same(totals["rows"], src["rows"])
        keys.orderBy(*SERIES).coalesce(1).write.mode("errorifexists").option("header", True).csv(
            str(root / f"sample_{scale}"))
        summaries[scale] = totals | file_info(Path(src["path"]), "*.parquet")
    for small, large in zip(SOURCE_SCALES, SOURCE_SCALES[1:]):
        if sets[small].join(sets[large], SERIES, "left_anti").limit(1).count():
            raise ValueError(f"Source membership is not nested: {small}/{large}")

    frame = (source(spark, cfg, cfg["format_scale"]).select(*FORMAT_COLUMNS)
             .repartition(cfg["format_files"], *SERIES).sortWithinPartitions(*SERIES, "date")
             .persist(StorageLevel.DISK_ONLY))
    before = monotonic()
    frame.agg(F.count("date"), F.sum("sales")).first()
    materialize_seconds = monotonic() - before
    formats = {}
    for storage, compression in (("parquet", "snappy"), ("csv", "none")):
        path = root / storage
        before = monotonic()
        writer = frame.write.mode("errorifexists").option("compression", compression)
        if storage == "csv":
            writer = writer.option("header", True).option("dateFormat", "yyyy-MM-dd")
        writer.format(storage).save(str(path))
        formats[storage] = file_info(path, f"*.{storage}") | {
            "compression": compression, "write_seconds": monotonic() - before}
    frame.unpersist(blocking=True)
    write_json(root / "prepare.json", {"seconds": monotonic() - started, "source": summaries,
                                     "format": formats, "layout_materialize_seconds": materialize_seconds,
                                     "schema": FORMAT_SCHEMA, "nested": True})


def mem_used():
    res = {}
    for line in Path("/proc/meminfo").read_text().splitlines():
        name, data = line.split(":", 1)
        if name in ("MemTotal", "MemAvailable", "SwapTotal", "SwapFree"):
            res[name] = int(data.split()[0])
    return {"system_used_kib": res["MemTotal"] - res["MemAvailable"],
            "swap_used_kib": res["SwapTotal"] - res["SwapFree"]}


def cpu_time(pid):
    suffix = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
    return (int(suffix[11]) + int(suffix[12])) / os.sysconf("SC_CLK_TCK")


def sample_system(pid, target):
    data = mem_used()
    rss = peak_rss(pid)
    if rss is not None:
        data["jvm_peak_rss_kib"] = rss
    for key, value in data.items():
        target[key] = max(target.get(key, 0), value)


def watch(pid, stop, state, begun, cfg):
    while not stop.is_set():
        trial = state.get("trial")
        time = monotonic()
        if (time - begun > cfg["max_suite_seconds"]
                or (trial and time - trial["start"] > cfg["max_trial_seconds"])):
            state["abort"] = "Benchmark time limit"
            os.kill(pid, signal.SIGTERM)
            return
        if trial:
            try:
                sample_system(pid, trial)
            except FileNotFoundError:
                return
        stop.wait(0.5)


def execution_plan(frame):
    return frame._jdf.queryExecution().executedPlan()


def broadcast_bytes(node):
    result = 0
    if node.nodeName() == "BroadcastExchange":
        metric = node.metrics().get("dataSize")
        if metric.isDefined():
            result = metric.get().value()
    children = node.children().iterator()
    while children.hasNext():
        result += broadcast_bytes(children.next())
    return result


def cache_size(spark):
    active = spark.sparkContext._jsc.sc().getRDDStorageInfo()
    return {"cache_blocks": sum(item.numCachedPartitions() for item in active),
            "cache_memory_bytes": sum(item.memSize() for item in active),
            "cache_disk_bytes": sum(item.diskSize() for item in active)}


def query_for(spark, cfg, root, suite, condition, calendar):
    if suite == "A":
        workload, storage = condition.split("-")
        reader = spark.read.format(storage)
        path = root / "prepare" / storage
        if storage == "csv":
            reader = reader.schema(FORMAT_SCHEMA).option("header", True).option("mode", "FAILFAST")
        return format_query(reader.load(str(path)), workload), cfg["format_scale"], path
    scale = (condition if suite == "E" else cfg["local_scale"] if suite == "F" else
             cfg["cache_scale"] if suite == "D" else "10" if suite == "C-probe" else "100")
    data = source(spark, cfg, scale)
    path = Path(cfg["sources"][scale]["path"])
    if suite == "B":
        return join_query(data, calendar, condition), scale, path
    if suite == "D":
        return data.select("date", "store_id", "cat_id", "sales"), scale, path
    return shuffle_query(data), scale, path


def workload_key(suite, condition, scale):
    if suite == "A":
        return f"A-{condition.split('-')[0]}"
    return "B" if suite == "B" else f"shuffle-{scale}"


def run_trial(spark, cfg, root, target, suite, condition, kind, number, state, pid, calendar, references):
    group = f"{number:03d}-{kind}-{condition}"
    print(f"Start {target.name} {group}", flush=True)
    spark.sparkContext.setJobGroup(group, group, interruptOnCancel=True)
    trial = {"start": monotonic()}
    state["trial"] = trial
    record = {"kind": kind, "condition": condition, "group": group, "suite": suite, "status": "failed"}
    outcomes, plans, frame = [], [], None
    try:
        if suite in ("C", "C-probe"):
            spark.conf.set("spark.sql.shuffle.partitions", condition)
        cfg_names = ("spark.driver.memory", "spark.sql.shuffle.partitions", "spark.sql.adaptive.enabled",
                     "spark.sql.autoBroadcastJoinThreshold", "spark.sql.adaptive.autoBroadcastJoinThreshold",
                     "spark.sql.adaptive.coalescePartitions.enabled", "spark.sql.files.maxPartitionBytes",
                     "spark.sql.parquet.filterPushdown", "spark.sql.hive.filesourcePartitionFileCacheSize")
        record["spark"] = {"master": spark.sparkContext.master, **{key: spark.conf.get(key) for key in cfg_names}}
        cpu_start = cpu_time(pid)
        sample_system(pid, trial)
        start = monotonic()
        frame, scale, path = query_for(spark, cfg, root, suite, condition, calendar)
        setup = monotonic() - start
        record.update(source_scale=scale, source_rows=cfg["sources"][scale]["rows"],
                      input=file_info(path, "*.csv" if condition.endswith("-csv") else "*.parquet"))
        if suite == "B":
            record["dimension_input"] = {"path": str(CALENDAR), "bytes": CALENDAR.stat().st_size, "rows": 1969}
        count = cfg["cache_reuses"] + 1 if suite == "D" else 1
        if suite == "D":
            if cache_size(spark)["cache_blocks"]:
                raise ValueError("A prior cache was still materialized")
            if condition == "persist":
                frame.persist(StorageLevel.MEMORY_AND_DISK_DESER)
        timings = []
        for _ in range(count):
            query = shuffle_query(frame) if suite == "D" else frame
            start = monotonic()
            rows = query.collect()
            timings.append(monotonic() - start)
            plan = execution_plan(query)
            plans.append(plan.toString())
            outcomes.append(rows)
        cpu_elapsed = cpu_time(pid) - cpu_start
        wall = setup + sum(timings)
        sample_system(pid, trial)
        if suite == "D":
            record.update(cache_size(spark), storage_level=str(frame.storageLevel), first_action_seconds=timings[0],
                          materialization_seconds=timings[0] if condition == "persist" else None,
                          reuse_seconds=sum(timings[1:]), reuse_individual_seconds=timings[1:])
            if (condition == "persist") != bool(record["cache_blocks"]):
                raise ValueError("Unexpected cache materialization status")

        actual = signature(outcomes[0])
        for outcome in outcomes[1:]:
            check_same(signature(outcome), actual)
        if not condition.startswith("filtered-"):
            check_same(actual["input_rows"], record["source_rows"])
        if suite == "B":
            validate_plan(plans[0], strategy=condition)
            record["join_strategy"] = condition
            record["missing_calendar"] = sum(r.missing_calendar for r in outcomes[0])
            check_same(record["missing_calendar"], 0)
            record["broadcast_data_bytes"] = broadcast_bytes(plan) if condition == "BroadcastHashJoin" else 0
        if suite in ("C", "C-probe"):
            validate_plan(plans[0], partitions=int(condition))
        ref_key = workload_key(suite, condition, scale)
        if ref_key in references:
            check_same(actual, references[ref_key])
        else:
            references[ref_key] = actual
        record.update(status="ok", result=actual, seconds=wall, action_seconds=sum(timings),
                      setup_seconds=setup, throughput_rows_s=throughput(actual["input_rows"] * count, wall),
                      jvm_cpu_seconds=cpu_elapsed, jvm_cpu_pct_of_one_core=100 * cpu_elapsed / max(wall, 0.001),
                      action_count=count, reference_key=ref_key)
    except Exception as error:
        record["error"] = f"{type(error).__name__}: {error}"
        print(record["error"], flush=True)
    finally:
        if suite == "D" and frame is not None and condition == "persist":
            frame.unpersist(blocking=True)
        state.pop("trial", None)
        spark.sparkContext.setLocalProperty("spark.jobGroup.id", None)
        if plans:
            plan_path = target / f"{group}.plan.txt"
            plan_path.write_text("\n\n".join(plans), encoding="utf-8")
            record["physical_plan"] = str(plan_path)
        record |= {key: val for key, val in trial.items() if key != "start"}
        record["python_peak_rss_kib"] = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        with (target / "trials.jsonl").open("a", encoding="utf-8") as stream:
            stream.write(json.dumps(record, allow_nan=False) + "\n")
        print(f"End {target.name} {group}: {record['status']} {record.get('seconds')}", flush=True)
    return record


def spark_for(cfg, suite, threads, target):
    control = dict(cfg["spark"])
    extra = {"spark.eventLog.enabled": "true", "spark.eventLog.dir": (target / "events").resolve().as_uri(),
             "spark.local.dir": str((target / "scratch").resolve()), "spark.ui.showConsoleProgress": "false"}
    if suite in ("B", "C", "C-probe"):
        control["aqe"] = False
    if suite == "B":
        extra["spark.sql.autoBroadcastJoinThreshold"] = "-1"
        extra["spark.sql.adaptive.autoBroadcastJoinThreshold"] = "-1"
    if suite == "F":
        control["master"] = f"local[{threads}]"
    return create_spark(f"M5 benchmark {suite}", **control, extra_config=extra)


def trial_cases(cfg, suite, threads, repeat):
    conditions = {
        "A": [f"{work}-{fmt}" for work in ("full", "projection", "filtered") for fmt in ("csv", "parquet")],
        "B": ["SortMergeJoin", "BroadcastHashJoin"], "C": list(map(str, cfg["shuffle_partitions"])),
        "C-probe": ["4", "8"], "E": list(SOURCE_SCALES), "D": ["uncached", "persist"],
    }
    if suite == "F":
        return [(str(threads), "warmup", repeat), (str(threads), "measured", repeat)]
    order = random.Random(f"{cfg['order_seed']}-{suite}")
    count = 1 if suite == "C-probe" else cfg["repeats"] + 1
    cases = []
    for round_id in range(count):
        names = conditions[suite][:]
        order.shuffle(names)
        cases.extend((name, "warmup" if round_id == 0 else "measured", round_id) for name in names)
    return cases


def worker(suite, root, threads, repeat):
    cfg = validate_config(read_json(root / "config.json"))
    if suite == "C" and (root / "shuffle_safety.json").exists():
        cfg["unsafe_shuffle_partitions"] = read_json(root / "shuffle_safety.json")
    name = f"F-{threads}-r{repeat}" if suite == "F" else suite
    target = root / ("prepare" if suite == "prepare" else f"suite_{name}")
    new_path(target, root)
    target.mkdir()
    for child in ("events", "scratch"):
        (target / child).mkdir()
    started_at = now()
    begin = monotonic()
    spark = spark_for(cfg, suite, threads, target)
    spark_start_seconds = monotonic() - begin
    root_settings = {"master": spark.sparkContext.master, "version": spark.version,
                     "driver_memory": spark.conf.get("spark.driver.memory"),
                     "shuffle_partitions": spark.conf.get("spark.sql.shuffle.partitions"),
                     "aqe": spark.conf.get("spark.sql.adaptive.enabled")}
    pid = spark.sparkContext._jvm.java.lang.ProcessHandle.current().pid()
    stop, safety, state = threading.Event(), {}, {}
    monitors = [threading.Thread(target=fn, args=args, daemon=True) for fn, args in (
        (monitor, (target, target, pid, stop, safety)), (watch, (pid, stop, state, begin, cfg)))]
    for thread in monitors:
        thread.start()
    records, references = [], {}
    try:
        if suite == "prepare":
            prepare(spark, cfg, target)
        else:
            dim = None
            if suite == "B":
                dim = read_csv(spark, CALENDAR, CALENDAR_SCHEMA).select(
                    "d", F.col("wm_yr_wk").alias("calendar_week"))
                if require_unique(dim, ["d"], "calendar") != 1969:
                    raise ValueError("Unexpected calendar source size")
            for number, (condition, kind, _round_id) in enumerate(trial_cases(cfg, suite, threads, repeat), 1):
                if suite == "C" and condition in cfg.get("unsafe_shuffle_partitions", []):
                    continue
                row = run_trial(spark, cfg, root, target, suite, condition, kind, number, state, pid, dim, references)
                records.append(row)
                if state.get("abort") or safety.get("abort"):
                    break
    finally:
        stop.set()
        for thread in monitors:
            thread.join()
        safety["jvm_lifetime_max_rss_kib"] = peak_rss(pid, "VmHWM")
        write_json(target / "resources.json", safety | state)
        spark.stop()
    telemetry = read_events(target / "events")
    for record in records:
        event = telemetry.get(record["group"], {})
        record.update(event)
        if record["status"] == "ok" and (not event or event["failed_tasks"]):
            record["status"] = "failed"
            record["error"] = "No Spark task telemetry or one or more failed Spark tasks"
    write_json(target / "session.json", {"suite": suite, "started_at": started_at, "finished_at": now(),
        "seconds": monotonic() - begin, "spark_start_seconds": spark_start_seconds, "spark": root_settings,
        "resources": safety | state, "trials": records, "references": references})
    if safety.get("abort") or state.get("abort"):
        raise RuntimeError(safety.get("abort") or state.get("abort"))


def schedule(cfg):
    yield "prepare", None, None
    for suite in SUITES:
        if suite == "C":
            yield "C-probe", None, None
        if suite != "F":
            yield suite, None, None
            continue
        order = random.Random(f"{cfg['order_seed']}-F")
        for repeat in range(1, cfg["repeats"] + 1):
            threads = cfg["local_threads"][:]
            order.shuffle(threads)
            for p in threads:
                yield suite, p, repeat


def summarize_sessions(root, cfg, jobs):
    references, runs, sessions = {}, [], {}
    for path in sorted(root.glob("suite_*/session.json")):
        session = read_json(path)
        sessions[path.parent.name] = {k: v for k, v in session.items() if k not in ("references", "trials")}
        for run in session["trials"]:
            if run["status"] == "ok":
                ref = run["reference_key"]
                if ref in references and references[ref] != run["result"]:
                    run["status"], run["error"] = "failed", "Result disagrees with another session"
                else:
                    references.setdefault(ref, run["result"])
            runs.append(run)
    # Preserve completed trial records even if a safety stop prevented a session summary.
    for path in sorted(root.glob("suite_*/trials.jsonl")):
        if (path.parent / "session.json").exists():
            continue
        for line in path.read_text().splitlines():
            item = json.loads(line)
            item["status"], item["error"] = "failed", "Session ended without verified telemetry"
            runs.append(item)
    results = {suite: summarize([r for r in runs if r["suite"] == suite], cfg["repeats"]) for suite in SUITES}
    for suite, items in results.items():
        for name, values in items.items():
            if not values["complete"]:
                continue
            base = {"B": "SortMergeJoin", "C": "64", "D": "uncached", "E": "10", "F": "1"}.get(
                suite, name.replace("-parquet", "-csv"))
            if not items.get(base, {}).get("complete"):
                continue
            base_t = items[base]["metrics"]["seconds"]["median"]
            own = values["metrics"]["seconds"]["median"]
            values["median_speedup"] = base_t / own
            values["median_time_reduction_pct"] = 100 * (base_t - own) / base_t
            if suite == "F":
                values.update(speedup(base_t, own, int(name)))
            if suite == "E":
                values.update(scale_growth=cfg["sources"][name]["rows"] / cfg["sources"]["10"]["rows"],
                              median_time_growth=own / base_t)
    write_json(root / "runs.json", runs)
    write_json(root / "summary.json", {"experiment": cfg["experiment"], "jobs": jobs, "sessions": sessions,
        "conditions": results, "verified_signatures": references})


def orchestrate(root):
    cfg = validate_config(read_json(CONFIG))
    new_path(root, OUTPUT)
    free = space()
    if min(n for n in free.values() if n is not None) < cfg["min_start_free_gib"] * GIB:
        raise ValueError("Insufficient initial free disk space")
    if mem_used()["swap_used_kib"]:
        raise ValueError("Initial swap is in use")
    root.mkdir()
    (root / "logs").mkdir()
    write_json(root / "config.json", cfg)
    start = monotonic()
    protected = protected_checksums(cfg)
    inputs = input_checksums(cfg)
    write_json(root / "preflight.json", {"started_at": now(), "free_disk": free, "memory": mem_used(),
        "environment": {"platform": platform.platform(), "python": platform.python_version(),
                        "java": subprocess.run(["java", "-version"], capture_output=True, text=True, check=True).stderr,
                        "cpu_threads": os.cpu_count(), "cpu_model": next((line.split(":", 1)[1].strip()
                    for line in Path("/proc/cpuinfo").read_text().splitlines() if line.startswith("model name")), None)},
        "protected_sha256": protected, "inputs_sha256": inputs})
    jobs = []
    try:
        for suite, threads, repeat in schedule(cfg):
            remaining = cfg["max_total_seconds"] - (monotonic() - start)
            if remaining <= 0:
                jobs.append({"suite": suite, "threads": threads, "repeat": repeat, "skipped": "overall time budget"})
                continue
            if suite == "C":
                path = root / "suite_C-probe" / "session.json"
                passed = {row["condition"] for row in read_json(path)["trials"]
                          if row["status"] == "ok" and not row.get("swap_used_kib")} if path.exists() else set()
                unsafe = sorted({"4", "8"} - passed)
                if unsafe:
                    write_json(root / "shuffle_safety.json", unsafe)
                    jobs.append({"suite": suite, "conditions": unsafe, "skipped": "partition safety probe did not pass"})
            name = f"F-{threads}-r{repeat}" if suite == "F" else suite
            cmd = [sys.executable, "-m", "scripts.run_m5_benchmark", "--output", str(root), "--worker", suite]
            if threads is not None:
                cmd.extend(("--threads", str(threads), "--repeat", str(repeat)))
            t0 = monotonic()
            with (root / "logs" / f"{name}.log").open("x", encoding="utf-8") as log:
                child = subprocess.Popen(cmd, stdout=log, stderr=subprocess.STDOUT, start_new_session=True)
                try:
                    code = child.wait(timeout=min(remaining, cfg["max_suite_seconds"] + 60))
                except subprocess.TimeoutExpired:
                    os.killpg(child.pid, signal.SIGTERM)
                    child.wait()
                    code = 124
            jobs.append({"suite": suite, "threads": threads, "repeat": repeat,
                         "command": cmd, "exit": code, "seconds": monotonic() - t0})
            print(f"{name}: exit={code}, {jobs[-1]['seconds']:.1f}s", flush=True)
            if suite == "prepare" and code:
                break
    finally:
        protection = {"prediction_files_unchanged": protected == protected_checksums(cfg),
                      "historical_inputs_unchanged": inputs == input_checksums(cfg)}
        write_json(root / "integrity.json", protection | {"total_seconds": monotonic() - start, "finished_at": now()})
        summarize_sessions(root, cfg, jobs)
    if not all(protection.values()):
        raise RuntimeError("A read-only source fingerprint changed")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--worker", choices=("prepare", "C-probe", *SUITES))
    parser.add_argument("--threads", type=int)
    parser.add_argument("--repeat", type=int)
    args = parser.parse_args()
    if args.worker:
        worker(args.worker, args.output, args.threads, args.repeat)
    else:
        orchestrate(args.output)


if __name__ == "__main__":
    main()
