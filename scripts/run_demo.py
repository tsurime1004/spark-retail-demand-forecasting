"""Run the synthetic-only Spark demo from a source checkout."""
import argparse
from contextlib import contextmanager
from datetime import datetime, timezone
import logging
import os
from pathlib import Path
import platform
import re
import shutil
import subprocess
import sys
from time import monotonic

PROJECT = Path(__file__).resolve().parents[1]
DEMO_LABEL = "SYNTHETIC DATA DEMO"


def new_output(project, requested=None):
    base = project / "results" / "demo"
    if base.resolve() != project.resolve() / "results" / "demo":
        raise ValueError("The results/demo root must not redirect to another directory.")
    stamp = datetime.now(timezone.utc).strftime("run-%Y%m%dT%H%M%S-%fZ")
    path = project / requested if requested is not None else base / stamp
    resolved = path.resolve()
    if not resolved.is_relative_to(base.resolve()) or resolved == base.resolve():
        raise ValueError("Choose a new output subdirectory under results/demo.")
    path.mkdir(parents=True, exist_ok=False)
    return path.resolve()


def java_version():
    executable = "java.exe" if os.name == "nt" else "java"
    home = os.environ.get("JAVA_HOME")
    java = Path(home) / "bin" / executable if home else shutil.which(executable)
    if not java or (home and not java.is_file()):
        raise RuntimeError("Java was not found. Install JDK 11, set JAVA_HOME or PATH, and run java -version.")
    try:
        probe = subprocess.run([str(java), "-version"], capture_output=True, text=True, timeout=10, check=True)
    except (OSError, subprocess.SubprocessError) as exc:
        raise RuntimeError("Java could not start. Check JAVA_HOME and run java -version.") from exc
    return (probe.stderr or probe.stdout).splitlines()[0]


def peak_rss_bytes(pid):
    """Return the OS working-set high-water mark where supported."""
    if sys.platform.startswith("linux"):
        for line in Path(f"/proc/{pid}/status").read_text(encoding="utf-8").splitlines():
            if line.startswith("VmHWM:"):
                return int(line.split()[1]) * 1024
    if os.name == "nt":
        import ctypes
        from ctypes import wintypes

        class ProcessMemoryCounters(ctypes.Structure):
            _fields_ = [
                ("size", wintypes.DWORD), ("faults", wintypes.DWORD),
                *[(name, ctypes.c_size_t) for name in ("peak_working_set", "working_set", "peak_paged",
                    "paged", "peak_nonpaged", "nonpaged", "pagefile", "peak_pagefile")],
            ]

        kernel, psapi = ctypes.windll.kernel32, ctypes.windll.psapi
        kernel.OpenProcess.argtypes = (wintypes.DWORD, wintypes.BOOL, wintypes.DWORD)
        kernel.OpenProcess.restype = wintypes.HANDLE
        kernel.CloseHandle.argtypes = (wintypes.HANDLE,)
        psapi.GetProcessMemoryInfo.argtypes = (wintypes.HANDLE, ctypes.POINTER(ProcessMemoryCounters), wintypes.DWORD)
        handle = kernel.OpenProcess(0x1000, False, pid)
        if handle:
            try:
                info = ProcessMemoryCounters()
                info.size = ctypes.sizeof(info)
                if psapi.GetProcessMemoryInfo(handle, ctypes.byref(info), info.size):
                    return info.peak_working_set
            finally:
                kernel.CloseHandle(handle)
    return None


def measured_peak(pid, logger):
    try:
        return peak_rss_bytes(pid)
    except OSError as exc:
        logger.warning("Memory peak unavailable for PID %s: %s", pid, exc)
        return None


@contextmanager
def stage(name, times, logger):
    logger.info("Starting %s", name)
    started = monotonic()
    yield
    times[name] = monotonic() - started
    logger.info("Finished %s in %.2fs", name, times[name])


def run_demo(args, output, logger, started):
    try:
        import pyspark
    except ModuleNotFoundError as exc:
        raise RuntimeError("PySpark is missing. Run python -m pip install -r requirements.txt in your environment.") from exc
    if pyspark.__version__ != "3.5.9":
        raise RuntimeError(f"PySpark {pyspark.__version__} found. Install the pinned version from requirements.txt.")
    java = java_version()
    from src.demo import pipeline, synthetic
    from src.models.m5_final import read_json, write_json
    from src.preprocessing.spark_session import create_spark

    times = {}
    raw = output / "synthetic_inputs"
    with stage("generate_synthetic_data", times, logger):
        generation = synthetic.generate(raw)
        write_json(output / "generation.json", generation)
        logger.info("  %s (%d stores, %d items, %d days)", generation["input_rows"],
                    generation["stores"], generation["items"], generation["days"])
    # Spark's gateway and local executors use loopback; the pipeline has no remote sources.
    os.environ["SPARK_LOCAL_IP"] = "127.0.0.1"
    os.environ["PYSPARK_PYTHON"] = sys.executable
    with stage("start_spark", times, logger):
        spark = create_spark("M5 Synthetic Demo", args.master, args.driver_memory, 4, True, {
            "spark.driver.host": "127.0.0.1", "spark.driver.bindAddress": "127.0.0.1",
            "spark.ui.enabled": "false", "spark.ui.showConsoleProgress": "false",
            "spark.sql.session.timeZone": "UTC", "spark.local.dir": str(output / "scratch"),
            "spark.sql.warehouse.dir": (output / "warehouse").as_uri(),
        })
    try:
        spark.sparkContext.setLogLevel("WARN")
        runtime_bean = spark.sparkContext._jvm.java.lang.management.ManagementFactory.getRuntimeMXBean()
        jvm_pid = int(runtime_bean.getName().split("@", 1)[0])
        settings = {"synthetic_data": True, "run_id": output.name, "spark_version": spark.version,
                    "java": java, "python": platform.python_version(), "os": platform.platform(),
                    "master": spark.sparkContext.master, "driver_memory": spark.conf.get("spark.driver.memory"),
                    "shuffle_partitions": int(spark.conf.get("spark.sql.shuffle.partitions")),
                    "aqe": spark.conf.get("spark.sql.adaptive.enabled"), "seed": synthetic.SEED,
                    "demo_gbt": pipeline.GBT, "network_sources": [], "credentials_required": False}
        write_json(output / "settings.json", settings)
        logger.info("Spark %s | %s | driver %s | shuffle partitions %d",
                    settings["spark_version"], settings["master"], settings["driver_memory"], settings["shuffle_partitions"])
        with stage("wide_to_long_quality_and_parquet", times, logger):
            history, calendar, quality = pipeline.load_history(spark, raw, output)
            write_json(output / "quality.json", quality)
            logger.info("  Wide %d -> Long %d rows (%d zero sales); calendar/price missing %d/%d",
                        quality["wide_rows"], quality["long_rows"], quality["zero_sales"],
                        quality["calendar_missing"], quality["price_missing"])
            logger.info("  Parquet verified after reload: %d files, %d bytes",
                        quality["parquet"]["files"], quality["parquet"]["bytes"])
        with stage("point_in_time_features", times, logger):
            features, evidence = pipeline.feature_grid(spark, raw, history)
            write_json(output / "availability.json", {"synthetic_data": True, **evidence})
            logger.info("  Train / validation / test feature keys: %d / %d / %d; time violations: %d",
                        evidence["train_rows"], evidence["validation_rows"], evidence["test_rows"],
                        evidence["availability_violations"])
        with stage("fit_predict_evaluate", times, logger):
            metrics = pipeline.forecast(features, history, read_json(PROJECT / "configs" / "m5_features.json"), output, logger)
            write_json(output / "metrics.json", metrics)
            logger.info("  %-15s %9s %9s %9s", "Model", "MAE", "RMSE", "WAPE %")
            for row in metrics["evaluation"]:
                wape = "undefined" if row["wape"] is None else f"{row['wape']:.3f}"
                logger.info("  %-15s %9.4f %9.4f %9s", row["model"], row["mae"], row["rmse"], wape)
            features.unpersist()
        with stage("mini_benchmark", times, logger):
            bench = pipeline.benchmark(spark, history, calendar, output)
            write_json(output / "benchmark.json", bench)
            for name, row in bench["measurements"].items():
                logger.info("  %-18s %7.4fs (%d input rows)", name, row["seconds"], row["rows"])
            history.unpersist()
        jvm_memory = measured_peak(jvm_pid, logger)
    finally:
        with stage("stop_spark", times, logger):
            spark.stop()
    runtime = {"synthetic_data": True, "status": "success", "wall_seconds": monotonic() - started,
               "stages_seconds": times, "peak_python_rss_bytes": measured_peak(os.getpid(), logger),
               "peak_jvm_rss_bytes": jvm_memory,
               "memory_definition": "OS per-process peak working set, measured separately"}
    write_json(output / "runtime.json", runtime)
    if jvm_memory is not None:
        logger.info("Peak JVM RSS: %.1f MiB", jvm_memory / 2**20)
    logger.info("SUCCESS | %.2fs | results: %s", runtime["wall_seconds"], output)


def main(argv=None):
    parser = argparse.ArgumentParser(description=f"{DEMO_LABEL}: run the Spark pipeline on generated data.")
    parser.add_argument("--master", default="local[2]", help='Local Spark master, e.g. "local[4]"')
    parser.add_argument("--driver-memory", default="2g", help="Spark JVM heap setting, e.g. 4g")
    parser.add_argument("--output", type=Path, help="A new path under results/demo")
    args = parser.parse_args(argv)
    if not re.fullmatch(r"local(?:\[(?:[1-9]\d*|\*)\])?", args.master):
        parser.error("--master must be local, local[N], or local[*]")
    if not re.fullmatch(r"[1-9]\d*[mMgG]", args.driver_memory):
        parser.error("--driver-memory must be a positive Spark size, e.g. 2g")
    started = monotonic()
    try:
        output = new_output(PROJECT, args.output)
    except (ValueError, OSError) as exc:
        parser.exit(2, f"DEMO FAILED: {exc}\n")
    logger = logging.Logger("spark-demo", level=logging.INFO)
    formatter = logging.Formatter("%(asctime)s %(message)s", datefmt="%H:%M:%S")
    for handler in (logging.StreamHandler(sys.stdout), logging.FileHandler(output / "run.log", encoding="utf-8")):
        handler.setFormatter(formatter)
        logger.addHandler(handler)
    logger.info("Spark Retail Demand Forecasting | %s", DEMO_LABEL)
    logger.info("Generated fixtures only. These values have no connection to the research results.")
    try:
        run_demo(args, output, logger, started)
    except Exception as exc:
        logger.error("FAILED | %s", exc)
        logger.info("Run log: %s", output / "run.log")
        return 1
    finally:
        for handler in logger.handlers:
            handler.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
