"""Summarize local M5 ETL logs and Spark task metrics as JSON."""
import argparse
import json
from pathlib import Path


def event_metrics(events):
    totals = dict(task_gc_ms=0, shuffle_read_bytes=0, shuffle_write_bytes=0,
                  memory_spill_bytes=0, disk_spill_bytes=0, tasks=0, failed_tasks=0)
    for path in sorted(events.iterdir()):
        if path.name.startswith(".") or not path.is_file():
            continue
        with path.open() as source:
            for line in source:
                entry = json.loads(line)
                if entry["Event"] != "SparkListenerTaskEnd":
                    continue
                metrics = entry.get("Task Metrics", {})
                read = metrics.get("Shuffle Read Metrics", {})
                write = metrics.get("Shuffle Write Metrics", {})
                totals["tasks"] += 1
                totals["failed_tasks"] += entry.get("Task End Reason", {}).get("Reason") != "Success"
                totals["task_gc_ms"] += metrics.get("JVM GC Time", 0)
                totals["shuffle_read_bytes"] += read.get("Remote Bytes Read", 0) + read.get("Local Bytes Read", 0)
                totals["shuffle_write_bytes"] += write.get("Shuffle Bytes Written", 0)
                totals["memory_spill_bytes"] += metrics.get("Memory Bytes Spilled", 0)
                totals["disk_spill_bytes"] += metrics.get("Disk Bytes Spilled", 0)
    return totals


def summarize(log):
    records = {}
    blocks = []
    with log.open() as source:
        for line in source:
            row = json.loads(line)
            stage = row.pop("stage")
            if stage == "block":
                blocks.append(row)
            else:
                records[stage] = row
    events = Path(records["configuration"]["events"])
    work = events.parent.parent
    records["event_metrics"] = event_metrics(events)
    records["blocks"] = blocks
    records["staging_bytes"] = {
        name: sum(path.stat().st_size for path in (work / name).rglob("*.parquet"))
        for name in ("wide", "long")
    }
    return records


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("logs", nargs="+", type=Path)
    for log in parser.parse_args().logs:
        result = summarize(log)
        destination = log.with_suffix(".summary.json")
        destination.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
        print(destination)


if __name__ == "__main__":
    main()
