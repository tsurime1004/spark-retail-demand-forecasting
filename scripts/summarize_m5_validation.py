"""Persist candidate selection and cross-fold summaries from completed validation runs."""
import argparse
import json
from pathlib import Path

from src.models.m5_validation import summarize_folds, winner


def load(path):
    return json.loads(path.read_text())


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=("candidates", "folds", "expansion_gate"))
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("inputs", nargs="+", type=Path)
    args = parser.parse_args()
    runs = [load(path) for path in args.inputs]
    if args.mode == "candidates":
        config = load(Path("configs/m5_model_validation.json"))
        candidates = dict(zip(config["candidates"], runs, strict=True))
        for name, run in candidates.items():
            expected = config["candidates"][name]
            if any(run["config"]["gbt"][key] != value for key, value in expected.items()):
                raise ValueError(f"Wrong configuration for candidate {name}")
        first = runs[0]
        shared = ("input", "series", "counts", "train_origins", "series_partitions", "fuel_common")
        for run in runs[1:]:
            if any(run[key] != first[key] for key in shared) or any(
                    run["models"][name]["features"] != first["models"][name]["features"] for name in "ABCDE"):
                raise ValueError("Candidates did not use identical inputs or features")
        result_name, scores = winner(candidates, config["wape_tolerance_pp"])
        result = {"selected": result_name, "mean_validation_wape": scores, "runs": candidates}
    elif args.mode == "folds":
        result = summarize_folds(runs)
    else:
        cfg = load(Path("configs/m5_model_validation.json"))["expansion_gate"]
        features, models = runs
        gib = 2**30
        observations = {
            "driver_rss_gib": max(r["resources"]["jvm_peak_rss_kib"] / 2**20 for r in runs),
            "system_used_gib": max(r["resources"]["system_used_kib"] / 2**20 for r in runs),
            "task_failures": sum(r["events"]["failed_tasks"] for r in runs),
            "swap_kib": max(r["resources"]["swap_used_kib"] for r in runs),
            "spill_bytes": sum(r["events"]["disk_spill_bytes"] for r in runs),
            "model_stage_seconds": models["total_seconds_before_stop"],
            "minimum_disk_gib": min(r["resources"].get(key, float("inf")) / gib for r in runs
                                    for key in ("minimum_local_free_bytes", "minimum_host_free_bytes")),
        }
        allowed = (observations["driver_rss_gib"] <= cfg["max_driver_rss_gib"]
                   and observations["system_used_gib"] <= cfg["max_system_used_gib"]
                   and observations["model_stage_seconds"] <= cfg["max_training_stage_seconds"]
                   and observations["minimum_disk_gib"] >= 30
                   and not any(observations[key] for key in ("task_failures", "swap_kib", "spill_bytes")))
        result = {"eligible": allowed, "observations": observations, "thresholds": cfg}
    with args.output.open("x", encoding="utf-8") as dest:
        json.dump(result, dest, indent=2, allow_nan=False)
        dest.write("\n")


if __name__ == "__main__":
    main()
