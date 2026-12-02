"""Shared validation-only dates, candidate ranking, and cross-fold summaries."""
from datetime import timedelta
from statistics import mean, pstdev

from pyspark.sql import functions as F

from src.features.m5_features import TEST, choose_origins


def check_origin(origin):
    if origin + timedelta(days=28) > TEST:
        raise ValueError("Validation window overlaps final test")


def train_origin_sample(pool, validation_origin, size, explicit=None):
    check_origin(validation_origin)
    base = choose_origins(pool, size) if explicit is None else sorted(set(explicit))
    if not base or not set(base) <= set(pool):
        raise ValueError("Unknown or empty training origin list")
    valid = [day for day in base if day + timedelta(days=28) <= validation_origin]
    if not valid or (explicit is not None and valid != base):
        raise ValueError("Training origins cross the validation cutoff")
    return valid


def fold_violation(origin):
    check_origin(origin)
    split, target, reference, horizon = [F.col(c) for c in ("split", "target_date", "origin_date", "horizon")]
    return F.coalesce(
        (~split.isin("train", "validation") | ~horizon.between(1, 28)
         | (target != F.date_add(reference, horizon))
         | ((split == "train") & (F.date_add(reference, 28) > F.lit(origin)))
         | ((split == "validation") & (reference != F.lit(origin)))
         | (target > F.lit(origin + timedelta(days=28)))), F.lit(True))


def winner(candidates, tolerance):
    scores = {}
    for name, run in candidates.items():
        if run["validation_origin"] != "2016-03-27" or "test" in run["counts"]:
            raise ValueError("Candidates must use the common validation-only window")
        scores[name] = mean(run["models"][key]["overall"]["wape"] for key in "ABCDE")
    low = min(scores.values())
    selected = min((name for name in scores if scores[name] - low <= tolerance),
                   key=lambda name: (candidates[name]["config"]["gbt"]["maxIter"],
                                     candidates[name]["config"]["gbt"]["maxDepth"], name))
    return selected, scores


def summarize_folds(runs):
    if len({run["validation_origin"] for run in runs}) != len(runs):
        raise ValueError("Repeated validation origin")
    result = {}
    for name in runs[0]["models"]:
        values = [run["models"][name]["overall"] for run in runs]
        stats = {}
        for key in ("mae", "rmse", "wape"):
            vals = [v[key] for v in values if v[key] is not None]
            stats[key] = (dict(mean=mean(vals), std_population=pstdev(vals), minimum=min(vals),
                               maximum=max(vals)) if vals else None)
        actual = sum(v["actual_total"] for v in values)
        stats["pooled_wape"] = 100 * sum(v["absolute_error_total"] for v in values) / actual if actual else None
        stats["folds"] = [dict(origin=run["validation_origin"], **v) for run, v in zip(runs, values)]
        if name in "BCDE":
            deltas = [run["models"][name]["vs_model_a"]["wape_reduction_pp"] for run in runs]
            stats["wape_direction_vs_a"] = {"better": sum(d > 0 for d in deltas if d is not None),
                                           "worse": sum(d < 0 for d in deltas if d is not None),
                                           "tied": sum(d == 0 for d in deltas), "folds": deltas}
        result[name] = stats
    return result
