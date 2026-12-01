"""Collect and audit public FRED CSV and ALFRED vintage exports."""
import argparse
import csv
import hashlib
import io
import json
import re
from collections import defaultdict
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
from html.parser import HTMLParser
from pathlib import Path
from urllib.parse import urlencode
from urllib.request import Request, urlopen
from zipfile import ZipFile

SERIES = ("CAUR", "TXUR", "WIUR", "CPIAUCSL")
START = "2010-01-01"
END = "2016-05-22"
FRED = "https://fred.stlouisfed.org/graph/fredgraph.csv"
ALFRED = "https://alfred.stlouisfed.org/series/downloaddata"
OUTPUT = Path(__file__).resolve().parents[2] / "data/raw/economics"
MONTHS = {day for year in range(int(START[:4]), int(END[:4]) + 1)
          for month in range(1, 13) if START <= (day := f"{year:04}-{month:02}-01") <= END}
CUTOFFS = ("2011-01-29", "2016-05-22")


class VintageOptions(HTMLParser):
    def __init__(self):
        super().__init__()
        self.in_vintages = False
        self.dates = set()

    def handle_starttag(self, tag, attrs):
        fields = dict(attrs)
        if tag == "select":
            self.in_vintages = fields.get("id") == "form_selected_vintage_dates"
        if self.in_vintages and tag == "option":
            value = fields.get("value", "")
            if re.fullmatch(r"\d{4}-\d{2}-\d{2}", value) and value >= START:
                self.dates.add(value)

    def handle_endtag(self, tag):
        if tag == "select":
            self.in_vintages = False


def download(url, form=None):
    encoded = urlencode(form, doseq=True).encode() if form else None
    with urlopen(Request(url, data=encoded), timeout=45) as response:
        return response.read()


def get_raw(path, url, params, expected, verify_only, form=None):
    metadata_path = path.with_suffix(path.suffix + ".metadata.json")
    if path.exists() or verify_only:
        raw = path.read_bytes()
    else:
        raw = download(url, form)
        if not raw.startswith(expected):
            raise ValueError(f"Unexpected response format for {path.name}")
        timestamp = datetime.now(timezone.utc).isoformat()
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("xb") as output:
            output.write(raw)
        with metadata_path.open("x", encoding="utf-8") as output:
            json.dump({"source": url, "query": params, "retrieved_utc": timestamp},
                      output, indent=2)
            output.write("\n")
    if not raw.startswith(expected):
        raise ValueError(f"Unexpected saved format for {path.name}")
    metadata = json.loads(metadata_path.read_text()) if metadata_path.exists() else {}
    if metadata.get("source", url) != url:
        raise ValueError(f"Unexpected source for {path.name}")
    return raw, {"file": path.name, "bytes": len(raw), "sha256": hashlib.sha256(raw).hexdigest(),
                 "retrieved_utc": metadata.get("retrieved_utc")}


def read_rows(raw, fields, zipped=False):
    if zipped:
        with ZipFile(io.BytesIO(raw)) as archive:
            name, = (name for name in archive.namelist() if name.endswith(".csv"))
            raw = archive.read(name)
    reader = csv.DictReader(io.StringIO(raw.decode("utf-8-sig"), newline=""))
    if reader.fieldnames != fields:
        raise ValueError(f"Unexpected CSV header: {reader.fieldnames}")
    rows = list(reader)
    if not rows or any(None in row or None in row.values() for row in rows):
        raise ValueError("Empty CSV or inconsistent row length")
    return rows


def inspect(rows, series, period_column):
    months = set()
    missing = 0
    anomalies = 0
    values = []
    for row in rows:
        month = row[period_column]
        if month not in MONTHS:
            raise ValueError(f"Unexpected observation month {month}")
        months.add(month)
        raw_value = row[series]
        if raw_value in ("", "."):
            missing += 1
            continue
        value = Decimal(raw_value)
        if not value.is_finite():
            anomalies += 1
            continue
        anomalies += (value <= 0 if series == "CPIAUCSL" else not 0 <= value <= 100)
        values.append(value)
    return {"rows": len(rows), "months": len(months), "missing_months": sorted(MONTHS - months),
            "missing_values": missing, "anomalies": anomalies,
            "min": str(min(values)) if values else None, "max": str(max(values)) if values else None}


def audit(series, latest_raw, initial_raw, history_raw):
    obs, low, high = "period_start_date", "realtime_start_date", "realtime_end_date"
    latest = read_rows(latest_raw, ["observation_date", series])
    initial = read_rows(initial_raw, [obs, series, low], zipped=True)
    history = read_rows(history_raw, [obs, series, low, high], zipped=True)
    stats = {name: inspect(rows, series, column) for name, rows, column in (
        ("latest", latest, "observation_date"), ("initial", initial, obs), ("history", history, obs))}
    groups = defaultdict(list)
    for row in history:
        first = date.fromisoformat(row[low])
        last = date.max if row[high] in ("", ".") else date.fromisoformat(row[high])
        if first < date.fromisoformat(row[obs]) or first > last:
            raise ValueError(f"Invalid vintage interval: {row}")
        groups[row[obs]].append((first, last, row[series]))
    for values in groups.values():
        values.sort()
    for name, keys in (
        ("latest", [r["observation_date"] for r in latest]),
        ("initial", [r[obs] for r in initial]),
        ("history", [(r[obs], r[low]) for r in history]),
    ):
        stats[name]["duplicate_keys"] = len(keys) - len(set(keys))
    if any(item["duplicate_keys"] for item in stats.values()):
        raise ValueError("Duplicate observation or vintage key")
    stats["history"]["distinct_start_dates"] = len({row[low] for row in history})
    stats["history"]["overlaps"] = sum(left[1] >= right[0] for values in groups.values()
                                       for left, right in zip(values, values[1:]))
    stats["history"]["internal_gaps"] = sum(
        right[0] - left[1] > timedelta(days=1) for values in groups.values()
        for left, right in zip(values, values[1:])
    )
    def valid(value):
        return value not in (None, "", ".")

    latest_values = {r["observation_date"]: r[series] for r in latest if valid(r[series])}
    initial_values = {r[obs]: r[series] for r in initial if valid(r[series])}
    dates = {r[obs]: date.fromisoformat(r[low]) for r in initial if valid(r[series])}
    if any(day < date.fromisoformat(month) for month, day in dates.items()):
        raise ValueError("Initial vintage precedes observation month")
    stats["initial"]["first_date"], stats["initial"]["last_date"] = map(str, (min(dates.values()), max(dates.values())))
    stats["initial"]["history_mismatches"] = sum(
        not groups[month] or groups[month][0][0] != day or not valid(groups[month][0][2])
        or Decimal(groups[month][0][2]) != Decimal(initial_values[month]) for month, day in dates.items()
    )

    def compare(values):
        deltas = [abs(Decimal(value) - Decimal(latest_values[month]))
                  for month, value in values.items() if month in latest_values]
        return {"compared": len(deltas), "different": sum(delta != 0 for delta in deltas),
                "max_abs_delta": str(max(deltas)) if deltas else None}

    stats["initial_vs_latest"] = compare(initial_values)
    stats["as_of"] = {}
    for cutoff in CUTOFFS:
        anchor = date.fromisoformat(cutoff)
        # At date-only resolution, require the vintage to have started before the cutoff.
        previous = anchor - timedelta(days=1)
        snapshot = {month: value for month, intervals in groups.items()
                    for first, last, value in intervals if first <= previous <= last and valid(value)}
        most_recent = max(snapshot, default=None)
        stats["as_of"][cutoff] = {
            **compare(snapshot), "last_observation": most_recent,
            "last_value": snapshot.get(most_recent), "may_2016_initial": str(dates.get("2016-05-01")),
        }
    return stats


def collect(series, directory, verify_only):
    latest_url = f"{FRED}?{urlencode({'id': series, 'cosd': START, 'coed': END})}"
    archive_url = f"{ALFRED}?{urlencode({'seid': series})}"
    history_path = directory / f"{series}_realtime.zip"
    initial_path = directory / f"{series}_initial.zip"
    latest, latest_file = get_raw(directory / f"{series}_latest.csv", latest_url,
                                  {"observation_start": START, "observation_end": END}, b"observation_date", verify_only)
    vintages = []
    if not verify_only and (not history_path.exists() or not initial_path.exists()):
        options = VintageOptions()
        options.feed(download(archive_url).decode())
        vintages = sorted(options.dates)
        if not vintages:
            raise ValueError("ALFRED did not list archive vintages")
    form = {"form[units]": "lin", "form[obs_start_date]": START, "form[obs_end_date]": END,
            "form[selected_vintage_dates][]": vintages, "form[entered_vintage_dates]": " ".join(CUTOFFS),
            "form[file_format]": "csv", "form[download_data]": ""}
    data = []
    files = [latest_file]
    for path, mode in ((initial_path, "4"), (history_path, "1")):
        params = {**form, "form[file_type]": mode}
        if mode == "4":
            params["form[entered_vintage_dates]"] = ""
        raw, info = get_raw(path, archive_url, params, b"PK", verify_only, params)
        data.append(raw)
        files.append(info)
    return {"series": series, "files": files, **audit(series, latest, *data)}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--series", choices=SERIES)
    parser.add_argument("--output-dir", type=Path, default=OUTPUT)
    parser.add_argument("--verify-only", action="store_true")
    args = parser.parse_args()
    failed = False
    for series in (args.series,) if args.series else SERIES:
        try:
            print(json.dumps(collect(series, args.output_dir, args.verify_only)), flush=True)
        except (OSError, ValueError, InvalidOperation, KeyError, TypeError) as error:
            print(json.dumps({"series": series, "error": str(error)}), flush=True)
            failed = True
    return int(failed)


if __name__ == "__main__":
    raise SystemExit(main())
