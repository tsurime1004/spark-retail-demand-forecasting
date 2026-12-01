"""Preserve official EIA WPSR Table 14 files and their release evidence."""
import argparse
import csv
from datetime import date, datetime, timezone
from decimal import Decimal
import hashlib
import io
import json
from pathlib import Path
import re
from time import sleep
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

from src.ingestion.download_fuel import PADD_LABELS, ROOT

INDEX = f"{ROOT}/petroleum/supply/weekly/archive/"
RELEASE_PATH = re.compile(r"(\d{4})/(\d{4}_\d{2}_\d{2})/wpsr_\2\.(?:php|html)")
START = date(2009, 12, 28)
END = date(2016, 5, 22)
SAMPLES = ("2011-08-03", "2012-01-05", "2016-03-23", "2016-04-20")


def releases(raw):
    return sorted({date.fromisoformat(stamp.replace("_", "-")) for _, stamp in
                   RELEASE_PATH.findall(raw.decode("utf-8", errors="replace"))
                   if START <= date.fromisoformat(stamp.replace("_", "-")) <= END})


def report_url(release):
    stamp = release.strftime("%Y_%m_%d")
    return f"{INDEX}{release.year}/{stamp}/csv/table14.csv"


def table_records(raw, release):
    rows = list(csv.reader(io.StringIO(raw.decode("cp1252"), newline="")))
    headers = [i for i, row in enumerate(rows) if len(row) > 3
               and row[0].strip().upper() == "STUB_1"
               and re.fullmatch(r"\d{1,2}/\d{1,2}", row[1].strip())]
    if len(headers) != 1:
        raise ValueError("Expected one dated weekly section")
    index = headers[0]
    days = []
    for value in rows[index][1:]:
        month, day = map(int, value.strip().split("/"))
        year = release.year - ((month, day) > (release.month, release.day))
        days.append(date(year, month, day))
    if (any((right-left).days != 7 for left, right in zip(days, days[1:]))
            or not 0 <= (release - days[-1]).days <= 14
            or any(day.weekday() != 0 for day in days)):
        raise ValueError(f"Unexpected weekly dates for {release}: {days}")
    labels = {label.strip(): code for code, label in PADD_LABELS.items()}
    regular = False
    seen = set()
    records = []
    for row in rows[index + 1:]:
        if not row:
            continue
        label = row[0].strip()
        if label == "Regular":
            regular = True
            continue
        if label in ("Midgrade", "Premium", "On-Highway Diesel Fuel"):
            break
        if regular and label in labels:
            code = labels[label]
            if code in seen:
                raise ValueError("Duplicate PADD row")
            seen.add(code)
            for day, token in zip(days, row[1:], strict=True):
                value = Decimal(token)
                if not value.is_finite() or not 0 < value <= 10:
                    raise ValueError(f"Invalid regional price: {token}")
                records.append((code, day, value))
    if seen != set(labels.values()):
        raise ValueError(f"Incomplete coverage: {seen}")
    return records


def save_response(path, url, parse):
    meta = path.with_suffix(path.suffix + ".json")
    if path.is_file() and meta.is_file():
        body = path.read_bytes()
        info = json.loads(meta.read_text())
        if info["source_url"] != url or info["sha256"] != hashlib.sha256(body).hexdigest():
            raise ValueError("Cached source identity or checksum mismatch")
        return parse(body), False
    if path.exists() or meta.exists():
        raise ValueError(f"Incomplete cache: {path}")
    for attempt in range(2):
        sleep(1)
        try:
            request = Request(url, headers={"User-Agent": "M5 academic retail research archive audit"})
            with urlopen(request, timeout=15) as response:
                if not response.geturl().startswith(ROOT + "/"):
                    raise ValueError("Unexpected redirect outside EIA")
                body = response.read(2 * 1024**2 + 1)
            if len(body) > 2 * 1024**2:
                raise ValueError("Response exceeded the file size limit")
            result = parse(body)
            info = {"source_url": url, "retrieved_utc": datetime.now(timezone.utc).isoformat(),
                    "sha256": hashlib.sha256(body).hexdigest(), "bytes": len(body)}
            with path.open("xb") as handle:
                handle.write(body)
            with meta.open("x", encoding="utf-8") as handle:
                json.dump(info, handle)
            return result, True
        except HTTPError as error:
            if error.code not in (500, 502, 503, 504) or attempt:
                raise
        except (URLError, TimeoutError):
            if attempt:
                raise
        sleep(3)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--sample", action="store_true")
    parser.add_argument("--output", type=Path, default=Path("data/raw/fuel/wpsr_archive"))
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=True)
    listed, _ = save_response(args.output / "index.html", INDEX, releases)
    if not listed:
        raise ValueError("No official archive dates found")
    selected = [day for day in listed if not args.sample or str(day) in SAMPLES]
    if args.sample and len(selected) != len(SAMPLES):
        raise ValueError(f"Unexpected sample dates: {selected}")
    print(json.dumps({"listed": len(listed), "selected": len(selected),
                      "first": str(listed[0]), "last": str(listed[-1])}), flush=True)
    for release in selected:
        filename = args.output / f"{release}_table14.csv"
        try:
            rows, downloaded = save_response(filename, report_url(release), lambda raw: table_records(raw, release))
            print(json.dumps({"release": str(release), "rows": len(rows),
                              "downloaded": downloaded, "bytes": filename.stat().st_size}), flush=True)
        except HTTPError as error:
            print(json.dumps({"release": str(release), "http_status": error.code}), flush=True)
            if error.code in (401, 403, 429):
                raise
        except (ValueError, ArithmeticError, URLError, TimeoutError) as error:
            print(json.dumps({"release": str(release), "error": str(error)}), flush=True)
            if isinstance(error, (URLError, TimeoutError)):
                raise


if __name__ == "__main__":
    main()
