"""Download and audit EIA weekly regular gasoline price histories."""
import argparse
import csv
import hashlib
import io
import json
import re
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from html import unescape
from pathlib import Path
from urllib.parse import urlencode
from urllib.request import urlopen

ROOT = "https://www.eia.gov"
HISTORY = f"{ROOT}/dnav/pet/hist/LeafHandler.ashx"
ARCHIVE = f"{ROOT}/petroleum/supply/weekly/archive/2016/2016_04_20"
OUTPUT = Path(__file__).resolve().parents[2] / "data/raw/fuel"
START = date(2010, 1, 1)
END = date(2016, 5, 22)
BOUNDARY = date(2009, 12, 28)
RELEASE = date(2016, 4, 20)
CUTOFF = date(2016, 4, 24)
REGIONS = {
    "R50": "West Coast", "R30": "Gulf Coast", "R20": "Midwest",
    "SCA": "California", "STX": "Texas",
}
PADD_LABELS = {
    "R50": "    West Coast (PADD 5)",
    "R30": "    Gulf Coast (PADD 3)",
    "R20": "    Midwest (PADD 2)",
}


def source_file(directory, name, url, verify_only, parse):
    path = directory / name
    sidecar = directory / f"{name}.metadata.json"
    if verify_only or path.exists():
        raw = path.read_bytes()
        metadata = json.loads(sidecar.read_text(encoding="utf-8"))
        if metadata["source"] != url:
            raise ValueError(f"Source mismatch for {name}")
        parsed = parse(raw)
    else:
        with urlopen(url, timeout=45) as response:
            raw = response.read()
        parsed = parse(raw)
        metadata = {"source": url, "retrieved_utc": datetime.now(timezone.utc).isoformat()}
        directory.mkdir(parents=True, exist_ok=True)
        with path.open("xb") as handle:
            handle.write(raw)
        with sidecar.open("x", encoding="utf-8") as handle:
            json.dump(metadata, handle, indent=2)
            handle.write("\n")
    info = {"file": name, "bytes": len(raw), "sha256": hashlib.sha256(raw).hexdigest(), **metadata}
    return parsed, info


def history_rows(raw, region):
    page = raw.decode("cp1252")
    title = f"Weekly {region} Regular All Formulations Retail Gasoline Prices"
    if not re.search(f"<title>{title} +\\(Dollars per Gallon\\)</title>", page):
        raise ValueError(f"Missing expected EIA series title for {region}")
    months = re.findall(r"<td class='B6'>([^<]*)</td>(.*?)(?=</tr>)", page, re.S)
    rows = []
    for marker, cells in months:
        month = unescape(marker).strip()
        year = int(month.split("-")[0])
        entries = re.findall(r"<td class='B5'>([^<]*)</td>\s*<td class='B3'>([^<]*)</td>", cells)
        if len(entries) != 5:
            raise ValueError(f"Unexpected weekly cells in {month}")
        for day, price in entries:
            day, price = (unescape(value).strip() for value in (day, price))
            if day:
                observed = date.fromisoformat(f"{year}-{day.replace('/', '-')}")
                if observed.strftime("%Y-%b") != month:
                    raise ValueError(f"Observation outside displayed month: {observed}")
                rows.append((observed, price))
            elif price:
                raise ValueError(f"Undated price in {month}")
    if not rows:
        raise ValueError("No observations in history page")
    return rows


def series_audit(rows):
    expected = set()
    day = BOUNDARY + timedelta(days=7)
    while day <= END:
        expected.add(day)
        day += timedelta(days=7)
    target = [(day, value) for day, value in rows if START <= day <= END]
    dates = [day for day, _ in target]
    valid = []
    invalid = 0
    missing = 0
    for day, value in target:
        if value in ("", "-", "--", "NA", "W"):
            missing += 1
        elif re.fullmatch(r"[0-9]+\.[0-9]{3}", value) and 0 < Decimal(value) <= 10:
            valid.append((day, Decimal(value)))
        else:
            invalid += 1
    if not valid:
        raise ValueError("No usable prices in the analysis window")
    sorted_values = sorted(valid)
    max_move = max((abs(y - x) for (_, x), (_, y) in zip(sorted_values, sorted_values[1:])), default=0)
    values = [value for _, value in valid]
    return {
        "raw_rows": len(rows), "raw_start": str(min(day for day, _ in rows)),
        "raw_end": str(max(day for day, _ in rows)), "target_rows": len(target),
        "target_start": str(min(dates)), "target_end": str(max(dates)),
        "expected_weeks": len(expected), "covered_weeks": len(expected & {day for day, _ in valid}),
        "missing_date_count": len(expected - set(dates)),
        "unexpected_date_count": len(set(dates) - expected),
        "duplicate_count": len(dates) - len(set(dates)), "missing_value_count": missing,
        "invalid_value_count": invalid, "min": str(min(values)), "max": str(max(values)),
        "max_weekly_move": str(max_move),
        "boundary_price": next((v for d, v in rows if d == BOUNDARY), None),
    }


def release_page(raw):
    page = raw.decode("utf-8", errors="replace")
    normalized = " ".join(unescape(re.sub(r"<[^>]*>", " ", page)).split())
    if "Release Date: April 20, 2016" not in normalized or "Retail Motor Gasoline" not in normalized:
        raise ValueError("Could not verify April 20 EIA archive publication")
    return RELEASE


def archive_prices(raw):
    rows = list(csv.reader(io.StringIO(raw.decode("cp1252"), newline="")))
    weekly = next((row for row in rows if row[:2] == ["STUB_1", "2/1"]), None)
    if weekly is None or weekly[-1] != "4/18":
        raise ValueError("Unexpected weekly observation dates in archive")
    dates = [datetime.strptime(f"2016/{value}", "%Y/%m/%d").date() for value in weekly[1:]]
    table = {row[0]: row[1:] for row in rows if row and row[0] in PADD_LABELS.values()}
    # Leading spaces distinguish regular gasoline rows from the diesel rows.
    values = {code: dict(zip(dates, map(Decimal, table[label]), strict=True))
              for code, label in PADD_LABELS.items()}
    return values, sum(bool(row) and row[0].strip("\x1a").strip() != "" for row in rows) - 2


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output-dir", type=Path, default=OUTPUT)
    parser.add_argument("--verify-only", action="store_true")
    args = parser.parse_args()
    histories = {}
    for code, region in REGIONS.items():
        series_id = f"EMM_EPMR_PTE_{code}_DPG"
        query = urlencode({"f": "W", "n": "PET", "s": series_id})
        rows, file_info = source_file(args.output_dir, f"{series_id}.html", f"{HISTORY}?{query}",
                                      args.verify_only, lambda raw: history_rows(raw, region))
        stats = series_audit(rows)
        histories[code] = dict(rows)
        print(json.dumps({"series": series_id, **stats, **file_info}), flush=True)
        issues = ("missing_date_count", "unexpected_date_count", "duplicate_count",
                  "missing_value_count", "invalid_value_count")
        if any(stats[key] for key in issues):
            raise ValueError(f"Failed target coverage audit for {series_id}")

    available, page_info = source_file(args.output_dir, "wpsr_2016-04-20.html",
        f"{ARCHIVE}/wpsr_2016_04_20.php", args.verify_only, release_page)
    (archived, records), csv_info = source_file(args.output_dir, "wpsr_2016-04-20_table14.csv",
        f"{ARCHIVE}/csv/table14.csv", args.verify_only, archive_prices)
    if available >= CUTOFF:
        raise ValueError("Archive release falls outside the candidate information set")
    prices = {}
    for code, values in archived.items():
        last = max(values)
        later = min(day for day in histories[code] if day > last)
        if later <= CUTOFF:
            raise ValueError(f"Archive does not cover the last possible observation for {code}")
        differences = sum(price != Decimal(histories[code][day]) for day, price in values.items())
        prices[code] = {"observation_date": str(last), "price": str(values[last]),
                        "next_observation_date": str(later), "compared": len(values), "differences": differences}
    print(json.dumps({"archive_html": page_info, "archive_csv": csv_info, "archive_data_rows": records,
                      "available_by": str(available), "cutoff": str(CUTOFF), "prices": prices}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
