"""Download and validate city-level Open-Meteo archive responses."""
import argparse
import hashlib
import json
import math
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import urlencode
from urllib.request import urlopen

ENDPOINT = "https://archive-api.open-meteo.com/v1/archive"
START = date(2010, 1, 1)
END = date(2016, 5, 22)
PACIFIC = "America/Los_Angeles"
CENTRAL = "America/Chicago"
CITIES = {
    "los_angeles": (34.05223, -118.24368, PACIFIC),
    "san_francisco": (37.77493, -122.41942, PACIFIC),
    "sacramento": (38.58157, -121.49440, PACIFIC),
    "houston": (29.76328, -95.36327, CENTRAL),
    "dallas": (32.78306, -96.80667, CENTRAL),
    "austin": (30.26715, -97.74306, CENTRAL),
    "milwaukee": (43.03890, -87.90647, CENTRAL),
    "madison": (43.07305, -89.40123, CENTRAL),
    "green_bay": (44.51916, -88.01983, CENTRAL),
}
UNITS = {
    "temperature_2m_mean": "°C",
    "temperature_2m_max": "°C",
    "precipitation_sum": "mm",
}
MODELS = ("era5_land", "era5")
DEFAULT_OUTPUT = Path(__file__).resolve().parents[2] / "data/raw/weather"


def request_url(city, end, model, units):
    latitude, longitude, zone = CITIES[city]
    params = {
        "latitude": latitude,
        "longitude": longitude,
        "start_date": START,
        "end_date": end,
        "daily": ",".join(units),
        "models": model,
        "timezone": zone,
        "temperature_unit": "celsius",
        "precipitation_unit": "mm",
        "cell_selection": "land",
    }
    return f"{ENDPOINT}?{urlencode(params)}"


def audit(city, raw, end, units):
    response = json.loads(raw)
    daily = response["daily"]
    days = daily["time"]
    expected = [(START + timedelta(days=i)).isoformat() for i in range((end - START).days + 1)]
    duplicates = len(days) - len(set(days))
    missing_dates = len(set(expected) - set(days))
    if days != expected:
        raise ValueError(f"date sequence mismatch ({duplicates} duplicates, {missing_dates} missing dates)")
    if response["timezone"] != CITIES[city][2] or response["daily_units"]["time"] != "iso8601":
        raise ValueError("unexpected timezone or date unit")

    missing = {}
    ranges = {}
    for name, unit in units.items():
        values = daily[name]
        if len(values) != len(days) or response["daily_units"][name] != unit:
            raise ValueError(f"unexpected array length or unit for {name}")
        numeric = [value for value in values if value is not None]
        if any(type(value) not in (int, float) or not math.isfinite(value) for value in numeric):
            raise ValueError(f"non-finite or non-numeric value in {name}")
        missing[name] = len(values) - len(numeric)
        ranges[name] = [min(numeric), max(numeric)] if numeric else None

    anomalies = {}
    if "temperature_2m_mean" in units:
        anomalies["temperature_outside_minus60_to_60"] = sum(
            value is not None and not -60 <= value <= 60
            for name in ("temperature_2m_mean", "temperature_2m_max")
            for value in daily[name]
        )
        anomalies["mean_above_max"] = sum(
            mean is not None and maximum is not None and mean > maximum
            for mean, maximum in zip(daily["temperature_2m_mean"], daily["temperature_2m_max"])
        )
    anomalies["precipitation_outside_0_to_500"] = sum(
        value is not None and not 0 <= value <= 500 for value in daily["precipitation_sum"]
    )
    complete = sum(all(value is not None for value in row) for row in zip(*(daily[n] for n in units)))
    return {
        "city": city,
        "grid": [response["latitude"], response["longitude"]],
        "timezone": response["timezone"],
        "rows": len(days),
        "first": days[0],
        "last": days[-1],
        "duplicates": duplicates,
        "missing": missing,
        "complete_days": complete,
        "anomalies": anomalies,
        "ranges": ranges,
        "bytes": len(raw),
        "sha256": hashlib.sha256(raw).hexdigest(),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--city", choices=CITIES, help="Select one city")
    parser.add_argument("--model", choices=MODELS, default="era5_land", help="ERA5 requests precipitation only")
    parser.add_argument("--output-dir", type=Path, default=DEFAULT_OUTPUT)
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument("--sample", action="store_true", help="Check three days without storing data")
    modes.add_argument("--verify-only", action="store_true", help="Validate existing responses offline")
    args = parser.parse_args()
    if args.sample and not args.city:
        parser.error("--sample requires --city")
    end = START + timedelta(days=2) if args.sample else END
    units = UNITS if args.model == "era5_land" else {"precipitation_sum": UNITS["precipitation_sum"]}
    suffix = "" if args.model == "era5_land" else "_era5"
    failed = False
    for city in (args.city,) if args.city else CITIES:
        path = args.output_dir / f"{city}{suffix}.json"
        url = request_url(city, end, args.model, units)
        try:
            if args.verify_only or (path.is_file() and not args.sample):
                result = audit(city, path.read_bytes(), end, units)
                result["mode"] = "existing"
            else:
                with urlopen(url, timeout=60) as response:
                    raw = response.read()
                result = audit(city, raw, end, units)
                if not args.sample:
                    path.parent.mkdir(parents=True, exist_ok=True)
                    with path.open("xb") as output:
                        output.write(raw)
                result["mode"] = "sample" if args.sample else "downloaded"
                result["retrieved_utc"] = datetime.now(timezone.utc).isoformat()
            result["model"] = args.model
            result["url"] = url
            print(json.dumps(result, ensure_ascii=False), flush=True)
        except (OSError, ValueError, KeyError, TypeError) as error:
            failed = True
            print(json.dumps({"city": city, "error": str(error)}), flush=True)
    return int(failed)


if __name__ == "__main__":
    raise SystemExit(main())
