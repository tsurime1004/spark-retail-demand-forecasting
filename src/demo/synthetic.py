"""Reproducible fixtures for the synthetic-only M5-shaped demonstration."""
import csv
from datetime import date, timedelta
from hashlib import sha256
from math import sin, tau
import random

from src.preprocessing.external_data import STATE_PADD
from src.preprocessing.m5_etl import CALENDAR_SCHEMA, IDS, PRICE_SCHEMA

SEED = 42
START = date(2022, 1, 3)
TRAIN = tuple(START + timedelta(days=i) for i in (35, 42, 49, 56, 63, 70))
VALIDATION = START + timedelta(days=98)
TEST = VALIDATION + timedelta(days=28)
END = TEST + timedelta(days=28)
DAYS = tuple(f"d_{i + 1}" for i in range((END - START).days + 1))
STATES = ("CA", "TX", "WI")
CATEGORIES = ("FOODS", "HOBBIES", "HOUSEHOLD")
STORES = 6
ITEMS = 9
SERIES = STORES * ITEMS
DEMAND = [("id", "string"), *((name, "string") for name in IDS), *((day, "int") for day in DAYS)]
WEATHER = [("state_id", "string"), ("date", "date"), ("temp_mean_c", "double"), ("temp_max_c", "double"),
           ("precip_mm", "double")]
ECONOMICS = [("series_id", "string"), ("observation_month", "date"), ("valid_from", "date"),
             ("valid_to", "date"), ("value", "decimal(12,4)")]
FUEL = [("padd_id", "string"), ("observation_date", "date"), ("available_date", "date"),
        ("price", "decimal(10,3)"), ("source_id", "string"), ("version", "string"),
        ("release_evidence", "string"), ("source_url", "string"), ("sha256", "string")]


def series_rows(rng):
    for state_index, state in enumerate(STATES):
        for store_number in (1, 2):
            store = f"{state}_{store_number}"
            for category_index, category in enumerate(CATEGORIES):
                dept = f"{category}_1"
                for item_number in range(1, 4):
                    item = f"{dept}_{item_number:03d}"
                    base = 2 + state_index * 0.25 + category_index * 0.65 + item_number * 0.7
                    daily = []
                    for i in range(len(DAYS)):
                        weekly = (0.1, -0.4, -0.2, 0.0, 0.45, 1.15, 0.85)[i % 7]
                        demand = rng.gauss(base + weekly + 0.5 * sin(tau * i / 90), 1.45)
                        daily.append(0 if rng.random() < 0.22 else max(0, round(demand)))
                    yield (f"{item}_{store}_evaluation", item, dept, category, store, state, *daily)


def calendar_rows():
    weekdays = ("Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday", "Sunday")
    for i, code in enumerate(DAYS):
        day = START + timedelta(days=i)
        yield (day, 22001 + i // 7, weekdays[day.weekday()], day.isoweekday(), day.month, day.year,
               code, "", "", "", "", 0, 0, 0)


def price_rows(series, rng):
    for row in series:
        for week in range((len(DAYS) + 6) // 7):
            yield row[4], row[1], 22001 + week, round(rng.uniform(2, 12), 2)


def weather_rows(rng):
    for index, state in enumerate(STATES):
        for i in range(len(DAYS)):
            temp = round(11 + (2 - index) * 4 + 6 * sin(tau * i / 154) + rng.gauss(0, 1), 2)
            rain = round(rng.expovariate(0.35), 2) if rng.random() < 0.29 else 0
            yield state, START + timedelta(days=i), temp, round(temp + 5 + rng.random() * 3, 2), rain


def economics_rows(rng):
    for month in (date(2021, 12, 1), *(date(2022, m, 1) for m in range(1, 7))):
        next_month = (month.replace(day=28) + timedelta(days=4)).replace(day=1)
        for index, code in enumerate(("CAUR", "TXUR", "WIUR", "CPIAUCSL")):
            value = round(rng.uniform(4, 8) if index < 3 else rng.uniform(260, 280), 4)
            yield code, month, next_month + timedelta(days=9), "", value


def fuel_rows(rng):
    for index, state in enumerate(STATES):
        # Early releases are missing by design; the same-date release is unavailable until tomorrow.
        for i in range(42 + index * 7, len(DAYS), 7):
            observed = START + timedelta(days=i)
            released = observed + timedelta(days=2 + index)
            source = f"synthetic-fuel-{state}-{observed}"
            yield (STATE_PADD[state], observed, released, round(rng.uniform(2.0, 4.5), 3), source, "demo",
                   "official_report", f"demo://{source}", sha256(source.encode()).hexdigest())


def generate(directory, seed=SEED):
    directory.mkdir()
    rng = random.Random(seed)
    series = list(series_rows(rng))
    tables = {"sales_train_evaluation": (DEMAND, series), "calendar": (CALENDAR_SCHEMA, calendar_rows()),
              "sell_prices": (PRICE_SCHEMA, price_rows(series, rng)), "weather": (WEATHER, weather_rows(rng)),
              "economics": (ECONOMICS, economics_rows(rng)), "fuel": (FUEL, fuel_rows(rng))}
    counts = {}
    for name, (schema, rows) in tables.items():
        with (directory / f"{name}.csv").open("x", encoding="utf-8", newline="") as stream:
            writer = csv.writer(stream)
            writer.writerow([field for field, _ in schema])
            counts[name] = 0
            for row in rows:
                writer.writerow(row)
                counts[name] += 1
    return {"synthetic_data": True, "seed": seed, "input_rows": counts, "stores": STORES, "items": ITEMS,
            "series": SERIES, "days": len(DAYS), "first_date": START, "last_date": END,
            "train_origins": TRAIN, "validation_origin": VALIDATION, "test_origin": TEST,
            "test_first_date": TEST + timedelta(days=1), "forecast_days": 28}
