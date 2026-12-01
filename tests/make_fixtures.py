"""Generate the offline test fixtures (deterministic). Run: python tests/make_fixtures.py

tests/fixtures/ecb_daily.csv mimics the ECB `format=csvdata` response for daily reference rates,
2023-01-02 to 2024-04-30 on TARGET business days. The six values for 2023-12-29 are the real ECB rates
(from the ECB's published table for that day); all other values are synthetic random walks pinned to
them, so the tests are reproducible without internet access.

tests/fixtures/ecb_periods.csv mimics the ECB monthly and annual series (averages "A" and period-end
"E") computed from the daily fixture and rounded the way the ECB publishes them, for reconciliation tests.
"""

from __future__ import annotations

import csv
import math
import random
import sys
from collections import defaultdict
from datetime import date, timedelta
from decimal import ROUND_HALF_UP, Decimal
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from fxpipe.target_calendar import is_business_day

FIXTURES = Path(__file__).resolve().parent / "fixtures"
START, END = date(2023, 1, 2), date(2024, 4, 30)
GOLDEN_DATE = date(2023, 12, 29)
# currency, real ECB rate per 1 EUR on 2023-12-29, decimals the ECB publishes, daily volatility, name
SERIES = [
    ("CZK", "24.724", 3, 0.0035, "Czech koruna"),
    ("DKK", "7.4529", 4, 0.0002, "Danish krone"),
    ("NOK", "11.2405", 4, 0.0060, "Norwegian krone"),
    ("PLN", "4.3395", 4, 0.0040, "Polish zloty"),
    ("RON", "4.9756", 4, 0.0008, "Romanian leu"),
    ("SEK", "11.0960", 4, 0.0055, "Swedish krona"),
]
HEADER = [
    "KEY",
    "FREQ",
    "CURRENCY",
    "CURRENCY_DENOM",
    "EXR_TYPE",
    "EXR_SUFFIX",
    "TIME_PERIOD",
    "OBS_VALUE",
    "OBS_STATUS",
    "OBS_CONF",
    "OBS_PRE_BREAK",
    "OBS_COM",
    "TIME_FORMAT",
    "BREAKS",
    "COLLECTION",
    "COMPILING_ORG",
    "DISS_ORG",
    "DOM_SER_IDS",
    "PUBL_ECB",
    "PUBL_MU",
    "PUBL_PUBLIC",
    "UNIT_INDEX_BASE",
    "COMPILATION",
    "COVERAGE",
    "DECIMALS",
    "NAT_TITLE",
    "SOURCE_AGENCY",
    "SOURCE_PUB",
    "TITLE",
    "TITLE_COMPL",
    "UNIT",
    "UNIT_MULT",
]


def _row(freq: str, ccy: str, suffix: str, period: str, value: str, decimals: int, name: str) -> list[str]:
    title = f"{name}/Euro"
    collection = {"A": "A", "E": "E"}[suffix]
    return [
        f"EXR.{freq}.{ccy}.EUR.SP00.{suffix}",
        freq,
        ccy,
        "EUR",
        "SP00",
        suffix,
        period,
        value,
        "A",
        "F",
        "",
        "",
        "P1D" if freq == "D" else ("P1M" if freq == "M" else "P1Y"),
        "",
        collection,
        "",
        "4F0",
        "",
        "",
        "",
        "",
        "",
        "",
        "",
        str(decimals),
        "",
        "4F0",
        "ECB Data Portal",
        title,
        f"ECB reference exchange rate, {title}, 2.15 pm (C.E.T.)",
        ccy,
        "0",
    ]


def business_days() -> list[date]:
    days, d = [], START
    while d <= END:
        if is_business_day(d):
            days.append(d)
        d += timedelta(days=1)
    return days


def daily_values(days: list[date]) -> dict[str, list[Decimal]]:
    rng = random.Random(20261130)
    out = {}
    for ccy, golden, decimals, vol, _ in SERIES:
        level, path = 1.0, []
        for _day in days:
            level *= math.exp(rng.gauss(0, vol))
            path.append(level)
        scale = float(golden) / path[days.index(GOLDEN_DATE)]
        quant = Decimal(1).scaleb(-decimals)
        out[ccy] = [
            Decimal(golden) if d == GOLDEN_DATE else Decimal(repr(x * scale)).quantize(quant, ROUND_HALF_UP)
            for d, x in zip(days, path, strict=True)
        ]
    return out


def main() -> None:
    FIXTURES.mkdir(parents=True, exist_ok=True)
    days = business_days()
    values = daily_values(days)
    meta = {s[0]: s for s in SERIES}

    with (FIXTURES / "ecb_daily.csv").open("w", newline="", encoding="utf-8") as fh:
        writer = csv.writer(fh, lineterminator="\n")
        writer.writerow(HEADER)
        for ccy, _, decimals, _, name in SERIES:
            for d, v in zip(days, values[ccy], strict=True):
                writer.writerow(_row("D", ccy, "A", d.isoformat(), f"{v:.{decimals}f}", decimals, name))

    # Period aggregates the way the ECB publishes them: averages rounded to 4 decimals, period-end = last rate.
    four = Decimal("0.0001")
    with (FIXTURES / "ecb_periods.csv").open("w", newline="", encoding="utf-8") as fh:
        writer = csv.writer(fh, lineterminator="\n")
        writer.writerow(HEADER)
        for ccy in sorted(values):
            _, _, decimals, _, name = meta[ccy]
            months: dict[str, list[Decimal]] = defaultdict(list)
            years: dict[str, list[Decimal]] = defaultdict(list)
            for d, v in zip(days, values[ccy], strict=True):
                months[f"{d:%Y-%m}"].append(v)
                years[str(d.year)].append(v)
            for period, vals in sorted(months.items()):
                avg = (sum(vals) / len(vals)).quantize(four, ROUND_HALF_UP)
                writer.writerow(_row("M", ccy, "A", period, f"{avg}", 4, name))
                writer.writerow(_row("M", ccy, "E", period, f"{vals[-1]:.{decimals}f}", decimals, name))
            for period, vals in sorted(years.items()):
                if period != "2023":  # the ECB publishes annual figures only for complete years
                    continue
                avg = (sum(vals) / len(vals)).quantize(four, ROUND_HALF_UP)
                writer.writerow(_row("A", ccy, "A", period, f"{avg}", 4, name))
                writer.writerow(_row("A", ccy, "E", period, f"{vals[-1]:.{decimals}f}", decimals, name))

    print(f"ecb_daily.csv: {len(days)} business days x {len(SERIES)} currencies = {len(days) * len(SERIES)} rows")


if __name__ == "__main__":
    main()
