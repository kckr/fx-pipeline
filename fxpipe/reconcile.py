"""Independent validation: compare warehouse aggregates with the aggregates the ECB publishes itself.

The ECB publishes monthly and annual averages (series suffix A) and period-end rates (suffix E) of its
reference rates. For every complete month and year in the warehouse, the warehouse average must match
the ECB average within the ECB's rounding (half a unit in the last published decimal), and the closing
rate must match the period-end rate. This catches errors in loading, calendars and aggregation logic
with numbers the pipeline did not compute.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from . import db, extract
from .config import Config
from .db import Connection
from .errors import ExtractError, FxpipeError, SchemaDriftError
from .load import csv_columns
from .pipeline import new_run_id

log = logging.getLogger(__name__)

REQUIRED_COLUMNS = ("FREQ", "CURRENCY", "CURRENCY_DENOM", "EXR_SUFFIX", "TIME_PERIOD", "OBS_VALUE")


@dataclass(frozen=True)
class Summary:
    period_type: str
    measure: str
    compared: int
    passed: int
    max_abs_diff: float | None


@dataclass
class Outcome:
    reconcile_id: str
    compared: int = 0
    summary: list[Summary] = field(default_factory=list)
    mismatches: list[tuple[Any, ...]] = field(default_factory=list)


def reconcile(cfg: Config, *, from_file: Path | None = None) -> Outcome:
    con = db.connect(cfg.db_path)
    try:
        db.migrate(con, cfg)
        first, last = db.one(
            con,
            "SELECT min(rate_date), max(rate_date) FROM core.fact_fx_rate WHERE source_code = ? AND from_currency = ?",
            [cfg.source_code, cfg.pivot_currency],
        )
        if first is None:
            raise FxpipeError("Nothing to reconcile yet: run a successful load first.")
        outcome = Outcome(new_run_id(db.utcnow(), prefix="reconcile-"))
        if from_file is not None:
            raw = extract.from_file(from_file)
        else:
            fetched = extract.fetch_period_rates(cfg, first.year, last.year, outcome.reconcile_id)
            if fetched is None:
                raise ExtractError(f"The ECB returned no monthly or annual figures for {first.year}-{last.year}.")
            raw = fetched
        _stage(con, raw.path)
        _compare(con, cfg, outcome)
    finally:
        con.close()
    return outcome


def _stage(con: Connection, path: Path) -> None:
    names = csv_columns(con, path)
    missing = [c for c in REQUIRED_COLUMNS if c not in names]
    if missing:
        raise SchemaDriftError(f"{path.name} is missing required columns {missing}")
    con.execute(
        """
        CREATE OR REPLACE TABLE stg.ecb_periods AS
        SELECT trim(FREQ) AS frequency, trim(CURRENCY) AS currency, trim(CURRENCY_DENOM) AS denominator,
               trim(EXR_SUFFIX) AS suffix, trim(OBS_VALUE) AS value_text,
               TRY_CAST(OBS_VALUE AS DECIMAL(18,6)) AS value,
               CASE trim(FREQ)
                   WHEN 'M' THEN TRY_CAST(TIME_PERIOD || '-01' AS DATE)
                   WHEN 'A' THEN TRY_CAST(TIME_PERIOD || '-01-01' AS DATE)
               END AS period_start
        FROM read_csv(?, header = true, all_varchar = true)
        """,
        [str(path)],
    )


_COMPARE_SQL = """
WITH ecb AS (
    SELECT CASE frequency WHEN 'M' THEN 'month' ELSE 'year' END AS period_type,
           period_start, currency,
           CASE suffix WHEN 'A' THEN 'average' ELSE 'period_end' END AS measure,
           value, value_text
    FROM stg.ecb_periods
    WHERE denominator = ? AND frequency IN ('M', 'A') AND suffix IN ('A', 'E')
      AND value IS NOT NULL AND period_start IS NOT NULL AND list_contains(?::VARCHAR[], currency)
),
spans AS (
    SELECT 'month' AS period_type, month_start AS period_start,
           min(date) FILTER (WHERE is_target_business_day) AS first_day,
           max(date) FILTER (WHERE is_target_business_day) AS last_day
    FROM core.dim_date GROUP BY month_start
    UNION ALL
    SELECT 'year', make_date(CAST(year AS INTEGER), 1, 1),
           min(date) FILTER (WHERE is_target_business_day), max(date) FILTER (WHERE is_target_business_day)
    FROM core.dim_date GROUP BY year
),
bounds AS (
    SELECT min(rate_date) AS lo, max(rate_date) AS hi
    FROM core.fact_fx_rate WHERE source_code = ? AND from_currency = ?
),
warehouse AS (
    SELECT 'month' AS period_type, month_start AS period_start, to_currency AS currency,
           avg_rate, closing_rate, is_complete
    FROM mart.fx_rate_monthly WHERE from_currency = ?
    UNION ALL
    SELECT 'year', make_date(CAST(year AS INTEGER), 1, 1), to_currency, avg_rate, closing_rate, is_complete
    FROM mart.fx_rate_yearly WHERE from_currency = ?
)
SELECT e.period_type, e.period_start, e.currency, e.measure, e.value, e.value_text,
       CASE WHEN w.is_complete THEN CASE e.measure WHEN 'average' THEN w.avg_rate ELSE w.closing_rate END END,
       0.5 * pow(10, -length(split_part(e.value_text, '.', 2))) + 1e-12
FROM ecb e
JOIN spans s ON s.period_type = e.period_type AND s.period_start = e.period_start
CROSS JOIN bounds b
LEFT JOIN warehouse w
       ON w.period_type = e.period_type AND w.period_start = e.period_start AND w.currency = e.currency
WHERE s.first_day >= b.lo AND s.last_day <= b.hi
ORDER BY e.period_type, e.period_start, e.currency, e.measure
"""


def _compare(con: Connection, cfg: Config, outcome: Outcome) -> None:
    pivot, series = cfg.pivot_currency, list(cfg.series_codes)
    compared = db.rows(con, _COMPARE_SQL, [pivot, series, cfg.source_code, pivot, pivot, pivot])
    checked_at = db.utcnow()
    records = []
    for period_type, period_start, currency, measure, value, text, warehouse, tolerance in compared:
        diff = None if warehouse is None else abs(float(warehouse) - float(value))
        passed = diff is not None and diff <= tolerance
        records.append(
            (
                outcome.reconcile_id,
                period_type,
                period_start,
                currency,
                measure,
                value,
                text,
                warehouse,
                diff,
                tolerance,
                passed,
                checked_at,
            )
        )
        if not passed:
            outcome.mismatches.append((period_type, period_start, currency, measure, text, warehouse, diff, tolerance))
    if records:
        con.executemany("INSERT INTO ops.reconciliation VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)", records)
    outcome.compared = len(records)
    groups: dict[tuple[str, str], list[tuple[Any, ...]]] = {}
    for rec in records:
        groups.setdefault((rec[1], rec[4]), []).append(rec)
    for (period_type, measure), recs in sorted(groups.items()):
        diffs = [r[8] for r in recs if r[8] is not None]
        outcome.summary.append(
            Summary(period_type, measure, len(recs), sum(1 for r in recs if r[10]), max(diffs) if diffs else None)
        )
    if not records:
        log.warning("No complete month or year in the warehouse to compare with the ECB.")
