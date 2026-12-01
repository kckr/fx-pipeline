"""Data-quality checks. Each check returns the number of violations; 0 means it passed.

Severity 'error' blocks the load (nothing is written). 'warn' is recorded and reported, and blocks too
when the run uses --strict. Staging checks gate a load; warehouse checks validate what is stored.
"""

from __future__ import annotations

import logging
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from typing import Any

from .config import Config
from .db import Connection, scalar
from .target_calendar import business_days_between

log = logging.getLogger(__name__)

ERROR, WARN = "error", "warn"


@dataclass(frozen=True)
class Check:
    name: str
    severity: str
    description: str
    query: str | Callable[[Connection], int]
    params: Sequence[Any] = field(default_factory=tuple)
    needs_calendar: bool = False


@dataclass(frozen=True)
class CheckResult:
    name: str
    severity: str
    description: str
    violations: int

    @property
    def passed(self) -> bool:
        return self.violations == 0


def _business_day_gaps(table: str, source_filter: str) -> str:
    """Expected (TARGET business day, currency) pairs between the first and last date with no rate.
    table and source_filter are constants from this module; values are bound as parameters."""
    return f"""
        WITH bounds AS (SELECT min(rate_date) AS lo, max(rate_date) AS hi FROM {table} WHERE {source_filter}),
        expected AS (
            SELECT d.date AS rate_date, c.code AS to_currency
            FROM core.dim_date d
            CROSS JOIN bounds b
            CROSS JOIN (SELECT unnest(?::VARCHAR[]) AS code) c
            WHERE d.is_target_business_day AND d.date BETWEEN b.lo AND b.hi
        )
        SELECT count(*) FROM expected e
        LEFT JOIN (SELECT rate_date, to_currency FROM {table} WHERE {source_filter}) s
               ON s.rate_date = e.rate_date AND s.to_currency = e.to_currency
        WHERE s.rate_date IS NULL
    """  # noqa: S608 - table and filter are constants from this module


def staging_checks(cfg: Config, today: date, window: tuple[date, date] | None) -> list[Check]:
    series = list(cfg.series_codes)
    checks = [
        Check(
            "payload_not_empty",
            ERROR,
            "The source returned at least one observation.",
            "SELECT CASE WHEN count(*) = 0 THEN 1 ELSE 0 END FROM stg.ecb_daily",
        ),
        Check(
            "frequency_is_daily",
            ERROR,
            "Every observation is daily (FREQ = D).",
            "SELECT count(*) FROM stg.ecb_daily WHERE frequency IS DISTINCT FROM 'D'",
        ),
        Check(
            "quoted_against_pivot",
            ERROR,
            f"Every rate is quoted per 1 {cfg.pivot_currency}.",
            "SELECT count(*) FROM stg.ecb_daily WHERE from_currency IS DISTINCT FROM ?",
            [cfg.pivot_currency],
        ),
        Check(
            "currency_in_scope",
            ERROR,
            "Only configured currencies are present.",
            "SELECT count(*) FROM stg.ecb_daily WHERE to_currency IS NULL OR NOT list_contains(?::VARCHAR[], to_currency)",
            [series],
        ),
        Check(
            "every_currency_present",
            ERROR,
            "Every configured currency has data.",
            "SELECT count(*) FROM (SELECT unnest(?::VARCHAR[]) AS code) c "
            "WHERE c.code NOT IN (SELECT to_currency FROM stg.ecb_daily WHERE to_currency IS NOT NULL)",
            [series],
        ),
        Check(
            "date_is_valid",
            ERROR,
            "Every TIME_PERIOD is a valid date.",
            "SELECT count(*) FROM stg.ecb_daily WHERE rate_date IS NULL",
        ),
        Check(
            "date_is_plausible",
            ERROR,
            f"Every date is between {cfg.earliest_valid_date} and tomorrow.",
            "SELECT count(*) FROM stg.ecb_daily WHERE rate_date < ? OR rate_date > ?",
            [cfg.earliest_valid_date, today + timedelta(days=1)],
        ),
        Check(
            "rate_is_positive_number",
            ERROR,
            "Every OBS_VALUE is a number greater than zero.",
            "SELECT count(*) FROM stg.ecb_daily WHERE rate IS NULL OR rate <= 0",
        ),
        Check(
            "rate_precision_kept",
            ERROR,
            "No value has more decimals than the warehouse stores (6).",
            "SELECT count(*) FROM stg.ecb_daily WHERE rate IS NOT NULL "
            "AND TRY_CAST(obs_value_raw AS DOUBLE) <> CAST(rate AS DOUBLE)",
        ),
        Check(
            "observation_is_unique",
            ERROR,
            "At most one observation per currency and date.",
            "SELECT count(*) FROM (SELECT 1 FROM stg.ecb_daily GROUP BY rate_date, to_currency HAVING count(*) > 1)",
        ),
        Check(
            "status_is_normal",
            WARN,
            "Every observation has status A (normal value).",
            "SELECT count(*) FROM stg.ecb_daily WHERE obs_status <> 'A'",
        ),
        Check(
            "daily_move_within_limit",
            WARN,
            f"No currency moves more than {cfg.max_daily_move_pct:g}% between two publication days.",
            "SELECT count(*) FROM (SELECT rate / lag(rate) OVER (PARTITION BY to_currency ORDER BY rate_date) - 1 AS chg "
            "FROM stg.ecb_daily WHERE rate IS NOT NULL) WHERE abs(chg) > ?",
            [cfg.max_daily_move_pct / 100],
        ),
        Check(
            "published_on_business_days",
            WARN,
            "No rate is dated on a weekend or TARGET holiday.",
            "SELECT count(*) FROM stg.ecb_daily s JOIN core.dim_date d ON d.date = s.rate_date "
            "WHERE NOT d.is_target_business_day",
            needs_calendar=True,
        ),
        Check(
            "business_days_complete",
            WARN,
            "Every TARGET business day in the payload has every currency.",
            _business_day_gaps("stg.ecb_daily", "true"),
            [series],
            needs_calendar=True,
        ),
    ]
    if window is not None:
        checks.append(
            Check(
                "within_requested_window",
                WARN,
                "Every observation falls inside the requested window.",
                "SELECT count(*) FROM stg.ecb_daily WHERE rate_date NOT BETWEEN ? AND ?",
                list(window),
            )
        )
    return checks


def warehouse_checks(cfg: Config, today: date) -> list[Check]:
    n = len(cfg.codes)
    series = list(cfg.series_codes)
    published = "source_code = ? AND from_currency = ?"
    src = [cfg.source_code, cfg.pivot_currency]

    def freshness(con: Connection) -> int:
        last = scalar(
            con, "SELECT max(rate_date) FROM core.fact_fx_rate WHERE source_code = ? AND from_currency = ?", src
        )
        if last is None:
            return 0  # reported by warehouse_not_empty
        missed = len(business_days_between(last, today))
        return missed if missed > cfg.max_missed_business_days else 0

    return [
        Check(
            "warehouse_not_empty",
            ERROR,
            "The warehouse holds rates.",
            "SELECT CASE WHEN count(*) = 0 THEN 1 ELSE 0 END FROM core.fact_fx_rate "
            "WHERE source_code = ? AND from_currency = ?",
            src,
        ),
        Check(
            "business_days_complete",
            WARN,
            "Every TARGET business day between the first and last rate has every currency.",
            _business_day_gaps("core.fact_fx_rate", published),
            [*src, series, *src],
        ),
        Check(
            "data_is_fresh",
            WARN,
            f"No more than {cfg.max_missed_business_days} TARGET business day(s) before today lack a rate.",
            freshness,
        ),
        Check(
            "currencies_share_history",
            WARN,
            "Every currency starts on the same date.",
            "SELECT greatest(count(DISTINCT first_date) - 1, 0) FROM (SELECT min(rate_date) AS first_date "
            "FROM core.fact_fx_rate WHERE source_code = ? AND from_currency = ? GROUP BY to_currency)",
            src,
        ),
        Check(
            "daily_view_complete",
            ERROR,
            f"Every day in mart.fx_rate_daily has all {n * n} currency combinations.",
            "SELECT count(*) FROM (SELECT calendar_date FROM mart.fx_rate_daily GROUP BY calendar_date HAVING count(*) <> ?)",
            [n * n],
        ),
        Check(
            "daily_view_reaches_latest_rate",
            ERROR,
            "mart.fx_rate_daily covers the latest published rate.",
            "SELECT CASE WHEN (SELECT max(calendar_date) FROM mart.fx_rate_daily) >= "
            "(SELECT max(rate_date) FROM core.fact_fx_rate WHERE source_code = ? AND from_currency = ?) THEN 0 ELSE 1 END",
            src,
        ),
        Check(
            "lineage_complete",
            ERROR,
            "Every stored rate points to a successful load run in ops.load_run.",
            "SELECT count(*) FROM core.fact_fx_rate f LEFT JOIN ops.load_run r "
            "ON r.run_id = f.run_id AND r.status = 'SUCCEEDED' WHERE r.run_id IS NULL",
        ),
        Check(
            "latest_load_succeeded",
            WARN,
            "The most recent load run succeeded.",
            "SELECT count(*) FROM (SELECT status FROM ops.load_run ORDER BY run_seq DESC LIMIT 1) "
            "WHERE status <> 'SUCCEEDED'",
        ),
    ]


def run(con: Connection, checks: Sequence[Check]) -> list[CheckResult]:
    results = []
    for check in checks:
        if callable(check.query):
            violations = int(check.query(con))
        else:
            violations = int(scalar(con, check.query, check.params) or 0)
        result = CheckResult(check.name, check.severity, check.description, violations)
        results.append(result)
        if not result.passed:
            level = logging.ERROR if check.severity == ERROR else logging.WARNING
            log.log(
                level,
                "Check %s failed (%s): %s violation(s). %s",
                check.name,
                check.severity,
                violations,
                check.description,
            )
    return results


def record(con: Connection, run_id: str, stage: str, results: Sequence[CheckResult], at: datetime) -> None:
    con.executemany(
        "INSERT INTO ops.dq_result VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
        [(run_id, r.name, stage, r.severity, r.violations, r.passed, r.description, at) for r in results],
    )


def blocking(results: Sequence[CheckResult], strict: bool = False) -> list[CheckResult]:
    return [r for r in results if not r.passed and (r.severity == ERROR or strict)]
