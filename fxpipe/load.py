"""Staging and loading: typed staging table, comparison with the warehouse, restatement policy, upsert."""

from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path

from .db import Connection, one, rows, utcnow
from .errors import SchemaDriftError

log = logging.getLogger(__name__)

REQUIRED_COLUMNS = ("CURRENCY", "CURRENCY_DENOM", "TIME_PERIOD", "OBS_VALUE")
CSV_READER = "read_csv(?, header = true, all_varchar = true)"


@dataclass(frozen=True)
class StageSummary:
    rows: int
    first_date: date | None
    last_date: date | None


@dataclass(frozen=True)
class Restatement:
    rate_date: date
    from_currency: str
    to_currency: str
    previous_rate: Decimal
    new_rate: Decimal
    previous_status: str
    new_status: str
    previous_run_id: str


@dataclass(frozen=True)
class Comparison:
    new: int
    unchanged: int
    restatements: tuple[Restatement, ...]
    changed_from: date | None  # earliest date that is new or changed


def csv_columns(con: Connection, path: Path) -> list[str]:
    cursor = con.execute("SELECT * FROM read_csv(?, header = true, all_varchar = true) LIMIT 0", [str(path)])
    names = [d[0] for d in cursor.description]
    cursor.fetchall()
    return names


def stage_daily(con: Connection, path: Path) -> StageSummary:
    """Read the raw CSV into stg.ecb_daily. Everything is read as text and cast with TRY_CAST, so a bad
    value becomes NULL and is reported by the data-quality checks instead of stopping the parser."""
    columns = csv_columns(con, path)
    missing = [c for c in REQUIRED_COLUMNS if c not in columns]
    if missing:
        raise SchemaDriftError(f"{path.name} is missing required columns {missing}; found {columns}")
    # Only these two fixed expressions are spliced into the SQL; the file path is a parameter.
    status = "coalesce(nullif(trim(OBS_STATUS), ''), 'A')" if "OBS_STATUS" in columns else "'A'"
    frequency = "trim(FREQ)" if "FREQ" in columns else "'D'"
    con.execute(
        f"""
        CREATE OR REPLACE TABLE stg.ecb_daily AS
        SELECT trim(CURRENCY_DENOM)                  AS from_currency,
               trim(CURRENCY)                        AS to_currency,
               {frequency}                           AS frequency,
               TIME_PERIOD                           AS time_period_raw,
               TRY_CAST(TIME_PERIOD AS DATE)         AS rate_date,
               OBS_VALUE                             AS obs_value_raw,
               TRY_CAST(OBS_VALUE AS DECIMAL(18,6))  AS rate,
               {status}                              AS obs_status
        FROM {CSV_READER}
        """,  # noqa: S608 - fixed expressions only, see above
        [str(path)],
    )
    count, first, last = one(con, "SELECT count(*), min(rate_date), max(rate_date) FROM stg.ecb_daily")
    log.info("Staged %s observations (%s to %s)", f"{count:,}", first, last)
    return StageSummary(count, first, last)


def compare_with_warehouse(con: Connection, source_code: str) -> Comparison:
    new, unchanged, changed_from = one(
        con,
        """
        SELECT count(*) FILTER (WHERE f.rate_date IS NULL),
               count(*) FILTER (WHERE f.rate = s.rate AND f.obs_status = s.obs_status),
               min(s.rate_date) FILTER (WHERE f.rate_date IS NULL
                                           OR f.rate <> s.rate OR f.obs_status <> s.obs_status)
        FROM stg.ecb_daily s
        LEFT JOIN core.fact_fx_rate f
               ON f.rate_date = s.rate_date AND f.source_code = ?
              AND f.from_currency = s.from_currency AND f.to_currency = s.to_currency
        """,
        [source_code],
    )
    changed = rows(
        con,
        """
        SELECT s.rate_date, s.from_currency, s.to_currency, f.rate, s.rate, f.obs_status, s.obs_status, f.run_id
        FROM stg.ecb_daily s
        JOIN core.fact_fx_rate f
          ON f.rate_date = s.rate_date AND f.source_code = ?
         AND f.from_currency = s.from_currency AND f.to_currency = s.to_currency
        WHERE f.rate <> s.rate OR f.obs_status <> s.obs_status
        ORDER BY s.rate_date, s.to_currency
        """,
        [source_code],
    )
    return Comparison(new, unchanged, tuple(Restatement(*r) for r in changed), changed_from)


def record_restatements(
    con: Connection, run_id: str, restatements: tuple[Restatement, ...], action: str, at: datetime
) -> None:
    if not restatements:
        return
    con.executemany(
        "INSERT INTO ops.rate_restatement VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        [
            (
                run_id,
                r.rate_date,
                r.from_currency,
                r.to_currency,
                r.previous_rate,
                r.new_rate,
                r.previous_status,
                r.new_status,
                r.previous_run_id,
                action,
                at,
            )
            for r in restatements
        ],
    )


def apply(con: Connection, source_code: str, run_id: str, comparison: Comparison) -> None:
    """Insert new rates and apply approved restatements in one transaction (all or nothing).
    Unchanged rows are not touched, so they keep the run_id and loaded_at of the run that wrote them."""
    loaded_at = utcnow()
    con.begin()
    try:
        con.execute(
            """
            INSERT INTO core.fact_fx_rate
                (rate_date, source_code, from_currency, to_currency, rate, obs_status, run_id, loaded_at)
            SELECT rate_date, CAST(? AS VARCHAR), from_currency, to_currency, rate, obs_status,
                   CAST(? AS VARCHAR), CAST(? AS TIMESTAMP)
            FROM stg.ecb_daily
            ON CONFLICT (rate_date, source_code, from_currency, to_currency) DO UPDATE SET
                rate = excluded.rate, obs_status = excluded.obs_status,
                run_id = excluded.run_id, loaded_at = excluded.loaded_at
            WHERE core.fact_fx_rate.rate <> excluded.rate
               OR core.fact_fx_rate.obs_status <> excluded.obs_status
            """,
            [source_code, run_id, loaded_at],
        )
        record_restatements(con, run_id, comparison.restatements, "APPLIED", loaded_at)
        con.commit()
    except Exception:
        con.rollback()
        raise
