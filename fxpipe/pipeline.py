"""Load orchestration: extract -> stage -> quality gate -> restatement policy -> load, audited per run.

One idempotent entry point with meaningful exit codes, so cron, Airflow, Azure Data Factory or a Fabric
pipeline can run it unchanged.
"""

from __future__ import annotations

import logging
import uuid
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from pathlib import Path

from . import db, extract, load, quality
from .config import Config
from .db import Connection
from .errors import DataQualityError, DataRejected, ExtractError, FxpipeError, RestatementBlocked
from .logs import RUN_ID

log = logging.getLogger(__name__)

"""LoadResult: in-memory run state"""
@dataclass
class LoadResult:
    run_id: str
    mode: str
    window_start: date | None
    window_end: date | None
    status: str = "RUNNING"
    message: str | None = None
    request_url: str | None = None
    raw_file: str | None = None
    raw_sha256: str | None = None
    raw_bytes: int | None = None
    rows_staged: int = 0
    rows_inserted: int = 0
    rows_restated: int = 0
    rows_unchanged: int = 0
    changed_from: date | None = None
    checks: list[quality.CheckResult] = field(default_factory=list)

    @property
    def dq_errors(self) -> int:
        return sum(1 for c in self.checks if not c.passed and c.severity == quality.ERROR)

    @property
    def dq_warnings(self) -> int:
        return sum(1 for c in self.checks if not c.passed and c.severity == quality.WARN)


def new_run_id(started: datetime, prefix: str = "") -> str:
    return f"{prefix}{started:%Y%m%dT%H%M%SZ}-{uuid.uuid4().hex[:6]}"


def resolve_window(
    con: Connection, cfg: Config, start: date | None, end: date | None, today: date
) -> tuple[str, date, date]:
    """Explicit --start > incremental (last loaded date minus the lookback) > backfill from default_start."""
    end = end or today
    if start is not None:
        mode = "window"
    else:
        last = db.scalar(con, "SELECT max(rate_date) FROM core.fact_fx_rate WHERE source_code = ?", [cfg.source_code])
        if last is None:
            mode, start = "backfill", cfg.default_start
        else:
            # Re-reading a few recent days is cheap and idempotent, and catches late or changed values.
            mode, start = "incremental", last - timedelta(days=cfg.lookback_days)
    if start > end:
        raise FxpipeError(f"Start date {start} is after end date {end}")
    return mode, start, end


def run_load(
    cfg: Config,
    *,
    start: date | None = None,
    end: date | None = None,
    from_file: Path | None = None,
    strict: bool = False,
    accept_restatements: bool = False,
    today: date | None = None,
) -> LoadResult:
    today = today or db.utcnow().date()
    started = db.utcnow()
    run_id = new_run_id(started)
    token = RUN_ID.set(run_id)
    con = db.connect(cfg.db_path)
    try:
        db.migrate(con, cfg)
        if from_file is not None:
            mode, w_start, w_end = "file", start, end
        else:
            mode, w_start, w_end = resolve_window(con, cfg, start, end, today) # if not file then resolves window
        result = LoadResult(run_id, mode, w_start, w_end)
        con.execute(
            "INSERT INTO ops.load_run (run_id, source_code, mode, status, started_at, window_start, window_end)"
            " VALUES (?, ?, ?, 'RUNNING', ?, ?, ?)",
            [run_id, cfg.source_code, mode, started, w_start, w_end],
        )
        log.info("Run %s started: mode=%s window=%s..%s", run_id, mode, w_start, w_end)
        try:
            _execute(con, cfg, result, from_file, strict, accept_restatements, today)
            result.status = "SUCCEEDED"
        except DataRejected as exc:
            result.status, result.message = "BLOCKED", str(exc)
            raise
        except BaseException as exc:
            result.status, result.message = "FAILED", f"{type(exc).__name__}: {exc}"[:1000]
            raise
        finally:
            _finish(con, result, started)
            log.info("Run %s finished: %s", run_id, result.status)
    finally:
        con.close()
        RUN_ID.reset(token)
    return result


def _execute(
    con: Connection,
    cfg: Config,
    r: LoadResult,
    from_file: Path | None,
    strict: bool,
    accept_restatements: bool,
    today: date,
) -> None:
    raw: extract.RawFile | None
    if from_file is not None:
        raw = extract.from_file(from_file)
    else:
        if r.window_start is None or r.window_end is None:
            raise FxpipeError("No request window was resolved")
        raw = extract.fetch_daily(cfg, r.window_start, r.window_end, r.run_id)
    if raw is None:
        if r.mode == "incremental":
            log.info("No new observations; nothing to load.")
            return
        raise ExtractError(f"The ECB returned no observations for {r.window_start}..{r.window_end}.")
    r.request_url, r.raw_file, r.raw_sha256, r.raw_bytes = raw.source, str(raw.path), raw.sha256, raw.n_bytes

    staged = load.stage_daily(con, raw.path)
    r.rows_staged = staged.rows
    if staged.rows == 0 and r.mode == "incremental":
        log.info("The response holds no observations; nothing to load.")
        return

    window = (r.window_start, r.window_end) if r.window_start and r.window_end else None
    checks = quality.staging_checks(cfg, today, window)

    # Structural checks run before the calendar is extended, so a bad date (say 9999-12-31) is refused
    # before it can make core.dim_date grow by thousands of years.
    _gate(con, r, [c for c in checks if not c.needs_calendar], strict)
    if staged.first_date is None or staged.last_date is None:  # cannot happen once the checks above passed
        raise FxpipeError("The staged data has no valid dates")
    db.ensure_calendar(
        con,
        min(staged.first_date.year, cfg.default_start.year),
        max(staged.last_date.year, today.year) + 1,  # the next business day after the last rate must exist
    )
    _gate(con, r, [c for c in checks if c.needs_calendar], strict)

    comparison = load.compare_with_warehouse(con, cfg.source_code)
    r.rows_restated = len(comparison.restatements)
    if comparison.restatements and not accept_restatements:
        load.record_restatements(con, r.run_id, comparison.restatements, "BLOCKED", db.utcnow())
        first = comparison.restatements[0]
        raise RestatementBlocked(
            f"The source changed {len(comparison.restatements)} rate(s) that were already loaded, for example "
            f"{first.from_currency}->{first.to_currency} on {first.rate_date}: {first.previous_rate} -> "
            f"{first.new_rate}. Nothing was written; see ops.rate_restatement. Rerun with "
            "--accept-restatements to apply them, or load into a new database (--db)."
        )
    load.apply(con, cfg.source_code, r.run_id, comparison)
    r.rows_inserted, r.rows_unchanged, r.changed_from = comparison.new, comparison.unchanged, comparison.changed_from
    log.info("Loaded: %s new, %s restated, %s unchanged", r.rows_inserted, r.rows_restated, r.rows_unchanged)


def _gate(con: Connection, r: LoadResult, checks: list[quality.Check], strict: bool) -> None:
    results = quality.run(con, checks)
    quality.record(con, r.run_id, "staging", results, db.utcnow())
    r.checks.extend(results)
    failed = quality.blocking(results, strict)
    if failed:
        names = ", ".join(f"{c.name} ({c.violations})" for c in failed)
        raise DataQualityError(f"Load refused by data-quality checks: {names}. Nothing was written.")


def _finish(con: Connection, r: LoadResult, started: datetime) -> None:
    finished = db.utcnow()
    con.execute(
        """
        UPDATE ops.load_run
        SET status = ?, finished_at = ?, duration_ms = ?, request_url = ?, raw_file = ?, raw_sha256 = ?,
            raw_bytes = ?, rows_staged = ?, rows_inserted = ?, rows_restated = ?, rows_unchanged = ?,
            changed_from_date = ?, dq_errors = ?, dq_warnings = ?, message = ?
        WHERE run_id = ?
        """,
        [
            r.status,
            finished,
            int((finished - started).total_seconds() * 1000),
            r.request_url,
            r.raw_file,
            r.raw_sha256,
            r.raw_bytes,
            r.rows_staged,
            r.rows_inserted if r.status == "SUCCEEDED" else 0,
            r.rows_restated,
            r.rows_unchanged,
            r.changed_from if r.status == "SUCCEEDED" else None,
            r.dq_errors,
            r.dq_warnings,
            r.message,
            r.run_id,
        ],
    )
