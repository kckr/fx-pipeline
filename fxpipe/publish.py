"""Publish silver and gold tables to Delta Lake: the hand-over to a lakehouse (Fabric, Databricks, Synapse).

Each table commit is atomic. A publish only rewrites the date range that changed since the last publish
(a Delta "replace where" overwrite), so deleted or corrected rows disappear too, unlike an append or a
merge that never deletes. Tables are not partitioned: they are a few MB, and partitions only pay off at
around a gigabyte each. Publishing has its own status table (ops.publish_run), so a failed publish
never turns a good load into a failed one.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import date, timedelta

from deltalake import CommitProperties, DeltaTable, write_deltalake

from . import db
from .config import Config
from .db import Connection
from .errors import PublishError
from .pipeline import new_run_id

log = logging.getLogger(__name__)


@dataclass(frozen=True)
class TableSpec:
    name: str
    path: str
    query: str
    key: str | None = None  # column that bounds an incremental replace
    grain: str | None = None  # "day", "month" or "year"


# Timestamps are published as UTC-aware values: naive timestamps would need the timestampNtz table
# feature, which older Delta readers cannot open.
TABLES = (
    TableSpec(
        "silver.fact_fx_rate",
        "silver/fact_fx_rate",
        "SELECT rate_date, source_code, from_currency, to_currency, rate, obs_status, run_id, "
        "CAST(loaded_at AS TIMESTAMPTZ) AS loaded_at FROM core.fact_fx_rate",
        "rate_date",
        "day",
    ),
    TableSpec("gold.fx_rate_daily", "gold/fx_rate_daily", "SELECT * FROM mart.fx_rate_daily", "calendar_date", "day"),
    TableSpec(
        "gold.fx_rate_monthly", "gold/fx_rate_monthly", "SELECT * FROM mart.fx_rate_monthly", "month_start", "month"
    ),
    TableSpec("gold.fx_rate_yearly", "gold/fx_rate_yearly", "SELECT * FROM mart.fx_rate_yearly", "year", "year"),
    TableSpec("gold.dim_currency", "gold/dim_currency", "SELECT * FROM core.dim_currency"),
    TableSpec("gold.dim_date", "gold/dim_date", "SELECT * FROM core.dim_date"),
)


@dataclass(frozen=True)
class PublishResult:
    table_name: str
    mode: str
    status: str
    predicate: str | None = None
    delta_version: int | None = None
    rows_written: int | None = None
    rows_in_table: int | None = None
    rows_expected: int | None = None
    max_key_date: date | None = None
    message: str | None = None


def publish(cfg: Config, *, full: bool = False) -> list[PublishResult]:
    """Publish every table and return one result per table (status FAILED for a table that failed)."""
    con = db.connect(cfg.db_path)
    publish_id = new_run_id(db.utcnow(), prefix="publish-")
    results: list[PublishResult] = []
    try:
        db.migrate(con, cfg)
        through_seq = db.scalar(con, "SELECT max(run_seq) FROM ops.load_run WHERE status = 'SUCCEEDED'")
        if through_seq is None or not db.scalar(con, "SELECT count(*) FROM core.fact_fx_rate"):
            raise PublishError("Nothing to publish yet: run a successful load first.")
        for spec in TABLES:
            try:
                result = _publish_table(con, cfg, spec, through_seq, full, publish_id)
            except Exception as exc:  # one failing table must not stop the audit record
                log.exception("Publishing %s failed", spec.name)
                result = PublishResult(spec.name, "full" if full else "incremental", "FAILED", message=str(exc)[:1000])
            _record(con, cfg, publish_id, spec, through_seq, result)
            results.append(result)
    finally:
        con.close()
    return results


def _publish_table(
    con: Connection, cfg: Config, spec: TableSpec, through_seq: int, full: bool, publish_id: str
) -> PublishResult:
    path = cfg.lakehouse_dir / spec.path
    exists = DeltaTable.is_deltatable(str(path))
    previous = db.rows(
        con,
        "SELECT through_run_seq, max_key_date FROM ops.publish_run "
        "WHERE table_name = ? AND status IN ('SUCCEEDED', 'SKIPPED') ORDER BY published_at DESC LIMIT 1",
        [spec.name],
    )
    predicate, select = None, spec.query
    if not exists or full or not previous:
        mode = "create" if not exists else "full"
    else:
        last_seq, last_max_date = previous[0]
        changed_from = db.scalar(
            con,
            "SELECT min(changed_from_date) FROM ops.load_run WHERE status = 'SUCCEEDED' AND run_seq > ?",
            [last_seq],
        )
        if changed_from is None:
            return PublishResult(
                spec.name,
                "skip",
                "SKIPPED",
                max_key_date=last_max_date,
                message=f"No load changed data since load run {last_seq}.",
            )
        if spec.key is None:
            mode = "full"
        else:
            mode = "incremental"
            start = changed_from
            if spec.grain == "day" and last_max_date is not None:
                # New days can appear before the first changed date (for example a weekend that is now
                # final), so restart right after the last day already published.
                start = min(start, last_max_date + timedelta(days=1))
            bound = _bound(start, spec.grain)
            predicate = f"{spec.key} >= {bound}"
            select = f"SELECT * FROM ({spec.query}) WHERE {predicate}"  # noqa: S608 - bound is built from a date

    rows_written = db.scalar(con, f"SELECT count(*) FROM ({select})")  # noqa: S608
    cursor = con.cursor()  # a fresh cursor: DuckDB streams the result straight into the Delta writer
    try:
        write_deltalake(
            str(path),
            cursor.sql(select),
            mode="overwrite",
            predicate=predicate,
            schema_mode="overwrite" if mode in ("create", "full") else None,
            commit_properties=CommitProperties(
                custom_metadata={"fxpipe.publish_id": publish_id, "fxpipe.through_run_seq": str(through_seq)}
            ),
        )
    finally:
        cursor.close()

    table = DeltaTable(str(path))
    rows_in_table = table.to_pyarrow_dataset().count_rows()
    rows_expected = db.scalar(con, f"SELECT count(*) FROM ({spec.query})")  # noqa: S608
    max_key_date = None
    if spec.grain in ("day", "month"):
        max_key_date = db.scalar(con, f"SELECT max({spec.key}) FROM ({spec.query})")  # noqa: S608
    status, message = "SUCCEEDED", None
    if rows_in_table != rows_expected:
        status = "FAILED"
        message = f"Delta table has {rows_in_table} rows, the warehouse {rows_expected}."
    log.info(
        "Published %s: %s, version %s, %s rows written, %s rows in table",
        spec.name,
        mode,
        table.version(),
        rows_written,
        rows_in_table,
    )
    return PublishResult(
        spec.name,
        mode,
        status,
        predicate,
        table.version(),
        rows_written,
        rows_in_table,
        rows_expected,
        max_key_date,
        message,
    )


def _bound(start: date, grain: str | None) -> str:
    if grain == "year":
        return str(start.year)
    if grain == "month":
        return f"'{start.replace(day=1).isoformat()}'"
    return f"'{start.isoformat()}'"


def _record(con: Connection, cfg: Config, publish_id: str, spec: TableSpec, through_seq: int, r: PublishResult) -> None:
    con.execute(
        "INSERT INTO ops.publish_run VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        [
            publish_id,
            spec.name,
            str(cfg.lakehouse_dir / spec.path),
            r.mode,
            r.predicate,
            through_seq,
            r.max_key_date,
            r.delta_version,
            r.rows_written,
            r.rows_in_table,
            r.rows_expected,
            r.status,
            r.message,
            db.utcnow(),
        ],
    )
