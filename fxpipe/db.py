"""Database access: connections, versioned schema migrations, reference data and query helpers."""

from __future__ import annotations

import hashlib
import logging
import re
from collections.abc import Sequence
from datetime import UTC, date, datetime
from pathlib import Path
from string import Template
from typing import Any

import duckdb

from .config import ROOT, Config
from .errors import DatabaseError, DatabaseLockedError
from .target_calendar import target_holidays

log = logging.getLogger(__name__)

SQL_DIR = ROOT / "sql"
_MIGRATION_FILE = re.compile(r"V(\d{3})__([a-z0-9_]+)\.sql")

# New database files use the DuckDB 1.0 storage format, so any DuckDB >= 1.0 tool (CLI, DBeaver driver,
# DuckDB UI) can open them. DuckDB 2.x would otherwise write a format that 1.x tools refuse to read.
STORAGE_COMPATIBILITY = "v1.0.0"
CALENDAR_FIRST_YEAR = 1999
CALENDAR_LAST_YEAR = 2199

Connection = duckdb.DuckDBPyConnection


def utcnow() -> datetime:
    """Current UTC time as a naive datetime (all audit timestamps are stored as UTC)."""
    return datetime.now(UTC).replace(tzinfo=None)


def connect(path: Path, *, read_only: bool = False) -> Connection:
    if read_only and not path.exists():
        raise DatabaseError(f"Database {path} not found. Run `python -m fxpipe run` first.")
    if not read_only:
        path.parent.mkdir(parents=True, exist_ok=True)
    config: dict[str, str | bool | int | float | list[str]] = (
        {} if read_only else {"storage_compatibility_version": STORAGE_COMPATIBILITY}
    )
    try:
        con = duckdb.connect(str(path), read_only=read_only, config=config)
    except duckdb.IOException as exc:
        message = str(exc).lower()
        # Linux/macOS report a failed file lock; Windows reports the file as used by another process.
        if "lock" in message or "another process" in message:
            raise DatabaseLockedError(
                f"{path} is open in another program (for example DBeaver or the DuckDB CLI). "
                "Close it there, or open it read-only (duckdb -readonly ...), and try again."
            ) from exc
        raise DatabaseError(f"Could not open {path}: {exc}") from exc
    con.execute("SET TimeZone = 'UTC'")
    return con


# DuckDB 2.x refuses new work on a connection while a previous result is only partly read, so every
# helper below reads its result completely.
def rows(con: Connection, sql: str, params: Sequence[Any] = ()) -> list[tuple[Any, ...]]:
    return con.execute(sql, list(params)).fetchall()


def one(con: Connection, sql: str, params: Sequence[Any] = ()) -> tuple[Any, ...]:
    result = rows(con, sql, params)
    if len(result) != 1:
        raise DatabaseError(f"Expected one row, got {len(result)}: {sql.strip()[:80]}")
    return result[0]


def scalar(con: Connection, sql: str, params: Sequence[Any] = ()) -> Any:
    return one(con, sql, params)[0]


def migrate(con: Connection, cfg: Config) -> int:
    """Apply pending versioned migrations, then (re)create views and reference data. Returns migrations applied."""
    _refuse_unversioned_database(con)
    con.execute("CREATE SCHEMA IF NOT EXISTS ops")
    con.execute(
        "CREATE TABLE IF NOT EXISTS ops.schema_migration ("
        " version INTEGER PRIMARY KEY, name VARCHAR NOT NULL, checksum VARCHAR NOT NULL,"
        " applied_at TIMESTAMP NOT NULL);"
        "COMMENT ON TABLE ops.schema_migration IS 'Schema migrations applied to this database (sql/migrations).';"
        "COMMENT ON COLUMN ops.schema_migration.version IS 'Migration number, from the V001__ file prefix.';"
        "COMMENT ON COLUMN ops.schema_migration.name IS 'Migration name, from the file name.';"
        "COMMENT ON COLUMN ops.schema_migration.checksum IS "
        "'SHA-256 of the migration file; an edited file is refused.';"
        "COMMENT ON COLUMN ops.schema_migration.applied_at IS 'When the migration was applied, UTC.';"
    )
    applied = dict(rows(con, "SELECT version, checksum FROM ops.schema_migration"))
    count = 0
    for path in sorted((SQL_DIR / "migrations").glob("*.sql")):
        match = _MIGRATION_FILE.fullmatch(path.name)
        if match is None:
            raise DatabaseError(f"Unexpected migration file name: {path.name} (expected V001__name.sql)")
        version, name = int(match.group(1)), match.group(2)
        sql = _read_sql(path)
        checksum = hashlib.sha256(sql.encode("utf-8")).hexdigest()
        if version in applied:
            if applied[version] != checksum:
                raise DatabaseError(
                    f"Migration {path.name} changed after it was applied to this database. "
                    "Add a new migration instead of editing an applied one."
                )
            continue
        con.begin()
        try:
            con.execute(sql)
            con.execute("INSERT INTO ops.schema_migration VALUES (?, ?, ?, ?)", [version, name, checksum, utcnow()])
            con.commit()
        except Exception:
            con.rollback()
            raise
        log.info("Applied migration %s", path.name)
        count += 1
    apply_views(con, cfg)
    seed_reference_data(con, cfg)
    return count


def apply_views(con: Connection, cfg: Config) -> None:
    """Views are repeatable: recreated on every run from sql/views (comments included)."""
    values = {"source_code": cfg.source_code, "pivot": cfg.pivot_currency}
    for path in sorted((SQL_DIR / "views").glob("*.sql")):
        con.execute(Template(_read_sql(path)).substitute(values))


def seed_reference_data(con: Connection, cfg: Config) -> None:
    """Config is the source of truth for currencies and the rate source (type 1: names are kept current)."""
    con.executemany(
        """
        INSERT INTO core.dim_currency (currency_code, numeric_code, currency_name, minor_units)
        VALUES (?, ?, ?, ?)
        ON CONFLICT (currency_code) DO UPDATE SET
            currency_name = excluded.currency_name,
            minor_units   = excluded.minor_units
        WHERE core.dim_currency.currency_name IS DISTINCT FROM excluded.currency_name
           OR core.dim_currency.minor_units IS DISTINCT FROM excluded.minor_units
        """,
        [(c.code, c.numeric, c.name, c.minor_units) for c in cfg.currencies],
    )
    con.execute(
        """
        INSERT INTO core.dim_rate_source
            (source_code, source_name, publisher, pivot_currency, publication, usage_note, documentation_url)
        VALUES (?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT (source_code) DO UPDATE SET
            source_name = excluded.source_name,
            documentation_url = excluded.documentation_url
        WHERE core.dim_rate_source.source_name IS DISTINCT FROM excluded.source_name
           OR core.dim_rate_source.documentation_url IS DISTINCT FROM excluded.documentation_url
        """,
        [
            cfg.source_code,
            cfg.source_name,
            cfg.publisher,
            cfg.pivot_currency,
            "Daily at around 16:00 CET on TARGET business days, as units of currency per 1 EUR.",
            "Published for information purposes only; cross rates are derived via the EUR rates.",
            cfg.docs_url,
        ],
    )


def ensure_calendar(con: Connection, first_year: int, last_year: int) -> None:
    """Add whole calendar years to core.dim_date (existing rows are kept)."""
    if not CALENDAR_FIRST_YEAR <= first_year <= last_year <= CALENDAR_LAST_YEAR:
        raise DatabaseError(f"Refusing calendar span {first_year}..{last_year}")
    holidays: dict[date, str] = {}
    for year in range(first_year, last_year + 1):
        holidays.update(target_holidays(year))
    con.execute(
        """
        INSERT INTO core.dim_date (date, date_key, year, quarter, month, year_month, month_start, iso_week,
                                   iso_day_of_week, day_name, is_weekend, target_holiday,
                                   is_target_business_day)
        SELECT s.d,
               CAST(strftime(s.d, '%Y%m%d') AS INTEGER),
               year(s.d), quarter(s.d), month(s.d),
               strftime(s.d, '%Y-%m'),
               CAST(date_trunc('month', s.d) AS DATE),
               weekofyear(s.d), isodow(s.d), dayname(s.d),
               isodow(s.d) >= 6,
               h.name,
               isodow(s.d) < 6 AND h.name IS NULL
        FROM (SELECT CAST(g AS DATE) AS d FROM generate_series(?::DATE, ?::DATE, INTERVAL 1 DAY) AS t(g)) s
        LEFT JOIN (SELECT unnest(?::DATE[]) AS d, unnest(?::VARCHAR[]) AS name) h ON h.d = s.d
        ON CONFLICT (date) DO NOTHING
        """,
        [date(first_year, 1, 1), date(last_year, 12, 31), list(holidays), list(holidays.values())],
    )


def _refuse_unversioned_database(con: Connection) -> None:
    has_history = scalar(
        con,
        "SELECT count(*) FROM duckdb_tables() WHERE schema_name = 'ops' AND table_name = 'schema_migration'",
    )
    if has_history:
        return
    other = scalar(con, "SELECT count(*) FROM duckdb_tables() WHERE schema_name IN ('stg', 'core', 'mart', 'ops')")
    if other:
        raise DatabaseError(
            "This database was created by an earlier version of fxpipe and has no migration history. "
            "Point --db at a new file, or delete the old one."
        )


def _read_sql(path: Path) -> str:
    # Normalise line endings so checksums match on Windows checkouts too.
    return path.read_text(encoding="utf-8").replace("\r\n", "\n")
