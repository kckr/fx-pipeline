"""Loading: counts, idempotency, incremental windows, the quality gate, restatements and the schema guard."""

import hashlib
import struct
import subprocess
import sys
from datetime import date
from pathlib import Path
from typing import Any

import duckdb
import pytest

from fxpipe import db
from fxpipe.config import Config
from fxpipe.errors import (
    DatabaseError,
    DatabaseLockedError,
    DataQualityError,
    ExtractError,
    RestatementBlocked,
    SchemaDriftError,
)
from fxpipe.pipeline import run_load
from tests.conftest import DAILY, ROWS, TODAY, drop_lines, execute, rows, scalar, serve_daily, variant


def last_run(cfg: Config) -> tuple[Any, ...]:
    return rows(
        cfg, "SELECT status, rows_inserted, rows_restated, message FROM ops.load_run ORDER BY run_seq DESC LIMIT 1"
    )[0]


def test_first_load(cfg: Config) -> None:
    r = run_load(cfg, from_file=DAILY, today=TODAY)
    assert (r.status, r.rows_staged, r.rows_inserted, r.rows_restated, r.rows_unchanged) == (
        "SUCCEEDED",
        ROWS,
        ROWS,
        0,
        0,
    )
    assert r.changed_from == date(2023, 1, 2) and r.dq_errors == 0 and r.dq_warnings == 0
    assert scalar(cfg, "SELECT count(*) FROM core.fact_fx_rate") == ROWS
    status, sha, inserted = rows(cfg, "SELECT status, raw_sha256, rows_inserted FROM ops.load_run")[0]
    assert (status, sha, inserted) == ("SUCCEEDED", hashlib.sha256(DAILY.read_bytes()).hexdigest(), ROWS)


def test_rerun_changes_nothing(loaded: Config) -> None:
    first_run = scalar(loaded, "SELECT run_id FROM ops.load_run")
    r = run_load(loaded, from_file=DAILY, today=TODAY)
    assert (r.rows_inserted, r.rows_restated, r.rows_unchanged, r.changed_from) == (0, 0, ROWS, None)
    # unchanged rows keep the lineage of the run that wrote them
    assert rows(loaded, "SELECT DISTINCT run_id FROM core.fact_fx_rate") == [(first_run,)]


def test_backfill_then_incremental(cfg: Config, fake_ecb: Any) -> None:
    calls = fake_ecb(serve_daily)
    first = run_load(cfg, end=date(2024, 4, 30), today=TODAY)
    assert first.mode == "backfill" and calls[0][1]["startPeriod"] == "2015-01-01"
    assert first.rows_inserted == ROWS and len(list(cfg.raw_dir.glob("*.csv"))) == 1
    second = run_load(cfg, today=TODAY)
    assert second.mode == "incremental"
    assert calls[1][1]["startPeriod"] == "2024-04-20"  # last loaded date minus the 10-day lookback
    assert calls[1][1]["endPeriod"] == TODAY.isoformat()
    # 22 to 30 April holds 7 business days x 6 currencies, all already loaded
    assert (second.rows_inserted, second.rows_restated, second.rows_unchanged) == (0, 0, 42)


def test_incremental_with_no_new_data_is_a_clean_no_op(loaded: Config, fake_ecb: Any) -> None:
    fake_ecb(lambda url, params: (404, b"No results found."))
    r = run_load(loaded, today=TODAY)
    assert (r.status, r.rows_staged, r.rows_inserted) == ("SUCCEEDED", 0, 0)


def test_incremental_with_header_only_response_is_a_no_op(loaded: Config, fake_ecb: Any) -> None:
    header = DAILY.read_text(encoding="utf-8").splitlines()[0] + "\n"
    fake_ecb(lambda url, params: (200, header.encode()))
    assert run_load(loaded, today=TODAY).status == "SUCCEEDED"


def test_backfill_without_data_fails(cfg: Config, fake_ecb: Any) -> None:
    fake_ecb(lambda url, params: (404, b""))
    with pytest.raises(ExtractError, match="no observations"):
        run_load(cfg, today=TODAY)
    assert last_run(cfg)[0] == "FAILED"


def test_start_after_end_is_refused(cfg: Config) -> None:
    with pytest.raises(Exception, match="after end date"):
        run_load(cfg, start=date(2024, 5, 1), end=date(2024, 4, 1), today=TODAY)


NOK_LINE = "EXR.D.NOK.EUR.SP00.A,D,NOK,EUR,SP00,A,2023-12-29,11.2405"


@pytest.mark.parametrize(
    "name, old, new, check",
    [
        ("negative", NOK_LINE, NOK_LINE.replace("11.2405", "-11.2405"), "rate_is_positive_number"),
        ("text", NOK_LINE, NOK_LINE.replace("11.2405", "n/a"), "rate_is_positive_number"),
        ("precision", NOK_LINE, NOK_LINE.replace("11.2405", "11.24051234"), "rate_precision_kept"),
        ("currency", NOK_LINE, NOK_LINE.replace("NOK", "USD"), "currency_in_scope"),
        ("pivot", NOK_LINE, NOK_LINE.replace(",NOK,EUR,", ",NOK,USD,"), "quoted_against_pivot"),
        ("frequency", NOK_LINE, NOK_LINE.replace("SP00.A,D,", "SP00.A,M,"), "frequency_is_daily"),
        ("date", NOK_LINE, NOK_LINE.replace("2023-12-29", "2023-13-45"), "date_is_valid"),
    ],
)
def test_bad_values_block_the_load(cfg: Config, tmp_path: Path, name: str, old: str, new: str, check: str) -> None:
    path = variant(tmp_path, f"{name}.csv", lambda t: t.replace(old, new))
    with pytest.raises(DataQualityError, match=check):
        run_load(cfg, from_file=path, today=TODAY)
    assert scalar(cfg, "SELECT count(*) FROM core.fact_fx_rate") == 0  # all or nothing
    assert last_run(cfg)[0] == "BLOCKED"
    assert scalar(cfg, "SELECT count(*) FROM ops.dq_result WHERE check_name = ? AND NOT passed", [check]) == 1


def test_duplicates_and_missing_currencies_block_the_load(cfg: Config, tmp_path: Path) -> None:
    line = next(ln for ln in DAILY.read_text(encoding="utf-8").splitlines() if ln.startswith(NOK_LINE))
    duplicate = variant(tmp_path, "dup.csv", lambda t: t + line + "\n")
    with pytest.raises(DataQualityError, match="observation_is_unique"):
        run_load(cfg, from_file=duplicate, today=TODAY)
    no_dkk = variant(tmp_path, "nodkk.csv", drop_lines(",DKK,EUR,"))
    with pytest.raises(DataQualityError, match="every_currency_present"):
        run_load(cfg, from_file=no_dkk, today=TODAY)


def test_far_future_date_is_refused_before_the_calendar_grows(cfg: Config, tmp_path: Path) -> None:
    path = variant(tmp_path, "future.csv", lambda t: t.replace(NOK_LINE, NOK_LINE.replace("2023-12-29", "9999-12-31")))
    with pytest.raises(DataQualityError, match="date_is_plausible"):
        run_load(cfg, from_file=path, today=TODAY)
    assert scalar(cfg, "SELECT count(*) FROM core.dim_date") == 0


def test_schema_drift_fails_with_a_clear_message(cfg: Config, tmp_path: Path) -> None:
    path = variant(tmp_path, "drift.csv", lambda t: t.replace("OBS_VALUE", "VALUE", 1))
    with pytest.raises(SchemaDriftError, match="OBS_VALUE"):
        run_load(cfg, from_file=path, today=TODAY)
    assert last_run(cfg)[0] == "FAILED"


def test_missing_business_day_warns_and_strict_blocks(cfg: Config, tmp_path: Path) -> None:
    gap = variant(tmp_path, "gap.csv", drop_lines(",SEK,EUR,SP00,A,2023-11-15,"))
    r = run_load(cfg, from_file=gap, today=TODAY)
    assert r.status == "SUCCEEDED" and r.rows_inserted == ROWS - 1
    assert [c.name for c in r.checks if not c.passed] == ["business_days_complete"]
    with pytest.raises(DataQualityError, match="business_days_complete"):
        run_load(cfg, from_file=gap, strict=True, today=TODAY)


def test_weekend_rate_is_flagged(cfg: Config, tmp_path: Path) -> None:
    line = next(ln for ln in DAILY.read_text(encoding="utf-8").splitlines() if ln.startswith(NOK_LINE))
    saturday = variant(tmp_path, "sat.csv", lambda t: t + line.replace("2023-12-29", "2023-12-30") + "\n")
    r = run_load(cfg, from_file=saturday, today=TODAY)
    assert [c.name for c in r.checks if not c.passed] == ["published_on_business_days"]


def revised_file(tmp_path: Path) -> Path:
    return variant(tmp_path, "revised.csv", lambda t: t.replace(NOK_LINE, NOK_LINE.replace("11.2405", "11.2500")))


def test_restatement_is_blocked_by_default(loaded: Config, tmp_path: Path) -> None:
    with pytest.raises(RestatementBlocked, match="changed 1 rate"):
        run_load(loaded, from_file=revised_file(tmp_path), today=TODAY)
    assert (
        str(scalar(loaded, "SELECT rate FROM core.fact_fx_rate WHERE rate_date = '2023-12-29' AND to_currency = 'NOK'"))
        == "11.240500"
    )
    action, previous, new = rows(loaded, "SELECT action, previous_rate, new_rate FROM ops.rate_restatement")[0]
    assert (action, str(previous), str(new)) == ("BLOCKED", "11.240500", "11.250000")
    assert last_run(loaded)[:3] == ("BLOCKED", 0, 1)


def test_restatement_is_applied_and_logged_on_approval(loaded: Config, tmp_path: Path) -> None:
    first_run = scalar(loaded, "SELECT run_id FROM ops.load_run")
    r = run_load(loaded, from_file=revised_file(tmp_path), accept_restatements=True, today=TODAY)
    assert (r.rows_inserted, r.rows_restated, r.changed_from) == (0, 1, date(2023, 12, 29))
    rate, run_id = rows(
        loaded, "SELECT rate, run_id FROM core.fact_fx_rate WHERE rate_date = '2023-12-29' AND to_currency = 'NOK'"
    )[0]
    assert (str(rate), run_id) == ("11.250000", r.run_id)
    assert rows(loaded, "SELECT action, previous_run_id FROM ops.rate_restatement") == [("APPLIED", first_run)]


def test_database_from_an_older_version_is_refused(cfg: Config) -> None:
    cfg.db_path.parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(str(cfg.db_path))
    con.execute("CREATE SCHEMA core; CREATE TABLE core.fact_fx_rate (x INTEGER)")
    con.close()
    with pytest.raises(DatabaseError, match="earlier version"):
        run_load(cfg, from_file=DAILY, today=TODAY)


def test_edited_migration_is_detected(loaded: Config) -> None:
    execute(loaded, "UPDATE ops.schema_migration SET checksum = 'edited'")
    with pytest.raises(DatabaseError, match="changed after it was applied"):
        run_load(loaded, from_file=DAILY, today=TODAY)


def test_database_file_opens_in_duckdb_1x(loaded: Config) -> None:
    header = loaded.db_path.read_bytes()[:20]
    assert header[8:12] == b"DUCK"
    assert struct.unpack("<Q", header[12:20])[0] == 64  # DuckDB 1.0 storage format, readable by any DuckDB >= 1.0


def test_locked_database_gives_a_clear_message(loaded: Config) -> None:
    holder = subprocess.Popen(
        [
            sys.executable,
            "-c",
            "import duckdb, sys, time; c = duckdb.connect(sys.argv[1]); print('ready', flush=True); time.sleep(60)",
            str(loaded.db_path),
        ],
        stdout=subprocess.PIPE,
        text=True,
    )
    try:
        assert holder.stdout is not None and holder.stdout.readline().strip() == "ready"
        with pytest.raises(DatabaseLockedError, match="open in another program"):
            db.connect(loaded.db_path)
    finally:
        holder.kill()
        holder.wait()
