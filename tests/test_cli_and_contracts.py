"""Command line exit codes and output, example queries, and the documentation contract."""

import builtins
import json
from pathlib import Path
from typing import Any

import duckdb
import pytest

from fxpipe import __version__, cli
from fxpipe.config import ROOT, Config
from fxpipe.dictionary import DICTIONARY_PATH, build_dictionary, missing_descriptions
from tests.conftest import DAILY, ROWS, rows, scalar, variant

QUERIES = sorted((ROOT / "sql" / "queries").glob("*.sql"))


def main(cfg: Config, *args: str) -> int:
    return cli.main(["--db", str(cfg.db_path), *args])


def test_run_prints_a_summary(cfg: Config, capsys: Any) -> None:
    assert main(cfg, "run", "--from-file", str(DAILY)) == 0
    out = capsys.readouterr().out
    assert "SUCCEEDED" in out and f"new {ROWS:,}" in out and "business_days_complete" in out


def test_blocked_load_exits_with_2(loaded: Config, tmp_path: Path) -> None:
    line = "EXR.D.NOK.EUR.SP00.A,D,NOK,EUR,SP00,A,2023-12-29,11.2405"
    revised = variant(tmp_path, "rev.csv", lambda t: t.replace(line, line.replace("11.2405", "11.3")))
    assert main(loaded, "run", "--from-file", str(revised)) == 2
    assert main(loaded, "run", "--from-file", str(revised), "--accept-restatements") == 0


def test_check_exit_codes(loaded: Config, capsys: Any) -> None:
    assert main(loaded, "check") == 0  # only the freshness warning: the fixture ends in 2024
    assert "data_is_fresh" in capsys.readouterr().out
    assert main(loaded, "check", "--strict") == 2
    assert scalar(loaded, "SELECT count(DISTINCT run_id) FROM ops.dq_result WHERE stage = 'warehouse'") == 2


def test_query_by_number_and_unknown_query(loaded: Config, capsys: Any) -> None:
    assert main(loaded, "query", "1") == 0
    assert "NOK/SEK" in capsys.readouterr().out
    assert main(loaded, "query", "99") == 1


def test_sql_runs_read_only(loaded: Config, capsys: Any) -> None:
    assert main(loaded, "sql", "SELECT count(*) AS n FROM core.fact_fx_rate") == 0
    assert f"| {ROWS} |" in capsys.readouterr().out
    assert main(loaded, "sql", "DELETE FROM core.fact_fx_rate") == 1
    assert scalar(loaded, "SELECT count(*) FROM core.fact_fx_rate") == ROWS
    assert "read-only" in capsys.readouterr().err
    assert main(loaded, "sql", "SELECT no_such_column FROM core.dim_currency") == 1
    err = capsys.readouterr().err
    assert "SQL error" in err and "Traceback" not in err


def test_sql_shell(loaded: Config, capsys: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    answers = iter(["SELECT 41 + 1", "AS answer;", "SELECT * FROM no_such_table;", ".quit"])
    monkeypatch.setattr(builtins, "input", lambda prompt="": next(answers))
    assert main(loaded, "sql") == 0
    out = capsys.readouterr().out
    assert "answer" in out and "42" in out and "Error:" in out


def test_report_and_missing_database(loaded: Config, tmp_path: Path) -> None:
    assert main(loaded, "report", "--out", str(tmp_path / "r.html")) == 0
    assert cli.main(["--db", str(tmp_path / "none.duckdb"), "report"]) == 1


def test_json_logs_carry_the_run_id(cfg: Config, capsys: Any) -> None:
    assert cli.main(["--log-format", "json", "--db", str(cfg.db_path), "run", "--from-file", str(DAILY)]) == 0
    records = [json.loads(line) for line in capsys.readouterr().err.splitlines() if line.startswith("{")]
    run_id = rows(cfg, "SELECT run_id FROM ops.load_run")[0][0]
    assert any(r["run_id"] == run_id and "Loaded" in r["message"] for r in records)


def test_version(capsys: Any) -> None:
    with pytest.raises(SystemExit) as exc:
        cli.main(["--version"])
    assert exc.value.code == 0 and __version__ in capsys.readouterr().out


def test_bad_config_exits_with_1(tmp_path: Path) -> None:
    assert cli.main(["--config", str(tmp_path / "missing.toml"), "check"]) == 1


def test_there_are_seven_example_queries() -> None:
    assert [q.name[:2] for q in QUERIES] == ["01", "02", "03", "04", "05", "06", "07"]


@pytest.mark.parametrize("path", QUERIES, ids=lambda p: p.stem)
def test_example_query_returns_rows(loaded: Config, path: Path) -> None:
    assert rows(loaded, path.read_text(encoding="utf-8"))


def test_transactions_on_weekends_and_holidays_are_not_dropped(loaded: Config) -> None:
    result = rows(loaded, (ROOT / "sql" / "queries" / "05_convert_transactions.sql").read_text(encoding="utf-8"))
    assert [r[0] for r in result] == [1, 2, 3, 4, 5, 6, 7]


def test_every_column_is_documented() -> None:
    assert missing_descriptions(Config.load()) == []


def test_data_dictionary_is_current() -> None:
    assert DICTIONARY_PATH.read_text(encoding="utf-8") == build_dictionary(Config.load()), (
        "Run `python -m fxpipe docs` and commit docs/DATA_DICTIONARY.md"
    )


def test_docs_check_command() -> None:
    assert cli.main(["docs", "--check"]) == 0


def test_example_queries_are_valid_without_data(tmp_path: Path) -> None:
    """The queries bind against an empty, migrated database (names and types are right)."""
    from fxpipe import db

    cfg = Config.load(db_path=tmp_path / "empty.duckdb")
    con = db.connect(cfg.db_path)
    db.migrate(con, cfg)
    try:
        for path in QUERIES:
            con.execute(path.read_text(encoding="utf-8")).fetchall()
    except duckdb.Error as exc:  # pragma: no cover - shows which query broke
        pytest.fail(f"{path.name}: {exc}")
    finally:
        con.close()
