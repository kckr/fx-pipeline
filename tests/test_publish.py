"""Delta Lake publishing: create, skip, incremental replace, restatements, gaps, and failure isolation."""

from datetime import date
from pathlib import Path
from typing import Any

import pytest
from deltalake import DeltaTable

from fxpipe import cli, publish
from fxpipe.config import Config
from fxpipe.pipeline import run_load
from tests.conftest import DAILY, TODAY, daily_until, drop_lines, rows, scalar, variant

TABLES = [t.name for t in publish.TABLES]
SOURCES = {t.name: t.query for t in publish.TABLES}


def delta(cfg: Config, name: str, version: int | None = None) -> DeltaTable:
    spec = next(t for t in publish.TABLES if t.name == name)
    return DeltaTable(str(cfg.lakehouse_dir / spec.path), version=version)


def delta_rows(cfg: Config, name: str, version: int | None = None) -> int:
    return int(delta(cfg, name, version).to_pyarrow_dataset().count_rows())


def warehouse_rows(cfg: Config, name: str) -> int:
    return int(scalar(cfg, f"SELECT count(*) FROM ({SOURCES[name]})"))


def by_table(results: list[publish.PublishResult]) -> dict[str, publish.PublishResult]:
    return {r.table_name: r for r in results}


def test_first_publish_creates_every_table(loaded: Config) -> None:
    results = by_table(publish.publish(loaded))
    assert list(results) == TABLES
    for name, r in results.items():
        assert (r.mode, r.status, r.delta_version) == ("create", "SUCCEEDED", 0)
        assert r.rows_in_table == r.rows_expected == warehouse_rows(loaded, name) == delta_rows(loaded, name)
    history = list(delta(loaded, "silver.fact_fx_rate").history())
    assert history[0]["fxpipe.publish_id"].startswith("publish-")
    assert rows(loaded, "SELECT DISTINCT status FROM ops.publish_run") == [("SUCCEEDED",)]


def test_publish_skips_when_nothing_changed(loaded: Config) -> None:
    publish.publish(loaded)
    again = publish.publish(loaded)
    assert {r.status for r in again} == {"SKIPPED"}
    assert delta(loaded, "gold.fx_rate_daily").version() == 0


def test_incremental_publish_replaces_only_the_changed_range(cfg: Config, tmp_path: Path) -> None:
    run_load(cfg, from_file=variant(tmp_path, "q1.csv", daily_until("2024-03-28")), today=TODAY)
    publish.publish(cfg)
    run_load(cfg, from_file=DAILY, today=TODAY)  # adds April
    results = by_table(publish.publish(cfg))
    assert results["silver.fact_fx_rate"].predicate == "rate_date >= '2024-03-29'"
    assert results["gold.fx_rate_daily"].predicate == "calendar_date >= '2024-04-02'"  # Easter ran to 1 April
    assert results["gold.fx_rate_monthly"].predicate == "month_start >= '2024-04-01'"
    assert results["gold.fx_rate_yearly"].predicate == "year >= 2024"
    for name, r in results.items():
        assert r.status == "SUCCEEDED" and r.delta_version == 1
        assert delta_rows(cfg, name) == warehouse_rows(cfg, name)
    # time travel: version 0 still shows the state before April was loaded
    v0 = delta(cfg, "gold.fx_rate_daily", version=0).to_pyarrow_dataset().to_table(columns=["calendar_date"])
    assert max(v0.column("calendar_date").to_pylist()) == date(2024, 4, 1)


def test_a_restatement_reaches_the_lakehouse_and_history_keeps_the_old_value(loaded: Config, tmp_path: Path) -> None:
    publish.publish(loaded)
    line = "EXR.D.NOK.EUR.SP00.A,D,NOK,EUR,SP00,A,2023-12-29,11.2405"
    run_load(
        loaded,
        from_file=variant(tmp_path, "rev.csv", lambda t: t.replace(line, line.replace("11.2405", "11.2600"))),
        accept_restatements=True,
        today=TODAY,
    )
    publish.publish(loaded)

    def nok(version: int | None) -> Any:
        table = delta(loaded, "silver.fact_fx_rate", version).to_pyarrow_dataset().to_table()
        matches = [r for r in table.to_pylist() if r["rate_date"] == date(2023, 12, 29) and r["to_currency"] == "NOK"]
        return [str(r["rate"]) for r in matches]

    assert nok(None) == ["11.260000"]
    assert nok(0) == ["11.240500"]


def test_a_day_that_becomes_visible_before_the_change_is_published(cfg: Config, tmp_path: Path) -> None:
    run_load(cfg, from_file=variant(tmp_path, "early.csv", daily_until("2024-01-12")), today=TODAY)  # Friday
    publish.publish(cfg)
    # Monday 15 January is missing at the source; data resumes on the 16th. The daily view now shows the
    # 15th (carried, flagged), which lies before the first changed date and must still be published.
    run_load(cfg, from_file=variant(tmp_path, "gap.csv", drop_lines(",2024-01-15,")), today=TODAY)
    result = by_table(publish.publish(cfg))["gold.fx_rate_daily"]
    assert result.predicate == "calendar_date >= '2024-01-15'"
    assert delta_rows(cfg, "gold.fx_rate_daily") == warehouse_rows(cfg, "gold.fx_rate_daily")


def test_full_publish_rewrites_every_table(loaded: Config) -> None:
    publish.publish(loaded)
    assert {(r.mode, r.delta_version) for r in publish.publish(loaded, full=True)} == {("full", 1)}


def test_a_failed_table_does_not_fail_the_load(loaded: Config, monkeypatch: pytest.MonkeyPatch, capsys: Any) -> None:
    real = publish.write_deltalake

    def flaky(path: str, data: Any, **kwargs: Any) -> None:
        if "fx_rate_monthly" in path:
            raise OSError("disk full")
        real(path, data, **kwargs)

    monkeypatch.setattr(publish, "write_deltalake", flaky)
    results = by_table(publish.publish(loaded))
    assert results["gold.fx_rate_monthly"].status == "FAILED" and "disk full" in (
        results["gold.fx_rate_monthly"].message or ""
    )
    assert all(r.status == "SUCCEEDED" for n, r in results.items() if n != "gold.fx_rate_monthly")
    assert rows(loaded, "SELECT status FROM ops.load_run") == [("SUCCEEDED",)]
    assert cli.main(["--db", str(loaded.db_path), "publish"]) == 1  # the CLI reports the failure with exit 1


def test_nothing_to_publish_on_an_empty_warehouse(cfg: Config) -> None:
    with pytest.raises(Exception, match="Nothing to publish"):
        publish.publish(cfg)
