"""Reconciliation with the ECB's own aggregates, and the HTML report."""

import json
import re
from datetime import date
from pathlib import Path
from typing import Any

import pytest

from fxpipe import cli, db
from fxpipe.config import Config
from fxpipe.errors import FxpipeError
from fxpipe.pipeline import run_load
from fxpipe.reconcile import reconcile
from fxpipe.report import build_report
from tests.conftest import DAILY, PERIODS, TODAY, drop_lines, rows, serve_daily, variant


def test_warehouse_reconciles_with_the_ecb_aggregates(loaded: Config) -> None:
    outcome = reconcile(loaded, from_file=PERIODS)
    assert outcome.compared == 204 and outcome.mismatches == []
    assert {(s.period_type, s.measure, s.compared) for s in outcome.summary} == {
        ("month", "average", 96),
        ("month", "period_end", 96),
        ("year", "average", 6),
        ("year", "period_end", 6),
    }
    assert rows(loaded, "SELECT count(*), bool_and(passed) FROM ops.reconciliation") == [(204, True)]


def test_a_wrong_average_is_reported(loaded: Config, tmp_path: Path) -> None:
    tampered = variant(tmp_path, "periods.csv", lambda t: t.replace(",2023-12,11.1015,", ",2023-12,11.1099,"), PERIODS)
    outcome = reconcile(loaded, from_file=tampered)
    assert [(m[2], m[3]) for m in outcome.mismatches] == [("NOK", "average")]
    assert cli.main(["--db", str(loaded.db_path), "reconcile", "--from-file", str(tampered)]) == 2


def test_an_incomplete_month_cannot_pass(cfg: Config, tmp_path: Path) -> None:
    run_load(cfg, from_file=variant(tmp_path, "gap.csv", drop_lines(",SEK,EUR,SP00,A,2023-11-15,")), today=TODAY)
    mismatches = reconcile(cfg, from_file=PERIODS).mismatches
    assert {(str(m[1]), m[2]) for m in mismatches} == {("2023-11-01", "SEK"), ("2023-01-01", "SEK")}


def test_reconcile_asks_the_ecb_for_monthly_and_annual_series(loaded: Config, fake_ecb: Any) -> None:
    calls = fake_ecb(lambda url, params: (200, PERIODS.read_bytes()))
    assert reconcile(loaded).mismatches == []
    url, params = calls[0]
    assert url.endswith("/M+A.NOK+SEK+PLN+RON+DKK+CZK.EUR.SP00.A+E") and params["startPeriod"] == "2023"


def test_reconcile_needs_data(cfg: Config) -> None:
    with pytest.raises(FxpipeError, match="Nothing to reconcile"):
        reconcile(cfg, from_file=PERIODS)


def payload(page: str) -> dict[str, Any]:
    match = re.search(r'<script type="application/json" id="fx-data">(.*?)</script>', page, re.S)
    assert match is not None
    data: dict[str, Any] = json.loads(match.group(1))
    return data


def test_report_is_self_contained_and_complete(loaded: Config, tmp_path: Path) -> None:
    reconcile(loaded, from_file=PERIODS)
    page = build_report(loaded, tmp_path / "report.html").read_text(encoding="utf-8")
    for heading in (
        "Rate explorer",
        "Cross rates on the latest publication day",
        "Year-end change against NOK",
        "Pipeline health",
    ):
        assert heading in page
    data = payload(page)
    assert len(data["daily"]) == 42 and len(data["dates"]) == 339
    assert all(len(values) == 339 and None not in values for values in data["daily"].values())
    assert all(len(m["avg"]) == len(data["months"]) == 16 for m in data["monthly"].values())
    assert data["daily"]["EUR/NOK"][data["dates"].index("2023-12-29")] == 11.2405
    assert "204 of 204 ECB monthly and yearly figures reconcile" in page
    assert "Rates loaded from the file ecb_daily.csv." in page  # sample data can never pass for live ECB data
    assert "n/a" not in page.split('id="fx-data"')[0]  # every matrix cell has a rate, no fallbacks
    assert '<script src="http' not in page  # plotly.js is inlined
    assert "range: span, autorange: false" in page  # range buttons count back from the last rate, not padding


def test_report_names_where_the_rates_came_from(cfg: Config, fake_ecb: Any, tmp_path: Path) -> None:
    fake_ecb(serve_daily)
    run_load(cfg, end=date(2024, 3, 28), today=TODAY)  # through the (faked) API
    page = build_report(cfg, tmp_path / "api.html").read_text(encoding="utf-8")
    assert "Rates loaded from the ECB API." in page
    run_load(cfg, from_file=DAILY, today=TODAY)  # April from a file
    page = build_report(cfg, tmp_path / "mixed.html").read_text(encoding="utf-8")
    assert "Rates loaded from the ECB API and the file ecb_daily.csv." in page


def test_report_cdn_mode_is_small(loaded: Config, tmp_path: Path) -> None:
    out = build_report(loaded, tmp_path / "cdn.html", inline_js=False)
    page = out.read_text(encoding="utf-8")
    assert re.search(r'src="https://cdn\.jsdelivr\.net/npm/plotly\.js-dist-min@\d+\.\d+\.\d+/plotly\.min\.js"', page)
    assert out.stat().st_size < 1_000_000


def test_report_refuses_an_empty_warehouse(cfg: Config, tmp_path: Path) -> None:
    con = db.connect(cfg.db_path)
    db.migrate(con, cfg)
    con.close()
    with pytest.raises(FxpipeError, match="warehouse is empty"):
        build_report(cfg, tmp_path / "r.html")
