"""Shared fixtures. Every test runs offline: HTTP is faked and data comes from tests/fixtures."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import replace
from datetime import date
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from urllib.parse import urlencode

import duckdb
import pytest

from fxpipe import extract
from fxpipe.config import Config
from fxpipe.pipeline import run_load

FIXTURES = Path(__file__).resolve().parent / "fixtures"
DAILY = FIXTURES / "ecb_daily.csv"
PERIODS = FIXTURES / "ecb_periods.csv"
TODAY = date(2024, 5, 2)  # the fixture ends on Tue 30 April 2024; 1 May is a TARGET holiday
ROWS = 2034  # 339 TARGET business days x 6 currencies
# Real ECB reference rates for 29 December 2023 (units per 1 EUR), from the ECB's published table.
GOLDEN = {
    "CZK": Decimal("24.724"),
    "DKK": Decimal("7.4529"),
    "NOK": Decimal("11.2405"),
    "PLN": Decimal("4.3395"),
    "RON": Decimal("4.9756"),
    "SEK": Decimal("11.0960"),
}


@pytest.fixture
def cfg(tmp_path: Path) -> Config:
    return replace(Config.load(db_path=tmp_path / "fx.duckdb"), raw_dir=tmp_path / "raw")


@pytest.fixture
def loaded(cfg: Config) -> Config:
    run_load(cfg, from_file=DAILY, today=TODAY)
    return cfg


def rows(cfg: Config, sql: str, params: list[Any] | None = None) -> list[tuple[Any, ...]]:
    con = duckdb.connect(str(cfg.db_path), read_only=True)
    try:
        return con.execute(sql, params or []).fetchall()
    finally:
        con.close()


def scalar(cfg: Config, sql: str, params: list[Any] | None = None) -> Any:
    return rows(cfg, sql, params)[0][0]


def execute(cfg: Config, sql: str, params: list[Any] | None = None) -> None:
    con = duckdb.connect(str(cfg.db_path))
    try:
        con.execute(sql, params or [])
    finally:
        con.close()


def variant(tmp_path: Path, name: str, transform: Callable[[str], str], source: Path = DAILY) -> Path:
    """A modified copy of a fixture file."""
    text = source.read_text(encoding="utf-8")
    changed = transform(text)
    assert changed != text, "the transform did not change the fixture"
    out = tmp_path / name
    out.write_text(changed, encoding="utf-8", newline="\n")
    return out


def drop_lines(*fragments: str) -> Callable[[str], str]:
    def transform(text: str) -> str:
        kept = [line for line in text.splitlines() if not any(f in line for f in fragments)]
        return "\n".join(kept) + "\n"

    return transform


def daily_until(last_day: str) -> Callable[[str], str]:
    """Keep the header and observations up to and including last_day (ISO date)."""

    def transform(text: str) -> str:
        lines = text.splitlines()
        kept = [lines[0]] + [ln for ln in lines[1:] if ln.split(",")[6] <= last_day]
        return "\n".join(kept) + "\n"

    return transform


class FakeSession:
    def __init__(self, handler: Callable[[str, dict[str, str]], tuple[int, bytes]], calls: list[Any]) -> None:
        self.handler, self.calls = handler, calls

    def __enter__(self) -> FakeSession:
        return self

    def __exit__(self, *exc: object) -> None:
        return None

    def get(self, url: str, params: dict[str, str] | None = None, timeout: Any = None) -> SimpleNamespace:
        params = dict(params or {})
        self.calls.append((url, params))
        status, body = self.handler(url, params)
        return SimpleNamespace(
            status_code=status, content=body, text=body.decode("utf-8", "replace"), url=f"{url}?{urlencode(params)}"
        )


@pytest.fixture
def fake_ecb(
    monkeypatch: pytest.MonkeyPatch,
) -> Callable[[Callable[[str, dict[str, str]], tuple[int, bytes]]], list[Any]]:
    """Replace the HTTP session. Returns the list of (url, params) calls made."""

    def install(handler: Callable[[str, dict[str, str]], tuple[int, bytes]]) -> list[Any]:
        calls: list[Any] = []
        monkeypatch.setattr(extract, "_session", lambda cfg: FakeSession(handler, calls))
        return calls

    return install


def serve_daily(url: str, params: dict[str, str]) -> tuple[int, bytes]:
    """Serve the slice of the daily fixture the request asks for, like the ECB API would."""
    lines = DAILY.read_text(encoding="utf-8").splitlines()
    start, end = params["startPeriod"], params["endPeriod"]
    body = [ln for ln in lines[1:] if start <= ln.split(",")[6] <= end]
    if not body:
        return 404, b"No results found."
    return 200, ("\n".join([lines[0], *body]) + "\n").encode("utf-8")
