import hashlib
from datetime import date
from pathlib import Path
from typing import Any

import pytest
import requests

from fxpipe import extract
from fxpipe.config import Config
from fxpipe.errors import ExtractError
from tests.conftest import DAILY


def test_daily_request_is_one_sdmx_call_for_all_currencies(cfg: Config) -> None:
    url, params = extract.daily_request(cfg, date(2015, 1, 1), date(2026, 11, 30))
    assert url == "https://data-api.ecb.europa.eu/service/data/EXR/D.NOK+SEK+PLN+RON+DKK+CZK.EUR.SP00.A"
    assert params == {"startPeriod": "2015-01-01", "endPeriod": "2026-11-30", "format": "csvdata"}


def test_period_request_asks_for_monthly_and_annual_averages_and_period_ends(cfg: Config) -> None:
    url, params = extract.period_request(cfg, 2023, 2024)
    assert url.endswith("/EXR/M+A.NOK+SEK+PLN+RON+DKK+CZK.EUR.SP00.A+E")
    assert params == {"startPeriod": "2023", "endPeriod": "2024", "format": "csvdata"}


def test_download_keeps_an_immutable_raw_file(cfg: Config, fake_ecb: Any) -> None:
    body = DAILY.read_bytes()
    fake_ecb(lambda url, params: (200, body))
    raw = extract.fetch_daily(cfg, date(2023, 1, 1), date(2024, 4, 30), "RUN1")
    assert raw is not None
    assert raw.path.read_bytes() == body
    assert raw.sha256 == hashlib.sha256(body).hexdigest() and raw.n_bytes == len(body)
    assert "RUN1" in raw.path.name and not list(cfg.raw_dir.glob("*.part"))


@pytest.mark.parametrize("status, body", [(404, b"No results found."), (200, b""), (200, b"  \n")])
def test_no_data_returns_none(cfg: Config, fake_ecb: Any, status: int, body: bytes) -> None:
    fake_ecb(lambda url, params: (status, body))
    assert extract.fetch_daily(cfg, date(2030, 1, 1), date(2030, 1, 5), "RUN2") is None


def test_server_error_is_reported(cfg: Config, fake_ecb: Any) -> None:
    fake_ecb(lambda url, params: (503, b"Service Unavailable"))
    with pytest.raises(ExtractError, match="HTTP 503"):
        extract.fetch_daily(cfg, date(2024, 1, 1), date(2024, 1, 5), "RUN3")


def test_network_error_is_reported(cfg: Config, monkeypatch: pytest.MonkeyPatch) -> None:
    class Broken:
        def __enter__(self) -> "Broken":
            return self

        def __exit__(self, *exc: object) -> None:
            return None

        def get(self, *args: object, **kwargs: object) -> None:
            raise requests.ConnectionError("name resolution failed")

    monkeypatch.setattr(extract, "_session", lambda cfg: Broken())
    with pytest.raises(ExtractError, match="Request to the ECB failed"):
        extract.fetch_daily(cfg, date(2024, 1, 1), date(2024, 1, 5), "RUN4")


def test_session_retries_with_backoff(cfg: Config) -> None:
    adapter = extract._session(cfg).get_adapter("https://data-api.ecb.europa.eu")
    retry = adapter.max_retries
    assert retry.total == cfg.http_retries
    assert {429, 500, 502, 503, 504} <= set(retry.status_forcelist)
    assert retry.backoff_factor > 0


def test_local_file_errors(tmp_path: Path) -> None:
    with pytest.raises(ExtractError, match="not found"):
        extract.from_file(tmp_path / "missing.csv")
    empty = tmp_path / "empty.csv"
    empty.write_text("", encoding="utf-8")
    with pytest.raises(ExtractError, match="empty"):
        extract.from_file(empty)
