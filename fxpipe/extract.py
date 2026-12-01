"""Extraction: one SDMX request to the ECB for all series, landed as an immutable raw file.

API: ECB Data Portal, dataflow EXR. Series key FREQ.CURRENCY.CURRENCY_DENOM.EXR_TYPE.EXR_SUFFIX, where
'+' means OR inside a dimension, so D.NOK+SEK.EUR.SP00.A asks for daily NOK and SEK reference rates
per 1 EUR in one call. Documentation: https://data.ecb.europa.eu/help/api/data
"""

from __future__ import annotations

import hashlib
import logging
from dataclasses import dataclass
from datetime import date
from pathlib import Path

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from . import __version__
from .config import Config
from .errors import ExtractError

log = logging.getLogger(__name__)


@dataclass(frozen=True)
class RawFile:
    path: Path
    sha256: str
    n_bytes: int
    source: str  # the request URL, or file:<path> for a local file


def series_key(cfg: Config, frequency: str = "D", suffix: str = "A") -> str:
    return f"{frequency}.{'+'.join(cfg.series_codes)}.{cfg.pivot_currency}.SP00.{suffix}"


def daily_request(cfg: Config, start: date, end: date) -> tuple[str, dict[str, str]]:
    params = {"startPeriod": start.isoformat(), "endPeriod": end.isoformat(), "format": "csvdata"}
    return f"{cfg.api_url}/{series_key(cfg)}", params


def period_request(cfg: Config, first_year: int, last_year: int) -> tuple[str, dict[str, str]]:
    """Monthly and annual averages (A) and period-end rates (E) published by the ECB, for reconciliation."""
    params = {"startPeriod": str(first_year), "endPeriod": str(last_year), "format": "csvdata"}
    return f"{cfg.api_url}/{series_key(cfg, 'M+A', 'A+E')}", params


def fetch_daily(cfg: Config, start: date, end: date, run_id: str) -> RawFile | None:
    url, params = daily_request(cfg, start, end)
    return _download(cfg, url, params, f"ecb_exr_daily_{start:%Y%m%d}_{end:%Y%m%d}_{run_id}.csv")


def fetch_period_rates(cfg: Config, first_year: int, last_year: int, run_id: str) -> RawFile | None:
    url, params = period_request(cfg, first_year, last_year)
    return _download(cfg, url, params, f"ecb_exr_periods_{first_year}_{last_year}_{run_id}.csv")


def from_file(path: Path) -> RawFile:
    """Use a local file with the same layout as the API response (replay of a raw file, or offline demo)."""
    path = Path(path).resolve()
    if not path.is_file():
        raise ExtractError(f"Input file not found: {path}")
    data = path.read_bytes()
    if not data.strip():
        raise ExtractError(f"Input file is empty: {path}")
    return RawFile(path, hashlib.sha256(data).hexdigest(), len(data), f"file:{path.as_posix()}")


def _session(cfg: Config) -> requests.Session:
    retry = Retry(
        total=cfg.http_retries,
        backoff_factor=1.5,  # waits 1.5 s, 3 s, 6 s, ... between attempts
        status_forcelist=(429, 500, 502, 503, 504),
        allowed_methods=frozenset({"GET"}),
        respect_retry_after_header=True,
        raise_on_status=False,  # after the last retry, return the response so the status can be reported
    )
    session = requests.Session()
    session.mount("https://", HTTPAdapter(max_retries=retry))
    session.headers.update({"User-Agent": f"fxpipe/{__version__}", "Accept": "text/csv"})
    return session


def _download(cfg: Config, url: str, params: dict[str, str], file_name: str) -> RawFile | None:
    log.info("GET %s %s", url, params)
    try:
        with _session(cfg) as session:
            response = session.get(url, params=params, timeout=(10, cfg.http_timeout_s))
    except requests.RequestException as exc:
        raise ExtractError(f"Request to the ECB failed: {exc}") from exc
    if response.status_code == 404:  # SDMX: "no results" for this query
        log.info("The ECB has no observations for this request")
        return None
    if response.status_code != 200:
        raise ExtractError(f"The ECB returned HTTP {response.status_code}: {response.text[:200]!r}")
    body = response.content
    if not body.strip():
        log.info("The ECB returned an empty response")
        return None
    cfg.raw_dir.mkdir(parents=True, exist_ok=True)
    final = cfg.raw_dir / file_name
    partial = final.with_name(final.name + ".part")
    partial.write_bytes(body)
    partial.replace(final)  # atomic: a crash never leaves a half-written raw file behind
    digest = hashlib.sha256(body).hexdigest()
    log.info("Saved %s (%s bytes, sha256 %s...)", final.name, f"{len(body):,}", digest[:12])
    return RawFile(final, digest, len(body), response.url)
