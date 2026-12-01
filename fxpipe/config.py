"""Typed, validated configuration loaded from config/pipeline.toml."""

from __future__ import annotations

import re
import tomllib
from dataclasses import dataclass, replace
from datetime import date
from pathlib import Path
from typing import Any

from .errors import ConfigError

ROOT = Path(__file__).resolve().parent.parent
DEFAULT_CONFIG = ROOT / "config" / "pipeline.toml"

_CURRENCY = re.compile(r"[A-Z]{3}")
_SOURCE = re.compile(r"[A-Z][A-Z0-9_]{1,31}")
RESTATEMENT_POLICIES = ("block", "apply")


@dataclass(frozen=True)
class Currency:
    code: str
    numeric: int
    name: str
    minor_units: int


@dataclass(frozen=True)
class Config:
    source_code: str
    source_name: str
    publisher: str
    api_url: str
    docs_url: str
    pivot_currency: str
    reporting_currency: str
    currencies: tuple[Currency, ...]
    default_start: date
    lookback_days: int
    restatements: str
    http_timeout_s: float
    http_retries: int
    max_daily_move_pct: float
    max_missed_business_days: int
    earliest_valid_date: date
    db_path: Path
    raw_dir: Path

    @property
    def codes(self) -> tuple[str, ...]:
        return tuple(c.code for c in self.currencies)

    @property
    def series_codes(self) -> tuple[str, ...]:
        """Currencies the source publishes against the pivot (every currency except the pivot)."""
        return tuple(c for c in self.codes if c != self.pivot_currency)

    @property
    def lakehouse_dir(self) -> Path:
        """Delta Lake root, named after the database file: data/fx.duckdb -> data/fx_lakehouse."""
        return self.db_path.with_name(f"{self.db_path.stem}_lakehouse")

    @property
    def report_path(self) -> Path:
        """Default report location, named after the database file: fx.duckdb -> reports/fx_report.html."""
        return ROOT / "reports" / f"{self.db_path.stem}_report.html"

    def with_db(self, db_path: Path) -> Config:
        return replace(self, db_path=_absolute(db_path))

    @classmethod
    def load(cls, path: Path | None = None, *, db_path: Path | None = None) -> Config:
        path = Path(path) if path else DEFAULT_CONFIG
        try:
            raw = tomllib.loads(path.read_text(encoding="utf-8"))
        except FileNotFoundError as exc:
            raise ConfigError(f"Config file not found: {path}") from exc
        except tomllib.TOMLDecodeError as exc:
            raise ConfigError(f"{path} is not valid TOML: {exc}") from exc
        try:
            cfg = cls._from_dict(raw)
        except KeyError as exc:
            raise ConfigError(f"{path}: missing setting {exc}") from exc
        except (TypeError, ValueError) as exc:
            raise ConfigError(f"{path}: {exc}") from exc
        if db_path is not None:
            cfg = cfg.with_db(db_path)
        cfg.validate()
        return cfg

    @classmethod
    def _from_dict(cls, raw: dict[str, Any]) -> Config:
        source, scope, load = raw["source"], raw["scope"], raw["load"]
        http, quality, paths = raw["http"], raw["quality"], raw["paths"]
        return cls(
            source_code=str(source["code"]),
            source_name=str(source["name"]),
            publisher=str(source["publisher"]),
            api_url=str(source["api_url"]).rstrip("/"),
            docs_url=str(source["docs_url"]),
            pivot_currency=str(source["pivot_currency"]),
            reporting_currency=str(scope["reporting_currency"]),
            currencies=tuple(
                Currency(str(c["code"]), int(c["numeric"]), str(c["name"]), int(c["minor_units"]))
                for c in scope["currencies"]
            ),
            default_start=date.fromisoformat(str(load["default_start"])),
            lookback_days=int(load["lookback_days"]),
            restatements=str(load["restatements"]),
            http_timeout_s=float(http["timeout_s"]),
            http_retries=int(http["retries"]),
            max_daily_move_pct=float(quality["max_daily_move_pct"]),
            max_missed_business_days=int(quality["max_missed_business_days"]),
            earliest_valid_date=date.fromisoformat(str(quality["earliest_valid_date"])),
            db_path=_absolute(Path(paths["db"])),
            raw_dir=_absolute(Path(paths["raw_dir"])),
        )

    def validate(self) -> None:
        """Values below end up in SQL text (view definitions), so they are validated strictly."""
        problems = []
        if not _SOURCE.fullmatch(self.source_code):
            problems.append(f"source code {self.source_code!r} must match {_SOURCE.pattern}")
        codes = self.codes
        bad = [c for c in codes if not _CURRENCY.fullmatch(c)]
        if bad:
            problems.append(f"currency codes must be three upper-case letters: {bad}")
        if len(set(codes)) != len(codes):
            problems.append(f"duplicate currency codes: {codes}")
        numerics = [c.numeric for c in self.currencies]
        if len(set(numerics)) != len(numerics):
            problems.append("duplicate ISO numeric codes")
        if any(not 0 <= c.minor_units <= 4 for c in self.currencies):
            problems.append("minor_units must be between 0 and 4")
        if len(codes) < 2:
            problems.append("at least two currencies are needed")
        if self.pivot_currency not in codes:
            problems.append(f"pivot currency {self.pivot_currency} must be one of the currencies")
        if self.reporting_currency not in codes:
            problems.append(f"reporting currency {self.reporting_currency} must be one of the currencies")
        if self.restatements not in RESTATEMENT_POLICIES:
            problems.append(f"restatements must be one of {RESTATEMENT_POLICIES}")
        if self.lookback_days < 0 or self.http_retries < 0 or self.max_missed_business_days < 0:
            problems.append("lookback_days, retries and max_missed_business_days cannot be negative")
        if self.http_timeout_s <= 0 or self.max_daily_move_pct <= 0:
            problems.append("timeout_s and max_daily_move_pct must be positive")
        if self.default_start < self.earliest_valid_date:
            problems.append("default_start is before earliest_valid_date")
        if problems:
            raise ConfigError("Invalid configuration: " + "; ".join(problems))


def _absolute(path: Path) -> Path:
    return path if path.is_absolute() else ROOT / path
