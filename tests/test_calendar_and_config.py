from datetime import date, timedelta
from pathlib import Path

import pytest

from fxpipe.config import DEFAULT_CONFIG, Config
from fxpipe.errors import ConfigError
from fxpipe.target_calendar import business_days_between, easter_sunday, is_business_day, target_holidays


@pytest.mark.parametrize(
    "year, expected",
    [
        (2015, date(2015, 4, 5)),
        (2019, date(2019, 4, 21)),
        (2024, date(2024, 3, 31)),
        (2025, date(2025, 4, 20)),
        (2026, date(2026, 4, 5)),
        (2027, date(2027, 3, 28)),
    ],
)
def test_easter_sunday(year: int, expected: date) -> None:
    assert easter_sunday(year) == expected


def test_target_closing_days_2024() -> None:
    assert set(target_holidays(2024)) == {
        date(2024, 1, 1),
        date(2024, 3, 29),
        date(2024, 4, 1),
        date(2024, 5, 1),
        date(2024, 12, 25),
        date(2024, 12, 26),
    }


@pytest.mark.parametrize("year, expected", [(2023, 255), (2024, 256), (2025, 255)])
def test_business_days_per_year(year: int, expected: int) -> None:
    days = [
        date(year, 1, 1) + timedelta(days=i) for i in range(366) if (date(year, 1, 1) + timedelta(days=i)).year == year
    ]
    assert sum(is_business_day(d) for d in days) == expected


def test_business_days_between_skips_easter() -> None:
    assert business_days_between(date(2024, 3, 28), date(2024, 4, 2)) == []  # Good Friday to Easter Monday
    assert business_days_between(date(2023, 12, 29), date(2024, 1, 3)) == [date(2024, 1, 2)]


def test_default_config() -> None:
    cfg = Config.load()
    assert cfg.codes == ("NOK", "EUR", "SEK", "PLN", "RON", "DKK", "CZK")
    assert cfg.series_codes == ("NOK", "SEK", "PLN", "RON", "DKK", "CZK")
    assert (cfg.pivot_currency, cfg.reporting_currency, cfg.restatements) == ("EUR", "NOK", "block")


def test_lakehouse_and_report_are_named_after_the_database(tmp_path: Path) -> None:
    cfg = Config.load(db_path=tmp_path / "demo.duckdb")
    assert cfg.lakehouse_dir == tmp_path / "demo_lakehouse"
    assert cfg.report_path.name == "demo_report.html"


def _write(tmp_path: Path, old: str, new: str) -> Path:
    text = DEFAULT_CONFIG.read_text(encoding="utf-8")
    assert old in text
    path = tmp_path / "pipeline.toml"
    path.write_text(text.replace(old, new, 1), encoding="utf-8")
    return path


@pytest.mark.parametrize(
    "old, new, message",
    [
        ('code = "NOK"', 'code = "nok"', "three upper-case letters"),
        ('pivot_currency = "EUR"', 'pivot_currency = "USD"', "pivot currency"),
        ('reporting_currency = "NOK"', 'reporting_currency = "GBP"', "reporting currency"),
        ('restatements  = "block"', 'restatements  = "ignore"', "restatements must be"),
        ('code = "SEK"', 'code = "NOK"', "duplicate currency codes"),
        ('code           = "ECB_EXR"', 'code           = "ecb exr"', "source code"),
        ("lookback_days = 10", "lookback_days = -1", "cannot be negative"),
    ],
)
def test_invalid_settings_are_refused(tmp_path: Path, old: str, new: str, message: str) -> None:
    with pytest.raises(ConfigError, match=message):
        Config.load(_write(tmp_path, old, new))


def test_missing_setting(tmp_path: Path) -> None:
    with pytest.raises(ConfigError, match="missing setting"):
        Config.load(_write(tmp_path, "[http]\ntimeout_s = 60\nretries   = 5\n", ""))


def test_invalid_toml_and_missing_file(tmp_path: Path) -> None:
    bad = tmp_path / "bad.toml"
    bad.write_text("[source\n", encoding="utf-8")
    with pytest.raises(ConfigError, match="not valid TOML"):
        Config.load(bad)
    with pytest.raises(ConfigError, match="not found"):
        Config.load(tmp_path / "missing.toml")
