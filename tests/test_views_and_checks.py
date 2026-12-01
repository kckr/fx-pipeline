"""Business logic of the mart views, and the warehouse checks."""

import re
from datetime import date
from decimal import Decimal
from pathlib import Path

import duckdb
import pytest

from fxpipe import db, quality
from fxpipe.config import ROOT, Config
from fxpipe.errors import RestatementBlocked
from fxpipe.pipeline import run_load
from tests.conftest import GOLDEN, TODAY, execute, rows, scalar, variant

D = "2023-12-29"


def rate(cfg: Config, pair: str, day: str = D, view: str = "mart.fx_rate_published", col: str = "rate_date") -> Decimal:
    return scalar(cfg, f"SELECT rate FROM {view} WHERE {col} = ? AND pair = ?", [day, pair])


@pytest.mark.parametrize("currency", sorted(GOLDEN))
def test_published_rates_are_copied_exactly(loaded: Config, currency: str) -> None:
    assert rate(loaded, f"EUR/{currency}") == GOLDEN[currency]


def test_cross_inverse_and_identity_rates(loaded: Config) -> None:
    assert abs(rate(loaded, "NOK/SEK") - GOLDEN["SEK"] / GOLDEN["NOK"]) < Decimal("1e-10")
    assert abs(rate(loaded, "CZK/DKK") - GOLDEN["DKK"] / GOLDEN["CZK"]) < Decimal("1e-10")
    assert abs(rate(loaded, "NOK/EUR") - 1 / GOLDEN["NOK"]) < Decimal("1e-10")
    assert rows(
        loaded, "SELECT rate, rate_origin FROM mart.fx_rate_published WHERE rate_date = ? AND pair = 'NOK/NOK'", [D]
    ) == [(Decimal(1), "IDENTITY")]
    origins = dict(rows(loaded, "SELECT pair, rate_origin FROM mart.fx_rate_published WHERE rate_date = ?", [D]))
    assert (origins["EUR/NOK"], origins["NOK/EUR"], origins["NOK/SEK"]) == ("PUBLISHED", "INVERTED", "CROSS")


def test_every_day_has_all_49_combinations(loaded: Config) -> None:
    assert rows(loaded, "SELECT DISTINCT count(*) FROM mart.fx_rate_published GROUP BY rate_date") == [(49,)]
    assert rows(loaded, "SELECT DISTINCT count(*) FROM mart.fx_rate_daily GROUP BY calendar_date") == [(49,)]


def test_inverse_and_triangular_consistency(loaded: Config) -> None:
    worst_inverse = scalar(
        loaded,
        """
        SELECT max(abs(CAST(a.rate AS DOUBLE) * CAST(b.rate AS DOUBLE) - 1)) FROM mart.fx_rate_published a
        JOIN mart.fx_rate_published b ON b.rate_date = a.rate_date AND b.from_currency = a.to_currency
         AND b.to_currency = a.from_currency""",
    )
    worst_triangle = scalar(
        loaded,
        """
        SELECT max(abs(CAST(ab.rate AS DOUBLE) * CAST(bc.rate AS DOUBLE) / CAST(ac.rate AS DOUBLE) - 1))
        FROM mart.fx_rate_published ab
        JOIN mart.fx_rate_published bc ON bc.rate_date = ab.rate_date AND bc.from_currency = ab.to_currency
        JOIN mart.fx_rate_published ac ON ac.rate_date = ab.rate_date AND ac.from_currency = ab.from_currency
         AND ac.to_currency = bc.to_currency""",
    )
    assert worst_inverse < 1e-8 and worst_triangle < 1e-8


@pytest.mark.parametrize(
    "day, source, carried",
    [
        ("2023-12-30", "2023-12-29", 1),  # Saturday
        ("2024-01-01", "2023-12-29", 3),  # New Year's Day, TARGET closed
        ("2024-03-29", "2024-03-28", 1),  # Good Friday
        ("2024-04-01", "2024-03-28", 4),  # Easter Monday
        ("2024-05-01", "2024-04-30", 1),  # Labour Day, after the last published rate
    ],
)
def test_non_business_days_carry_the_last_rate(loaded: Config, day: str, source: str, carried: int) -> None:
    got = rows(
        loaded,
        "SELECT source_rate_date, days_carried, is_carried_forward, rate FROM mart.fx_rate_daily "
        "WHERE calendar_date = ? AND pair = 'NOK/SEK'",
        [day],
    )
    assert got[0][:3] == (date.fromisoformat(source), carried, True)
    assert got[0][3] == rate(loaded, "NOK/SEK", source)


def test_daily_view_never_guesses_a_rate(loaded: Config) -> None:
    # Last rate: Tue 30 April. Wed 1 May is a holiday (final, carried); Thu 2 May will get its own rate.
    assert rows(loaded, "SELECT min(calendar_date), max(calendar_date) FROM mart.fx_rate_daily") == [
        (date(2023, 1, 2), date(2024, 5, 1))
    ]


def test_views_never_read_the_clock() -> None:
    sql = (ROOT / "sql" / "views" / "R__views.sql").read_text(encoding="utf-8").lower()
    code = "\n".join(line.split("--")[0] for line in sql.splitlines())
    assert not re.search(r"current_date|current_timestamp|\bnow\s*\(|\btoday\s*\(", code)


def test_monthly_rates(loaded: Config) -> None:
    got = rows(
        loaded,
        """SELECT avg_rate, closing_rate, closing_rate_date, n_rates, business_days, is_complete
                          FROM mart.fx_rate_monthly WHERE pair = 'EUR/NOK' AND month_start = '2023-12-01'""",
    )[0]
    mean = scalar(
        loaded,
        "SELECT avg(rate) FROM core.fact_fx_rate WHERE to_currency = 'NOK' AND rate_date BETWEEN '2023-12-01' AND '2023-12-31'",
    )
    assert abs(float(got[0]) - mean) < 1e-9
    assert got[1:] == (GOLDEN["NOK"], date(2023, 12, 29), 19, 19, True)


def test_cross_averages_are_averaged_per_pair(loaded: Config) -> None:
    pair_avg = float(
        scalar(
            loaded, "SELECT avg_rate FROM mart.fx_rate_monthly WHERE pair = 'NOK/SEK' AND month_start = '2023-12-01'"
        )
    )
    daily_mean = scalar(
        loaded,
        "SELECT avg(rate) FROM mart.fx_rate_published WHERE pair = 'NOK/SEK' AND rate_date BETWEEN '2023-12-01' AND '2023-12-31'",
    )
    eur = dict(
        rows(
            loaded,
            "SELECT pair, avg_rate FROM mart.fx_rate_monthly WHERE pair IN ('EUR/NOK', 'EUR/SEK') AND month_start = '2023-12-01'",
        )
    )
    ratio_of_averages = float(eur["EUR/SEK"] / eur["EUR/NOK"])
    assert abs(pair_avg - daily_mean) < 1e-9
    assert abs(pair_avg - ratio_of_averages) > 1e-7  # the shortcut would give a different (wrong) number


def test_yearly_rates_and_completeness(loaded: Config) -> None:
    got = dict(
        (y, (n, b, c, ch))
        for y, n, b, c, ch in rows(
            loaded,
            "SELECT year, n_rates, business_days, is_complete, closing_change_pct FROM mart.fx_rate_yearly WHERE pair = 'EUR/NOK'",
        )
    )
    assert got[2023][:3] == (255, 255, True) and got[2023][3] is None
    assert got[2024][:3] == (84, 256, False)
    close_2024 = rate(loaded, "EUR/NOK", "2024-04-30")
    assert got[2024][3] == pytest.approx(round(100 * (float(close_2024) / 11.2405 - 1), 4))


def test_large_amounts_convert_without_overflow(loaded: Config) -> None:
    kind, value = rows(
        loaded,
        "SELECT typeof(CAST(999999999999999.99 AS DECIMAL(17,2)) * rate), "
        "CAST(999999999999999.99 AS DECIMAL(17,2)) * rate FROM mart.fx_rate_daily "
        "WHERE calendar_date = ? AND pair = 'EUR/CZK'",
        [D],
    )[0]
    assert kind == "DECIMAL(38,12)" and value == Decimal("999999999999999.99") * GOLDEN["CZK"]


def test_fact_table_constraints(loaded: Config) -> None:
    # 1 May 2024 is in the calendar but has no rates, so only the constraint under test can fail
    insert = "INSERT INTO core.fact_fx_rate VALUES (DATE '2024-05-01', 'ECB_EXR', ?, ?, ?, 'A', 'x', now()::TIMESTAMP)"
    for values in (["EUR", "USD", 1.1], ["EUR", "SEK", -1], ["NOK", "NOK", 1]):
        with pytest.raises(duckdb.Error):
            execute(loaded, insert, values)


def run_checks(cfg: Config, today: date) -> dict[str, int]:
    con = db.connect(cfg.db_path)
    try:
        return {r.name: r.violations for r in quality.run(con, quality.warehouse_checks(cfg, today))}
    finally:
        con.close()


def test_warehouse_checks_pass_on_fresh_data(loaded: Config) -> None:
    assert all(v == 0 for v in run_checks(loaded, TODAY).values())


def test_freshness_counts_missed_business_days(loaded: Config) -> None:
    assert run_checks(loaded, date(2024, 5, 2))["data_is_fresh"] == 0  # 1 May is a holiday
    assert run_checks(loaded, date(2024, 5, 7))["data_is_fresh"] == 3  # 2, 3 and 6 May are missing


def test_lineage_check_finds_rows_without_a_successful_run(loaded: Config) -> None:
    execute(
        loaded,
        "INSERT INTO core.fact_fx_rate VALUES (DATE '2024-05-01', 'ECB_EXR', 'EUR', 'NOK', 11.4, 'A', 'ghost', now()::TIMESTAMP)",
    )
    assert run_checks(loaded, TODAY)["lineage_complete"] == 1


def test_a_blocked_load_is_reported_by_the_checks(loaded: Config, tmp_path: Path) -> None:
    line = "EXR.D.NOK.EUR.SP00.A,D,NOK,EUR,SP00,A,2023-12-29,11.2405"
    revised = variant(tmp_path, "rev.csv", lambda t: t.replace(line, line.replace("11.2405", "11.3")))
    with pytest.raises(RestatementBlocked):
        run_load(loaded, from_file=revised, today=TODAY)
    assert run_checks(loaded, TODAY)["latest_load_succeeded"] == 1
