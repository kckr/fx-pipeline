"""Live tests against the real ECB API. Skipped by default; run with: pytest -m live"""

from datetime import date

import pytest

from fxpipe.config import Config
from fxpipe.pipeline import run_load
from fxpipe.reconcile import reconcile
from tests.conftest import GOLDEN, rows

pytestmark = pytest.mark.live


def test_live_load_matches_the_ecb_and_reconciles(cfg: Config) -> None:
    result = run_load(cfg, start=date(2023, 11, 1), end=date(2024, 1, 31))
    assert result.status == "SUCCEEDED" and result.dq_errors == 0
    published = dict(rows(cfg, "SELECT to_currency, rate FROM core.fact_fx_rate WHERE rate_date = '2023-12-29'"))
    assert published == GOLDEN
    outcome = reconcile(cfg)
    assert outcome.compared > 0 and outcome.mismatches == []


def test_live_incremental_run_is_idempotent(cfg: Config) -> None:
    run_load(cfg, start=date(2024, 1, 2), end=date(2024, 1, 31))
    again = run_load(cfg, start=date(2024, 1, 2), end=date(2024, 1, 31))
    assert (again.rows_inserted, again.rows_restated) == (0, 0)
