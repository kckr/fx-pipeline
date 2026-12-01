# FX rates pipeline

Daily ECB euro reference rates for **NOK, EUR, SEK, PLN, RON, DKK and CZK**: fetched with Python, checked,
loaded into a DuckDB warehouse, exposed as every currency pair on every calendar day, published to Delta Lake,
reconciled against the ECB's own monthly and yearly averages, and shown in a self-contained HTML report.

```mermaid
flowchart LR
    ECB[ECB Data Portal API] -->|one request| RAW["data/raw/*.csv<br/>kept, SHA-256"]
    RAW --> STG[stg.ecb_daily]
    STG --> GATE{"quality gate<br/>14 checks"}
    GATE -->|pass| FACT["core.fact_fx_rate<br/>rates as published"]
    GATE -->|fail| OPS["ops.load_run<br/>ops.dq_result"]
    FACT --> MART["mart views<br/>pairs · daily · monthly · yearly"]
    MART --> SQL[SQL and example queries]
    MART --> REPORT[HTML report]
    MART --> DELTA["Delta Lake<br/>silver + gold"]
    MART --> REC[reconcile]
    ECB -.->|monthly and annual averages| REC
```

Design decisions and trade-offs: [`docs/DESIGN_NOTE.md`](docs/DESIGN_NOTE.md) (one page), with one decision record
per choice in [`docs/adr/`](docs/adr/). Every table and column: [`docs/DATA_DICTIONARY.md`](docs/DATA_DICTIONARY.md),
generated from the schema.

## Quick start

Python 3.11 or newer (tested on 3.11 to 3.14) and access to `data-api.ecb.europa.eu`. Run from the project folder.

```powershell
# Windows (PowerShell). On macOS/Linux: python3 -m venv .venv && source .venv/bin/activate
py -3 -m venv .venv
.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt

python -m fxpipe run          # first run: 2015-01-01 to today, about 18,000 rates
python -m fxpipe check        # validate what is stored
python -m fxpipe reconcile    # compare with the ECB's own monthly and yearly figures
python -m fxpipe query 5      # an example query (1 to 7)
python -m fxpipe report       # reports/fx_report.html, opens offline
```

Run `python -m fxpipe run` again at any time: later runs ask for the last 10 days plus anything new, and change
nothing when nothing changed.

**Without internet**, load the bundled sample into its own database:

```bash
python -m fxpipe --db data/demo.duckdb run --from-file tests/fixtures/ecb_daily.csv
python -m fxpipe --db data/demo.duckdb reconcile --from-file tests/fixtures/ecb_periods.csv
python -m fxpipe --db data/demo.duckdb report
```

The sample covers January 2023 to April 2024. Its values for 29 December 2023 are the real ECB rates; every other
value is synthetic, so keep it out of the real database (the restatement guard would refuse the real rates).

## Commands

| Command | What it does |
|---|---|
| `run` | Fetch, check and load. Options: `--start/--end`, `--from-file` (replay a raw file), `--strict` (warnings block), `--accept-restatements`, `--publish` |
| `check` | Validate the stored data and views (8 checks); `--strict` fails on warnings |
| `reconcile` | Compare complete months and years with the ECB's published averages and period-end rates |
| `publish` | Write the silver and gold Delta Lake tables (only what changed; `--full` rewrites) |
| `report` | Build the HTML report (`--out`, `--cdn` for a small file that needs internet) |
| `query N` | Run example query N from `sql/queries` and print it |
| `sql "..."` | Run any SQL read-only; without a query it opens a read-only shell |
| `docs` | Regenerate the data dictionary (`--check` only verifies it) |

Global options: `--db` (another database file; its Delta folder and report are named after it), `--config`,
`--log-format json`, `--log-level`. Exit codes: **0** success, **1** error (config, network, database,
publish), **2** data refused by a rule (blocked load, failed check, failed reconciliation).

## What `run` does

1. **Window.** `--start/--end` if given; otherwise the last loaded date minus 10 days to today; on an empty
   database, from 2015-01-01.
2. **Extract.** One request for all six currencies against EUR, with retries and back-off. The response is saved
   unchanged in `data/raw/` and its SHA-256 recorded.
3. **Stage.** Read as text into `stg.ecb_daily` and cast explicitly, so a bad value becomes a check failure, not a
   crash. Missing columns stop the run with a schema-drift error.
4. **Check.** 14 checks; errors block the load, warnings are recorded, results go to `ops.dq_result`. The 12
   that need no calendar run first, so a date like 9999-12-31 is refused before the date dimension is extended.
5. **Restatements.** If the source changed a rate already loaded, the run is blocked and the change logged in
   `ops.rate_restatement`, unless `--accept-restatements` is given.
6. **Load.** One transaction: new rates are inserted, approved changes applied, everything else untouched.
7. **Audit.** `ops.load_run` records the window, request, raw file, hash, counts, duration and status.

## The data model

`core.fact_fx_rate` stores only what the ECB publishes: six rates a day, each against EUR, exactly as published.
Everything else is a view, so a pair can never disagree with the rates it comes from.

| Object | Use it for |
|---|---|
| `mart.fx_rate_daily` | Joining any dated amount: every calendar day, all 49 currency combinations (including 1:1). Weekends and TARGET holidays carry the last published rate, flagged |
| `mart.fx_rate_published` | Analysis on ECB publication days |
| `mart.fx_rate_monthly`, `mart.fx_rate_yearly` | Average rate (typical for income and expenses) and closing rate (balance sheet), with completeness flags |
| `core.dim_currency`, `core.dim_date` | Conformed dimensions keyed by ISO 4217 code and date |

One convention everywhere: `rate` is units of `to_currency` per 1 unit of `from_currency`, so
`amount_to = amount_from * rate`. Converting any table is one join:

```sql
SELECT t.*, t.amount * r.rate AS amount_nok
FROM my_transactions t
JOIN mart.fx_rate_daily r
  ON r.calendar_date = t.booking_date AND r.from_currency = t.currency AND r.to_currency = 'NOK';
```

## How to validate the output

1. **Built-in checks.** Every load passes the quality gate; `python -m fxpipe check` validates the warehouse:
   business-day completeness, freshness, 49 combinations per day, the daily view reaching the latest rate,
   lineage of every row to a successful run.
2. **Against the ECB's own numbers.** `python -m fxpipe reconcile` compares every complete month and year with
   the averages and period-end rates the ECB publishes, within the ECB's rounding. A mismatch exits with 2.
3. **By hand.** The ECB lists 29 December 2023 as CZK 24.724, DKK 7.4529, NOK 11.2405, PLN 4.3395, RON 4.9756 and
   SEK 11.0960 per EUR. Compare with
   `python -m fxpipe sql "SELECT pair, rate FROM mart.fx_rate_published WHERE rate_date = '2023-12-29' AND from_currency = 'EUR'"`
   (the shell does not print trailing zeros, so SEK shows as 11.096). A cross rate by hand: NOK to SEK =
   11.0960 / 11.2405 = 0.9871447, which is what the `NOK/SEK` row of the same view shows.
4. **Lineage.** `python -m fxpipe query 7` traces a stored rate to its run, request, raw file and SHA-256.
5. **Tests.** `python -m pip install -r requirements-dev.txt`, then `pytest` (122 tests, offline) and
   `pytest -m live` (against the real ECB API).

## Example queries and the report

| # | Query |
|---|---|
| 1 | Lookup by date and currency, on a Saturday (carried rate and where it came from) |
| 2 | Latest 7 x 7 cross-rate matrix |
| 3 | Monthly EUR/NOK: average, low, high, closing, change, completeness |
| 4 | Yearly rates against NOK with year-end change |
| 5 | Converting collections booked on weekends and holidays to NOK with a plain join |
| 6 | Month-end translation: income at the average rate, balances at the closing rate |
| 7 | Lineage of one rate back to the raw file |

The report (`python -m fxpipe report`) has a pair explorer for all 42 pairs (daily rate, monthly average and
month-end rate, latest figures and a monthly table), the latest cross-rate matrix, year-end changes against NOK,
and the pipeline's health: load runs, checks, reconciliation and publishing. Every number comes from the views.

## Exploring the data at storage

- `python -m fxpipe sql` opens a read-only SQL shell; nothing else to install.
- Or open `data/fx.duckdb` read-only in the DuckDB CLI (`duckdb -readonly data/fx.duckdb`), DBeaver or the DuckDB
  UI. The file uses the DuckDB 1.0 storage format, so any DuckDB from 1.0 on can read it. Close write
  connections before running a load.
- The Delta tables in `data/fx_lakehouse/` open in Spark, Databricks, Fabric, Polars or DuckDB's delta extension.

## Configuration

`config/pipeline.toml`: currencies (one row per currency), reporting currency, start date, lookback, restatement
policy, HTTP retries, check thresholds and paths. Values that end up in SQL are validated when the file loads.

## Project layout

```
config/pipeline.toml       settings
fxpipe/                    extract, load, quality, pipeline, publish, reconcile, report, cli, ...
sql/migrations/            versioned schema (applied once, checksummed)
sql/views/                 views (recreated every run)
sql/queries/               seven example queries
docs/                      design note, decision records, generated data dictionary
tests/                     122 offline tests, 2 live tests, fixtures and their generator
requirements*.txt          hash-pinned lock files (generated from pyproject.toml with uv)
.github/workflows/ci.yml   lint, format, types, docs and tests on Linux and Windows, Python 3.11 to 3.14
```

## Development

```bash
python -m pip install -r requirements-dev.txt
ruff check . && ruff format --check . && mypy && python -m fxpipe docs --check
pytest --cov                      # offline; coverage must stay above 90 %
pytest -m live                    # real ECB API
# after changing dependencies in pyproject.toml:
uv pip compile pyproject.toml --universal --python-version 3.11 --generate-hashes --no-header -o requirements.txt
uv pip compile pyproject.toml --extra dev --universal --python-version 3.11 --generate-hashes --no-header -o requirements-dev.txt
```

Tested with Python 3.11, 3.12, 3.13 and 3.14 from the lock files, and with both the oldest (DuckDB 1.4,
deltalake 1.0.1, PyArrow 16, Plotly 5.20) and the newest supported releases. The CI workflow runs the
lock-file suite on Windows as well as Linux, and both version extremes on every push.

## Troubleshooting

- **"... is open in another program"**: another tool holds the database for writing. Close it, or open it
  read-only.
- **"created by an earlier version of fxpipe"**: the file predates the migration history. Use a new `--db` file.
- **"The source changed N rate(s) that were already loaded"**: see `ops.rate_restatement`, then rerun with
  `--accept-restatements` if the change is right.
- **Behind a proxy**: set `HTTPS_PROXY`; requests honours it.
- **PowerShell refuses `Activate.ps1`**: run `Set-ExecutionPolicy -Scope Process RemoteSigned` in that window, or
  skip activation and call `.venv\Scripts\python.exe -m fxpipe ...` directly.

## Limitations

- ECB reference rates are published for information purposes; cross rates are derived through EUR and can differ
  slightly from a rate quoted directly. The group's rate policy decides what is used for statutory reporting.
- The TARGET calendar (weekends plus six closing days) applies from 2002; a change would show as check warnings.
- One writer at a time on the DuckDB file, which suits a daily batch.
