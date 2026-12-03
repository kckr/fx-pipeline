# Design note: FX rates pipeline

Kishan Raj K.C. · B2 Impact, Data Engineering technical case · November 2026

## What it does

One command, `python -m fxpipe run`, fetches the ECB euro reference rates for NOK, EUR, SEK, PLN, RON, DKK and
CZK, checks them and loads them into a DuckDB warehouse. Views expose every pair on every calendar day, plus
monthly and yearly average and closing rates. Optional commands publish Delta Lake tables, reconcile the
warehouse with the ECB's own averages and build an offline HTML report. Running it again is always safe.

## Key decisions

- **Source: ECB reference rates through the SDMX API, 2015 to today.** Official, keyless, and one fixing for all
  seven currencies, so cross rates agree with each other. About 18,000 rows. Rejected: wrappers of the same data,
  six central banks with six fixing times, licensed feeds. 
- **Storage: one DuckDB file with versioned migrations.** Real SQL with constraints and no server; the file
  opens read-only in any DuckDB from 2.0 on, because the storage format is pinned. Rejected: SQLite (no DECIMAL,
  no as-of join), PostgreSQL or SQL Server (a server for no gain at this size). 
- **Model: store the six published rates, derive every pair in views.** One source of truth, consistent
  triangles, and a new currency is one line of config. Natural keys (ISO code, date) join to anything, one rate
  convention everywhere, and DECIMAL(38,10) so that amount times rate cannot overflow. Rejected: a materialised
  pair table, which is redundant and can drift. 
- **Calendar: carry forward only what is final.** Weekends and TARGET holidays take the last published rate,
  which no later load can change. The daily view stops before the next business day instead of guessing, and no
  view reads the clock, so the same data always gives the same answer. 
- **Trust: block bad data, never restate silently, trace every number.** 14 checks gate each load (errors block,
  warnings are recorded). A changed historical rate blocks the run unless approved. Every rate links to its run,
  request and raw-file hash, and every complete month and year is reconciled with the ECB's published averages.
 
- **Lakehouse hand-over: Delta Lake with incremental replace-where.** Six silver and gold tables, only the
  changed range rewritten, row counts verified, a status separate from the load, no partitioning at this size.
  
- **Visuals: one self-contained HTML report built from the views.** Opens offline and agrees with SQL by
  construction, and shows pipeline health next to the data. Rejected: Streamlit (needs a server) and Power BI
  (needs a licence; it is the production choice).

## Scope

Beyond the brief, each answering a question a finance data team will ask:

- Rates for every calendar day, so collections booked on weekends and holidays join without special cases.
- Average and closing rates side by side, the two rates used to translate results and balances.
- Reconciliation with the ECB, lineage to the raw bytes and the restatement guard: can we trust this number?
- The Delta publish: how does this reach the group lakehouse?

Left out on purpose: orchestration code (the CLI and its exit codes are the contract an Airflow or ADF task
calls), a second rate source, bitemporal history, partitioning, and a BI tool.

## Taking it to production on Azure or Fabric

- Schedule `fxpipe run --publish` daily at about 17:00 CET from Airflow, Data Factory or a Fabric pipeline. Exit
  code 1 retries; exit code 2 means data needs a person and should alert.
- Land raw files in OneLake or ADLS as bronze. In the lakehouse, Delta becomes the system of record and the same
  SQL runs in the warehouse engine; in T-SQL the upsert becomes MERGE and the as-of join OUTER APPLY ... TOP 1.
- Promote dev, test and prod through GitHub Actions (lint, types and tests already run there), with a managed
  identity for the pipeline, Entra ID groups for readers, and alerts on `ops.load_run` and `fxpipe check`.
- A Power BI semantic model on the gold tables replaces the HTML report.

## Limitations

- ECB rates are published for information, and cross rates are derived through EUR. The group's rate policy
  decides what is used for statutory reporting.
- The TARGET closing days are coded from 2002 on; a calendar change would show up as check warnings.
- Tested on Linux with Python 3.11 to 3.14 and with the oldest and newest supported libraries; the CI workflow
  also runs the suite on Windows.
