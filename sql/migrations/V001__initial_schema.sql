-- V001: initial schema. Applied once per database; recorded in ops.schema_migration.
-- Layers: stg = per-run staging (created by the pipeline), core = conformed dimensions and the fact table of
-- rates as published, mart = consumer views (sql/views), ops = audit trail and data quality results.
-- Every table and column carries a comment: docs/DATA_DICTIONARY.md is generated from them.

CREATE SCHEMA IF NOT EXISTS stg;
CREATE SCHEMA IF NOT EXISTS core;
CREATE SCHEMA IF NOT EXISTS mart;
CREATE SCHEMA IF NOT EXISTS ops;

-- ------------------------------------------------------------------------------------------------
-- Conformed dimensions. Keys are natural and standard (ISO 4217 code, DATE), so any other dataset with
-- a currency and a date joins without a lookup table.
-- ------------------------------------------------------------------------------------------------
CREATE TABLE core.dim_currency (
    currency_code VARCHAR  NOT NULL PRIMARY KEY CHECK (regexp_full_match(currency_code, '[A-Z]{3}')),
    numeric_code  SMALLINT NOT NULL UNIQUE,
    currency_name VARCHAR  NOT NULL,
    minor_units   TINYINT  NOT NULL CHECK (minor_units BETWEEN 0 AND 4)
);
COMMENT ON TABLE core.dim_currency IS 'Currencies in scope, one row per ISO 4217 currency. Seeded from config/pipeline.toml on every run.';
COMMENT ON COLUMN core.dim_currency.currency_code IS 'ISO 4217 alphabetic code, for example NOK. Join key for any dataset that carries a currency.';
COMMENT ON COLUMN core.dim_currency.numeric_code IS 'ISO 4217 numeric code, for example 578 for NOK.';
COMMENT ON COLUMN core.dim_currency.currency_name IS 'English name of the currency.';
COMMENT ON COLUMN core.dim_currency.minor_units IS 'Decimal places of the currency. Use it to round converted amounts.';

CREATE TABLE core.dim_date (
    date                   DATE     NOT NULL PRIMARY KEY,
    date_key               INTEGER  NOT NULL UNIQUE,
    year                   SMALLINT NOT NULL,
    quarter                TINYINT  NOT NULL,
    month                  TINYINT  NOT NULL,
    year_month             VARCHAR  NOT NULL,
    month_start            DATE     NOT NULL,
    iso_week               TINYINT  NOT NULL,
    iso_day_of_week        TINYINT  NOT NULL,
    day_name               VARCHAR  NOT NULL,
    is_weekend             BOOLEAN  NOT NULL,
    target_holiday         VARCHAR,
    is_target_business_day BOOLEAN  NOT NULL
);
COMMENT ON TABLE core.dim_date IS 'Calendar of whole years with TARGET (ECB) business days. Extended automatically by each load.';
COMMENT ON COLUMN core.dim_date.date IS 'Calendar date. Join key for any dataset with a date.';
COMMENT ON COLUMN core.dim_date.date_key IS 'Date as an integer YYYYMMDD, for warehouses that key dates by integer.';
COMMENT ON COLUMN core.dim_date.year IS 'Calendar year.';
COMMENT ON COLUMN core.dim_date.quarter IS 'Calendar quarter, 1 to 4.';
COMMENT ON COLUMN core.dim_date.month IS 'Calendar month, 1 to 12.';
COMMENT ON COLUMN core.dim_date.year_month IS 'Month as text, YYYY-MM.';
COMMENT ON COLUMN core.dim_date.month_start IS 'First day of the month.';
COMMENT ON COLUMN core.dim_date.iso_week IS 'ISO 8601 week number.';
COMMENT ON COLUMN core.dim_date.iso_day_of_week IS 'ISO day of week, 1 = Monday to 7 = Sunday.';
COMMENT ON COLUMN core.dim_date.day_name IS 'English day name.';
COMMENT ON COLUMN core.dim_date.is_weekend IS 'True on Saturday and Sunday.';
COMMENT ON COLUMN core.dim_date.target_holiday IS 'Name of the TARGET closing day, NULL on other days.';
COMMENT ON COLUMN core.dim_date.is_target_business_day IS 'True when the ECB publishes reference rates: a weekday that is not a TARGET closing day.';

CREATE TABLE core.dim_rate_source (
    source_code       VARCHAR NOT NULL PRIMARY KEY,
    source_name       VARCHAR NOT NULL,
    publisher         VARCHAR NOT NULL,
    pivot_currency    VARCHAR NOT NULL REFERENCES core.dim_currency (currency_code),
    publication       VARCHAR NOT NULL,
    usage_note        VARCHAR NOT NULL,
    documentation_url VARCHAR NOT NULL
);
COMMENT ON TABLE core.dim_rate_source IS 'Where rates come from. A second source (for example a central bank) would be a second row.';
COMMENT ON COLUMN core.dim_rate_source.source_code IS 'Short code of the source, part of the fact table key.';
COMMENT ON COLUMN core.dim_rate_source.source_name IS 'Name of the dataset.';
COMMENT ON COLUMN core.dim_rate_source.publisher IS 'Organisation that publishes the rates.';
COMMENT ON COLUMN core.dim_rate_source.pivot_currency IS 'Currency every published rate is quoted against (EUR for the ECB).';
COMMENT ON COLUMN core.dim_rate_source.publication IS 'When and how the source publishes.';
COMMENT ON COLUMN core.dim_rate_source.usage_note IS 'Terms of use relevant to consumers.';
COMMENT ON COLUMN core.dim_rate_source.documentation_url IS 'Link to the source documentation.';

-- ------------------------------------------------------------------------------------------------
-- Audit of load runs. Every fact row carries the run_id of the run that wrote it.
-- ------------------------------------------------------------------------------------------------
CREATE SEQUENCE ops.load_run_seq START 1;

CREATE TABLE ops.load_run (
    run_id            VARCHAR   NOT NULL PRIMARY KEY,
    run_seq           BIGINT    NOT NULL UNIQUE DEFAULT nextval('ops.load_run_seq'),
    source_code       VARCHAR   NOT NULL,
    mode              VARCHAR   NOT NULL CHECK (mode IN ('backfill', 'incremental', 'window', 'file')),
    status            VARCHAR   NOT NULL CHECK (status IN ('RUNNING', 'SUCCEEDED', 'BLOCKED', 'FAILED')),
    started_at        TIMESTAMP NOT NULL,
    finished_at       TIMESTAMP,
    duration_ms       BIGINT,
    window_start      DATE,
    window_end        DATE,
    request_url       VARCHAR,
    raw_file          VARCHAR,
    raw_sha256        VARCHAR,
    raw_bytes         BIGINT,
    rows_staged       INTEGER,
    rows_inserted     INTEGER,
    rows_restated     INTEGER,
    rows_unchanged    INTEGER,
    changed_from_date DATE,
    dq_errors         INTEGER,
    dq_warnings       INTEGER,
    message           VARCHAR
);
COMMENT ON TABLE ops.load_run IS 'One row per load run: what was requested, what the source returned and what changed.';
COMMENT ON COLUMN ops.load_run.run_id IS 'Run identifier, UTC start time plus a random suffix. Stamped on every fact row the run writes.';
COMMENT ON COLUMN ops.load_run.run_seq IS 'Increasing run number; publishing uses it as a watermark.';
COMMENT ON COLUMN ops.load_run.source_code IS 'Rate source loaded.';
COMMENT ON COLUMN ops.load_run.mode IS 'backfill (empty database), incremental (from the last loaded date minus the lookback), window (--start/--end) or file (--from-file).';
COMMENT ON COLUMN ops.load_run.status IS 'RUNNING, SUCCEEDED, BLOCKED (data refused by a rule, nothing written) or FAILED (technical error).';
COMMENT ON COLUMN ops.load_run.started_at IS 'Start time, UTC.';
COMMENT ON COLUMN ops.load_run.finished_at IS 'End time, UTC.';
COMMENT ON COLUMN ops.load_run.duration_ms IS 'Run duration in milliseconds.';
COMMENT ON COLUMN ops.load_run.window_start IS 'First date requested from the source.';
COMMENT ON COLUMN ops.load_run.window_end IS 'Last date requested from the source.';
COMMENT ON COLUMN ops.load_run.request_url IS 'Exact request sent to the source, or file: path for a local file.';
COMMENT ON COLUMN ops.load_run.raw_file IS 'Path of the raw file kept for replay and audit.';
COMMENT ON COLUMN ops.load_run.raw_sha256 IS 'SHA-256 of the raw file, to prove which bytes were loaded.';
COMMENT ON COLUMN ops.load_run.raw_bytes IS 'Size of the raw file in bytes.';
COMMENT ON COLUMN ops.load_run.rows_staged IS 'Observations read from the raw file.';
COMMENT ON COLUMN ops.load_run.rows_inserted IS 'New rates written to core.fact_fx_rate.';
COMMENT ON COLUMN ops.load_run.rows_restated IS 'Already loaded rates whose value changed (see ops.rate_restatement).';
COMMENT ON COLUMN ops.load_run.rows_unchanged IS 'Observations identical to what was already loaded.';
COMMENT ON COLUMN ops.load_run.changed_from_date IS 'Earliest date the run inserted or changed; NULL when nothing changed.';
COMMENT ON COLUMN ops.load_run.dq_errors IS 'Failed blocking checks.';
COMMENT ON COLUMN ops.load_run.dq_warnings IS 'Failed warning checks.';
COMMENT ON COLUMN ops.load_run.message IS 'Reason for a BLOCKED or FAILED status.';

-- ------------------------------------------------------------------------------------------------
-- Fact: one row per rate AS PUBLISHED. Grain: rate_date x source x from_currency x to_currency.
-- rate = units of to_currency per 1 unit of from_currency (EUR -> NOK 11.2405 means 1 EUR = 11.2405 NOK).
-- Cross rates are not stored; mart views derive them, so the published numbers are the only truth.
-- ------------------------------------------------------------------------------------------------
CREATE TABLE core.fact_fx_rate (
    rate_date     DATE          NOT NULL REFERENCES core.dim_date (date),
    source_code   VARCHAR       NOT NULL REFERENCES core.dim_rate_source (source_code),
    from_currency VARCHAR       NOT NULL REFERENCES core.dim_currency (currency_code),
    to_currency   VARCHAR       NOT NULL REFERENCES core.dim_currency (currency_code),
    rate          DECIMAL(18,6) NOT NULL CHECK (rate > 0),
    obs_status    VARCHAR       NOT NULL,
    run_id        VARCHAR       NOT NULL,  -- DuckDB has no cross-schema foreign keys: checked by `fxpipe check`
    loaded_at     TIMESTAMP     NOT NULL,
    PRIMARY KEY (rate_date, source_code, from_currency, to_currency),
    CHECK (from_currency <> to_currency)
);
COMMENT ON TABLE core.fact_fx_rate IS 'Rates exactly as published by the source. Grain: rate_date, source_code, from_currency, to_currency.';
COMMENT ON COLUMN core.fact_fx_rate.rate_date IS 'Publication date of the rate (a TARGET business day).';
COMMENT ON COLUMN core.fact_fx_rate.source_code IS 'Source of the rate, see core.dim_rate_source.';
COMMENT ON COLUMN core.fact_fx_rate.from_currency IS 'Currency being priced; always the pivot (EUR) for the ECB.';
COMMENT ON COLUMN core.fact_fx_rate.to_currency IS 'Currency the price is expressed in.';
COMMENT ON COLUMN core.fact_fx_rate.rate IS 'Units of to_currency per 1 unit of from_currency, exactly as published.';
COMMENT ON COLUMN core.fact_fx_rate.obs_status IS 'Source observation status; A means a normal value.';
COMMENT ON COLUMN core.fact_fx_rate.run_id IS 'Load run that wrote this value (lineage to ops.load_run and the raw file).';
COMMENT ON COLUMN core.fact_fx_rate.loaded_at IS 'When this value was written, UTC.';

-- ------------------------------------------------------------------------------------------------
-- Data quality, restatements, lakehouse publishing and reconciliation results.
-- ------------------------------------------------------------------------------------------------
CREATE TABLE ops.dq_result (
    run_id      VARCHAR   NOT NULL,
    check_name  VARCHAR   NOT NULL,
    stage       VARCHAR   NOT NULL CHECK (stage IN ('staging', 'warehouse')),
    severity    VARCHAR   NOT NULL CHECK (severity IN ('error', 'warn')),
    violations  BIGINT    NOT NULL,
    passed      BOOLEAN   NOT NULL,
    description VARCHAR   NOT NULL,
    checked_at  TIMESTAMP NOT NULL,
    PRIMARY KEY (run_id, check_name)
);
COMMENT ON TABLE ops.dq_result IS 'Result of every data-quality check, per load run (staging) or per check run (warehouse).';
COMMENT ON COLUMN ops.dq_result.run_id IS 'Load run id, or the id of a `fxpipe check` run.';
COMMENT ON COLUMN ops.dq_result.check_name IS 'Name of the check.';
COMMENT ON COLUMN ops.dq_result.stage IS 'staging (gates a load) or warehouse (validates stored data).';
COMMENT ON COLUMN ops.dq_result.severity IS 'error blocks the load; warn is recorded (and blocks with --strict).';
COMMENT ON COLUMN ops.dq_result.violations IS 'Number of offending rows; 0 means passed.';
COMMENT ON COLUMN ops.dq_result.passed IS 'True when violations = 0.';
COMMENT ON COLUMN ops.dq_result.description IS 'What the check verifies.';
COMMENT ON COLUMN ops.dq_result.checked_at IS 'When the check ran, UTC.';

CREATE TABLE ops.rate_restatement (
    run_id          VARCHAR       NOT NULL,
    rate_date       DATE          NOT NULL,
    from_currency   VARCHAR       NOT NULL,
    to_currency     VARCHAR       NOT NULL,
    previous_rate   DECIMAL(18,6) NOT NULL,
    new_rate        DECIMAL(18,6) NOT NULL,
    previous_status VARCHAR       NOT NULL,
    new_status      VARCHAR       NOT NULL,
    previous_run_id VARCHAR       NOT NULL,
    action          VARCHAR       NOT NULL CHECK (action IN ('BLOCKED', 'APPLIED')),
    detected_at     TIMESTAMP     NOT NULL,
    PRIMARY KEY (run_id, rate_date, from_currency, to_currency)
);
COMMENT ON TABLE ops.rate_restatement IS 'Every time the source changed a rate that was already loaded: blocked by default, applied only on approval.';
COMMENT ON COLUMN ops.rate_restatement.run_id IS 'Load run that detected the change.';
COMMENT ON COLUMN ops.rate_restatement.rate_date IS 'Date of the changed rate.';
COMMENT ON COLUMN ops.rate_restatement.from_currency IS 'From currency of the changed rate.';
COMMENT ON COLUMN ops.rate_restatement.to_currency IS 'To currency of the changed rate.';
COMMENT ON COLUMN ops.rate_restatement.previous_rate IS 'Value held in the warehouse before the change.';
COMMENT ON COLUMN ops.rate_restatement.new_rate IS 'Value now published by the source.';
COMMENT ON COLUMN ops.rate_restatement.previous_status IS 'Observation status before the change.';
COMMENT ON COLUMN ops.rate_restatement.new_status IS 'Observation status now published.';
COMMENT ON COLUMN ops.rate_restatement.previous_run_id IS 'Run that wrote the previous value.';
COMMENT ON COLUMN ops.rate_restatement.action IS 'BLOCKED (load refused, warehouse unchanged) or APPLIED (approved with --accept-restatements).';
COMMENT ON COLUMN ops.rate_restatement.detected_at IS 'When the change was detected, UTC.';

CREATE TABLE ops.publish_run (
    publish_id      VARCHAR   NOT NULL,
    table_name      VARCHAR   NOT NULL,
    table_path      VARCHAR   NOT NULL,
    mode            VARCHAR   NOT NULL CHECK (mode IN ('create', 'full', 'incremental', 'skip')),
    predicate       VARCHAR,
    through_run_seq BIGINT    NOT NULL,
    max_key_date    DATE,
    delta_version   BIGINT,
    rows_written    BIGINT,
    rows_in_table   BIGINT,
    rows_expected   BIGINT,
    status          VARCHAR   NOT NULL CHECK (status IN ('SUCCEEDED', 'SKIPPED', 'FAILED')),
    message         VARCHAR,
    published_at    TIMESTAMP NOT NULL,
    PRIMARY KEY (publish_id, table_name)
);
COMMENT ON TABLE ops.publish_run IS 'One row per Delta Lake table per publish, with its own status so a failed publish never marks a good load as failed.';
COMMENT ON COLUMN ops.publish_run.publish_id IS 'Publish run identifier.';
COMMENT ON COLUMN ops.publish_run.table_name IS 'Lakehouse table, for example gold.fx_rate_daily.';
COMMENT ON COLUMN ops.publish_run.table_path IS 'Folder of the Delta table.';
COMMENT ON COLUMN ops.publish_run.mode IS 'create (new table), full (complete overwrite), incremental (replace the changed date range) or skip (nothing changed).';
COMMENT ON COLUMN ops.publish_run.predicate IS 'Delta replace predicate used for an incremental publish.';
COMMENT ON COLUMN ops.publish_run.through_run_seq IS 'Latest successful load run included (watermark for the next publish).';
COMMENT ON COLUMN ops.publish_run.max_key_date IS 'Latest date published for date-keyed tables.';
COMMENT ON COLUMN ops.publish_run.delta_version IS 'Delta table version after the commit.';
COMMENT ON COLUMN ops.publish_run.rows_written IS 'Rows written in this commit.';
COMMENT ON COLUMN ops.publish_run.rows_in_table IS 'Rows in the Delta table after the commit.';
COMMENT ON COLUMN ops.publish_run.rows_expected IS 'Rows in the warehouse source of the table; must equal rows_in_table.';
COMMENT ON COLUMN ops.publish_run.status IS 'SUCCEEDED, SKIPPED or FAILED.';
COMMENT ON COLUMN ops.publish_run.message IS 'Reason for a skip or a failure.';
COMMENT ON COLUMN ops.publish_run.published_at IS 'When the table was published, UTC.';

CREATE TABLE ops.reconciliation (
    reconcile_id    VARCHAR       NOT NULL,
    period_type     VARCHAR       NOT NULL CHECK (period_type IN ('month', 'year')),
    period_start    DATE          NOT NULL,
    currency        VARCHAR       NOT NULL,
    measure         VARCHAR       NOT NULL CHECK (measure IN ('average', 'period_end')),
    source_value    DECIMAL(18,6) NOT NULL,
    source_text     VARCHAR       NOT NULL,
    warehouse_value DECIMAL(38,10),
    abs_diff        DOUBLE,
    tolerance       DOUBLE        NOT NULL,
    passed          BOOLEAN       NOT NULL,
    checked_at      TIMESTAMP     NOT NULL,
    PRIMARY KEY (reconcile_id, period_type, period_start, currency, measure)
);
COMMENT ON TABLE ops.reconciliation IS 'Warehouse monthly and yearly EUR rates compared with the averages and period-end rates the ECB publishes itself.';
COMMENT ON COLUMN ops.reconciliation.reconcile_id IS 'Reconciliation run identifier.';
COMMENT ON COLUMN ops.reconciliation.period_type IS 'month or year.';
COMMENT ON COLUMN ops.reconciliation.period_start IS 'First day of the month or year.';
COMMENT ON COLUMN ops.reconciliation.currency IS 'Currency compared, as units per 1 EUR.';
COMMENT ON COLUMN ops.reconciliation.measure IS 'average (period average) or period_end (last rate of the period).';
COMMENT ON COLUMN ops.reconciliation.source_value IS 'Value published by the ECB.';
COMMENT ON COLUMN ops.reconciliation.source_text IS 'Value exactly as written by the ECB; its decimals set the tolerance.';
COMMENT ON COLUMN ops.reconciliation.warehouse_value IS 'Value computed by the warehouse; NULL if the period is missing.';
COMMENT ON COLUMN ops.reconciliation.abs_diff IS 'Absolute difference between the two values.';
COMMENT ON COLUMN ops.reconciliation.tolerance IS 'Half a unit in the last decimal the ECB published (its rounding).';
COMMENT ON COLUMN ops.reconciliation.passed IS 'True when abs_diff is within tolerance.';
COMMENT ON COLUMN ops.reconciliation.checked_at IS 'When the comparison ran, UTC.';
