-- Repeatable script: recreated on every run, so view logic can change without a migration.
-- $source_code and $pivot are filled in from config/pipeline.toml (validated values).
-- No view reads the clock: the same data always gives the same answer.

-- ------------------------------------------------------------------------------------------------
-- core.rate_per_pivot: every currency in units per 1 pivot (EUR) on each publication date; EUR itself = 1.
-- ------------------------------------------------------------------------------------------------
CREATE OR REPLACE VIEW core.rate_per_pivot AS
SELECT rate_date, to_currency AS currency_code, rate AS units_per_pivot
FROM core.fact_fx_rate
WHERE source_code = '$source_code' AND from_currency = '$pivot'
UNION ALL
SELECT DISTINCT rate_date, '$pivot' AS currency_code, CAST(1 AS DECIMAL(18,6)) AS units_per_pivot
FROM core.fact_fx_rate
WHERE source_code = '$source_code' AND from_currency = '$pivot';

COMMENT ON VIEW core.rate_per_pivot IS 'Helper: units of each currency per 1 EUR on each publication date, including EUR = 1.';
COMMENT ON COLUMN core.rate_per_pivot.rate_date IS 'Publication date.';
COMMENT ON COLUMN core.rate_per_pivot.currency_code IS 'Currency.';
COMMENT ON COLUMN core.rate_per_pivot.units_per_pivot IS 'Units of the currency per 1 EUR.';

-- ------------------------------------------------------------------------------------------------
-- mart.fx_rate_published: every currency combination on every publication date.
-- Cross rate A -> B = (B per EUR) / (A per EUR). DuckDB divides decimals in double precision
-- (about 15-16 significant digits); the result is rounded to 10 decimals, far finer than the
-- 4-6 decimals the ECB publishes. EUR-based rates are copied exactly, without any division.
-- ------------------------------------------------------------------------------------------------
CREATE OR REPLACE VIEW mart.fx_rate_published AS
SELECT f.rate_date,
       f.currency_code                           AS from_currency,
       t.currency_code                           AS to_currency,
       f.currency_code || '/' || t.currency_code AS pair,
       CASE
           WHEN f.currency_code = t.currency_code THEN CAST(1 AS DECIMAL(38,10))
           WHEN f.currency_code = '$pivot'        THEN CAST(t.units_per_pivot AS DECIMAL(38,10))
           ELSE CAST(t.units_per_pivot / f.units_per_pivot AS DECIMAL(38,10))
       END AS rate,
       CASE
           WHEN f.currency_code = t.currency_code THEN 'IDENTITY'
           WHEN f.currency_code = '$pivot'        THEN 'PUBLISHED'
           WHEN t.currency_code = '$pivot'        THEN 'INVERTED'
           ELSE 'CROSS'
       END AS rate_origin
FROM core.rate_per_pivot f
JOIN core.rate_per_pivot t ON t.rate_date = f.rate_date;

COMMENT ON VIEW mart.fx_rate_published IS 'All currency combinations (including 1:1 identity rows) on each ECB publication date. Use for analytics on published days only.';
COMMENT ON COLUMN mart.fx_rate_published.rate_date IS 'ECB publication date.';
COMMENT ON COLUMN mart.fx_rate_published.from_currency IS 'Currency converted from.';
COMMENT ON COLUMN mart.fx_rate_published.to_currency IS 'Currency converted to.';
COMMENT ON COLUMN mart.fx_rate_published.pair IS 'from_currency/to_currency, for display.';
COMMENT ON COLUMN mart.fx_rate_published.rate IS 'Units of to_currency per 1 unit of from_currency: amount_to = amount_from * rate.';
COMMENT ON COLUMN mart.fx_rate_published.rate_origin IS 'PUBLISHED (as published), INVERTED (1 / published), CROSS (via EUR) or IDENTITY (same currency, 1).';

-- ------------------------------------------------------------------------------------------------
-- mart.fx_rate_daily: the join target for transactional data. Every calendar day, every combination.
-- Weekends and TARGET holidays carry the last published rate, which is final: no rate will ever be
-- published for those days. The view ends on the day before the next business day after the latest
-- publication, so it never guesses a rate the ECB has not published yet.
-- ------------------------------------------------------------------------------------------------
CREATE OR REPLACE VIEW mart.fx_rate_daily AS
WITH bounds AS (
    SELECT min(rate_date) AS first_date, max(rate_date) AS last_date
    FROM core.fact_fx_rate
    WHERE source_code = '$source_code' AND from_currency = '$pivot'
),
horizon AS (
    SELECT b.first_date,
           (SELECT min(d.date) FROM core.dim_date d
             WHERE d.is_target_business_day AND d.date > b.last_date) - 1 AS fill_until
    FROM bounds b
),
spine AS (
    SELECT d.date AS calendar_date, d.is_target_business_day
    FROM core.dim_date d
    CROSS JOIN horizon h
    WHERE d.date BETWEEN h.first_date AND h.fill_until
),
filled AS (
    SELECT s.calendar_date, s.is_target_business_day, c.currency_code,
           r.rate_date AS source_rate_date, r.units_per_pivot
    FROM spine s
    CROSS JOIN core.dim_currency c
    ASOF LEFT JOIN core.rate_per_pivot r
      ON r.currency_code = c.currency_code AND s.calendar_date >= r.rate_date
)
SELECT f.calendar_date,
       f.currency_code                           AS from_currency,
       t.currency_code                           AS to_currency,
       f.currency_code || '/' || t.currency_code AS pair,
       CASE
           WHEN f.currency_code = t.currency_code THEN CAST(1 AS DECIMAL(38,10))
           WHEN f.currency_code = '$pivot'        THEN CAST(t.units_per_pivot AS DECIMAL(38,10))
           ELSE CAST(t.units_per_pivot / f.units_per_pivot AS DECIMAL(38,10))
       END AS rate,
       CASE
           WHEN f.currency_code = t.currency_code THEN 'IDENTITY'
           WHEN f.currency_code = '$pivot'        THEN 'PUBLISHED'
           WHEN t.currency_code = '$pivot'        THEN 'INVERTED'
           ELSE 'CROSS'
       END AS rate_origin,
       least(f.source_rate_date, t.source_rate_date)                            AS source_rate_date,
       CAST(f.calendar_date - least(f.source_rate_date, t.source_rate_date) AS INTEGER) AS days_carried,
       f.calendar_date <> least(f.source_rate_date, t.source_rate_date)          AS is_carried_forward,
       f.is_target_business_day
FROM filled f
JOIN filled t ON t.calendar_date = f.calendar_date
WHERE f.units_per_pivot IS NOT NULL AND t.units_per_pivot IS NOT NULL;

COMMENT ON VIEW mart.fx_rate_daily IS 'Join target for any dated amount: every calendar day and every currency combination (including 1:1). Weekends and holidays carry the last published rate.';
COMMENT ON COLUMN mart.fx_rate_daily.calendar_date IS 'Calendar date, every day between the first rate and the last day whose rate is final.';
COMMENT ON COLUMN mart.fx_rate_daily.from_currency IS 'Currency converted from.';
COMMENT ON COLUMN mart.fx_rate_daily.to_currency IS 'Currency converted to.';
COMMENT ON COLUMN mart.fx_rate_daily.pair IS 'from_currency/to_currency, for display.';
COMMENT ON COLUMN mart.fx_rate_daily.rate IS 'Units of to_currency per 1 unit of from_currency: amount_to = amount_from * rate.';
COMMENT ON COLUMN mart.fx_rate_daily.rate_origin IS 'PUBLISHED, INVERTED, CROSS (via EUR) or IDENTITY.';
COMMENT ON COLUMN mart.fx_rate_daily.source_rate_date IS 'Publication date of the rate used.';
COMMENT ON COLUMN mart.fx_rate_daily.days_carried IS 'Days between calendar_date and source_rate_date; 0 on publication days.';
COMMENT ON COLUMN mart.fx_rate_daily.is_carried_forward IS 'True when the rate comes from an earlier publication date.';
COMMENT ON COLUMN mart.fx_rate_daily.is_target_business_day IS 'True on TARGET business days. A carried rate on a business day means the publication is missing.';

-- ------------------------------------------------------------------------------------------------
-- Period views. avg_rate is the mean of the daily rates of the pair on publication days, the usual
-- definition of a period average rate (and the ECB's own). It is computed per pair because
-- avg(B/A) differs from avg(B)/avg(A): never divide two averages to get a cross average.
-- ------------------------------------------------------------------------------------------------
CREATE OR REPLACE VIEW mart.fx_rate_monthly AS
WITH business_days AS (
    SELECT year, month, count(*) FILTER (WHERE is_target_business_day) AS business_days
    FROM core.dim_date
    GROUP BY year, month
),
periods AS (
    SELECT d.year, d.month, d.month_start,
           p.from_currency, p.to_currency, p.pair, p.rate_origin,
           avg(p.rate)                  AS avg_rate,
           arg_min(p.rate, p.rate_date) AS opening_rate,
           arg_max(p.rate, p.rate_date) AS closing_rate,
           min(p.rate)                  AS low_rate,
           max(p.rate)                  AS high_rate,
           max(p.rate_date)             AS closing_rate_date,
           count(*)                     AS n_rates
    FROM mart.fx_rate_published p
    JOIN core.dim_date d ON d.date = p.rate_date
    GROUP BY ALL
)
SELECT p.year, p.month, p.month_start, p.from_currency, p.to_currency, p.pair, p.rate_origin,
       CAST(p.avg_rate AS DECIMAL(38,10)) AS avg_rate,
       p.opening_rate, p.closing_rate, p.low_rate, p.high_rate, p.closing_rate_date,
       p.n_rates, b.business_days,
       p.n_rates = b.business_days        AS is_complete,
       round(100 * (p.closing_rate / lag(p.closing_rate) OVER by_month - 1), 4) AS closing_change_pct
FROM periods p
JOIN business_days b ON b.year = p.year AND b.month = p.month
WINDOW by_month AS (PARTITION BY p.from_currency, p.to_currency ORDER BY p.month_start);

COMMENT ON VIEW mart.fx_rate_monthly IS 'Monthly rates per currency combination: average (typical for income and expenses) and month-end closing (typical for balance sheet items).';
COMMENT ON COLUMN mart.fx_rate_monthly.year IS 'Calendar year.';
COMMENT ON COLUMN mart.fx_rate_monthly.month IS 'Calendar month, 1 to 12.';
COMMENT ON COLUMN mart.fx_rate_monthly.month_start IS 'First day of the month (join key for monthly data).';
COMMENT ON COLUMN mart.fx_rate_monthly.from_currency IS 'Currency converted from.';
COMMENT ON COLUMN mart.fx_rate_monthly.to_currency IS 'Currency converted to.';
COMMENT ON COLUMN mart.fx_rate_monthly.pair IS 'from_currency/to_currency, for display.';
COMMENT ON COLUMN mart.fx_rate_monthly.rate_origin IS 'PUBLISHED, INVERTED, CROSS (via EUR) or IDENTITY.';
COMMENT ON COLUMN mart.fx_rate_monthly.avg_rate IS 'Mean of the daily rates on the month''s publication days.';
COMMENT ON COLUMN mart.fx_rate_monthly.opening_rate IS 'Rate on the first publication day of the month.';
COMMENT ON COLUMN mart.fx_rate_monthly.closing_rate IS 'Rate on the last publication day of the month.';
COMMENT ON COLUMN mart.fx_rate_monthly.low_rate IS 'Lowest daily rate in the month.';
COMMENT ON COLUMN mart.fx_rate_monthly.high_rate IS 'Highest daily rate in the month.';
COMMENT ON COLUMN mart.fx_rate_monthly.closing_rate_date IS 'Date of the closing rate.';
COMMENT ON COLUMN mart.fx_rate_monthly.n_rates IS 'Publication days with a rate in the month.';
COMMENT ON COLUMN mart.fx_rate_monthly.business_days IS 'TARGET business days in the month.';
COMMENT ON COLUMN mart.fx_rate_monthly.is_complete IS 'True when every business day of the month has a rate (false for the running month).';
COMMENT ON COLUMN mart.fx_rate_monthly.closing_change_pct IS 'Change of the closing rate against the previous month, in percent.';

CREATE OR REPLACE VIEW mart.fx_rate_yearly AS
WITH business_days AS (
    SELECT year, count(*) FILTER (WHERE is_target_business_day) AS business_days
    FROM core.dim_date
    GROUP BY year
),
periods AS (
    SELECT d.year,
           p.from_currency, p.to_currency, p.pair, p.rate_origin,
           avg(p.rate)                  AS avg_rate,
           arg_min(p.rate, p.rate_date) AS opening_rate,
           arg_max(p.rate, p.rate_date) AS closing_rate,
           min(p.rate)                  AS low_rate,
           max(p.rate)                  AS high_rate,
           max(p.rate_date)             AS closing_rate_date,
           count(*)                     AS n_rates
    FROM mart.fx_rate_published p
    JOIN core.dim_date d ON d.date = p.rate_date
    GROUP BY ALL
)
SELECT p.year, p.from_currency, p.to_currency, p.pair, p.rate_origin,
       CAST(p.avg_rate AS DECIMAL(38,10)) AS avg_rate,
       p.opening_rate, p.closing_rate, p.low_rate, p.high_rate, p.closing_rate_date,
       p.n_rates, b.business_days,
       p.n_rates = b.business_days        AS is_complete,
       round(100 * (p.closing_rate / lag(p.closing_rate) OVER by_year - 1), 4) AS closing_change_pct
FROM periods p
JOIN business_days b ON b.year = p.year
WINDOW by_year AS (PARTITION BY p.from_currency, p.to_currency ORDER BY p.year);

COMMENT ON VIEW mart.fx_rate_yearly IS 'Yearly rates per currency combination: average, year-end closing and year-over-year change.';
COMMENT ON COLUMN mart.fx_rate_yearly.year IS 'Calendar year.';
COMMENT ON COLUMN mart.fx_rate_yearly.from_currency IS 'Currency converted from.';
COMMENT ON COLUMN mart.fx_rate_yearly.to_currency IS 'Currency converted to.';
COMMENT ON COLUMN mart.fx_rate_yearly.pair IS 'from_currency/to_currency, for display.';
COMMENT ON COLUMN mart.fx_rate_yearly.rate_origin IS 'PUBLISHED, INVERTED, CROSS (via EUR) or IDENTITY.';
COMMENT ON COLUMN mart.fx_rate_yearly.avg_rate IS 'Mean of the daily rates on the year''s publication days.';
COMMENT ON COLUMN mart.fx_rate_yearly.opening_rate IS 'Rate on the first publication day of the year.';
COMMENT ON COLUMN mart.fx_rate_yearly.closing_rate IS 'Rate on the last publication day of the year.';
COMMENT ON COLUMN mart.fx_rate_yearly.low_rate IS 'Lowest daily rate in the year.';
COMMENT ON COLUMN mart.fx_rate_yearly.high_rate IS 'Highest daily rate in the year.';
COMMENT ON COLUMN mart.fx_rate_yearly.closing_rate_date IS 'Date of the closing rate.';
COMMENT ON COLUMN mart.fx_rate_yearly.n_rates IS 'Publication days with a rate in the year.';
COMMENT ON COLUMN mart.fx_rate_yearly.business_days IS 'TARGET business days in the year.';
COMMENT ON COLUMN mart.fx_rate_yearly.is_complete IS 'True when every business day of the year has a rate (false for the running year).';
COMMENT ON COLUMN mart.fx_rate_yearly.closing_change_pct IS 'Change of the year-end closing rate against the previous year, in percent.';
