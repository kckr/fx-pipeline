-- 3. Monthly aggregation for EUR/NOK, latest 12 months: average rate (income and expenses) next to the
--    month-end closing rate (balance sheet), with the monthly change and whether the month is complete.
SELECT strftime(month_start, '%Y-%m')  AS month,
       round(avg_rate, 4)              AS avg_rate,
       round(low_rate, 4)              AS low_rate,
       round(high_rate, 4)             AS high_rate,
       round(closing_rate, 4)          AS closing_rate,
       closing_rate_date,
       closing_change_pct,
       n_rates,
       is_complete
FROM mart.fx_rate_monthly
WHERE pair = 'EUR/NOK'
ORDER BY month_start DESC
LIMIT 12;
