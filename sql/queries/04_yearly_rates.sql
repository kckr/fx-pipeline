-- 4. Yearly aggregation: NOK per 1 unit of every other currency over the last five years, with the change of
--    the year-end rate. closing_change_pct > 0 means the currency gained against NOK.
SELECT year,
       from_currency           AS currency,
       round(avg_rate, 4)      AS avg_nok,
       round(closing_rate, 4)  AS year_end_nok,
       closing_change_pct,
       is_complete             -- false for the running year
FROM mart.fx_rate_yearly
WHERE to_currency = 'NOK'
  AND from_currency <> 'NOK'
  AND year >= (SELECT max(year) FROM mart.fx_rate_yearly) - 4
ORDER BY currency, year;
