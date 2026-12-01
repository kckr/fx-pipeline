-- 1. Lookup by date and currency: what was 1 NOK worth on Saturday 30 December 2023?
--    The ECB does not publish on weekends, so the daily view carries Friday's rate and says so.
SELECT calendar_date,
       pair,
       rate,                 -- units of to_currency per 1 NOK
       rate_origin,          -- PUBLISHED / INVERTED / CROSS (via EUR) / IDENTITY
       source_rate_date,     -- the ECB publication actually used
       days_carried
FROM mart.fx_rate_daily
WHERE calendar_date = DATE '2023-12-30'
  AND from_currency = 'NOK'
ORDER BY to_currency;
