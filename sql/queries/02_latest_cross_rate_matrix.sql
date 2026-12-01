-- 2. Every cross rate on the latest publication day as a 7 x 7 matrix.
--    Read across: 1 unit of the row currency = x units of the column currency.
PIVOT (
    SELECT from_currency, to_currency, round(rate, 6) AS rate
    FROM mart.fx_rate_published
    WHERE rate_date = (SELECT max(rate_date) FROM mart.fx_rate_published)
)
ON to_currency
USING first(rate)
GROUP BY from_currency
ORDER BY from_currency;
