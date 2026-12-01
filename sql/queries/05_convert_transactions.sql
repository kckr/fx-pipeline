-- 5. Joining another dataset: convert collections booked in local currency to NOK.
--    A plain INNER JOIN on (date, currency) is enough, because mart.fx_rate_daily has every calendar day
--    (weekends and TARGET holidays included) and 1:1 identity rows for amounts already in NOK.
--    The same join against a business-day-only rate table would silently drop rows 2, 3, 6 and 7.
WITH collections (collection_id, booking_date, country, currency, amount) AS (
    VALUES (1, DATE '2024-03-15', 'Sweden',  'SEK', 1500000.00),
           (2, DATE '2024-03-16', 'Poland',  'PLN',  820000.00),   -- Saturday
           (3, DATE '2024-03-29', 'Finland', 'EUR',  250000.00),   -- Good Friday, TARGET closed
           (4, DATE '2024-04-02', 'Czechia', 'CZK', 9500000.00),
           (5, DATE '2024-03-18', 'Norway',  'NOK',  400000.00),   -- already in NOK
           (6, DATE '2024-03-31', 'Romania', 'RON', 1200000.00),   -- Easter Sunday
           (7, DATE '2024-04-01', 'Denmark', 'DKK',  640000.00)    -- Easter Monday, TARGET closed
)
SELECT c.collection_id,
       c.booking_date,
       c.country,
       c.currency,
       c.amount,
       r.rate                     AS rate_to_nok,
       round(c.amount * r.rate, 2) AS amount_nok,
       r.rate_origin,
       r.source_rate_date
FROM collections c
JOIN mart.fx_rate_daily r
  ON r.calendar_date = c.booking_date
 AND r.from_currency = c.currency
 AND r.to_currency   = 'NOK'
ORDER BY c.collection_id;
