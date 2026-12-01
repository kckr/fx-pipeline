-- 6. Month-end translation into the reporting currency (NOK), December 2023.
--    The usual practice under IAS 21: income and expenses at the period average rate (an approximation of
--    the transaction-date rates), assets and liabilities at the closing rate. The group's accounting policy
--    decides; the warehouse supplies both rates from one source.
WITH entity_figures (entity, currency, line_item, line_type, amount) AS (  -- illustrative figures
    VALUES ('Entity SE', 'SEK', 'Collections',        'income_statement', 48500000.00),
           ('Entity SE', 'SEK', 'Portfolio book value', 'balance_sheet',  612000000.00),
           ('Entity PL', 'PLN', 'Collections',        'income_statement', 21300000.00),
           ('Entity PL', 'PLN', 'Portfolio book value', 'balance_sheet',  305000000.00),
           ('Entity CZ', 'CZK', 'Collections',       'income_statement', 96000000.00),
           ('Entity CZ', 'CZK', 'Portfolio book value', 'balance_sheet', 1150000000.00)
)
SELECT e.entity,
       e.line_item,
       e.currency,
       e.amount,
       CASE e.line_type WHEN 'income_statement' THEN 'month average' ELSE 'month-end closing' END AS rate_used,
       CASE e.line_type WHEN 'income_statement' THEN m.avg_rate ELSE m.closing_rate END         AS rate_to_nok,
       round(e.amount * CASE e.line_type WHEN 'income_statement' THEN m.avg_rate
                                         ELSE m.closing_rate END, 0)                            AS amount_nok
FROM entity_figures e
JOIN mart.fx_rate_monthly m
  ON m.month_start   = DATE '2023-12-01'
 AND m.from_currency = e.currency
 AND m.to_currency   = 'NOK'
ORDER BY e.entity, e.line_type DESC;
