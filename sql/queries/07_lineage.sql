-- 7. Lineage: where did the EUR/NOK rate for 29 December 2023 come from?
--    Every stored rate carries the run that wrote it; the run records the exact request, the raw file kept
--    on disk and its SHA-256, so the number can be traced back to the bytes the ECB sent.
SELECT f.rate_date,
       f.from_currency || '/' || f.to_currency AS pair,
       f.rate,
       f.obs_status,
       f.run_id,
       r.status,
       r.mode,
       r.raw_file,
       substr(r.raw_sha256, 1, 16)            AS raw_sha256_prefix,
       r.started_at,
       (SELECT count(*) FROM ops.dq_result q WHERE q.run_id = r.run_id AND q.passed)  AS checks_passed,
       (SELECT count(*) FROM ops.dq_result q WHERE q.run_id = r.run_id)               AS checks_run,
       (SELECT count(*) FROM ops.rate_restatement x
         WHERE x.rate_date = f.rate_date AND x.to_currency = f.to_currency)           AS times_restated
FROM core.fact_fx_rate f
JOIN ops.load_run r ON r.run_id = f.run_id
WHERE f.rate_date = DATE '2023-12-29'
  AND f.from_currency = 'EUR'
  AND f.to_currency = 'NOK';
