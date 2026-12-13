-- Finance corrections: tags, before/after by time travel, quarantine, run log
SELECT name, type, snapshot_id FROM lake.kloudkart.order_lines.refs;

SELECT 'before' AS version, count(*) AS lines, sum(discount_ghs) AS discount_ghs
FROM lake.kloudkart.order_lines VERSION AS OF 'finance-corrections-before'
WHERE promo_code = 'FS2603A' AND channel = 'app'
UNION ALL
SELECT 'after', count(*), sum(discount_ghs)
FROM lake.kloudkart.order_lines VERSION AS OF 'finance-corrections-after'
WHERE promo_code = 'FS2603A' AND channel = 'app';

SELECT source, reason, count(*) AS records
FROM lake.kloudkart.quarantine GROUP BY source, reason ORDER BY source, reason;

SELECT started_at, rows_in, rows_written, rows_quarantined, detail
FROM lake.kloudkart.pipeline_runs
WHERE step = 'finance_corrections' ORDER BY started_at;