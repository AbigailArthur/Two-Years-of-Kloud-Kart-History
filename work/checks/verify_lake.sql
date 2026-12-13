-- One check for the whole lake, after any rebuild or maintenance run.
-- 1. Tags on both tables that carry Finance's before/after versions
SELECT 'order_lines' AS table_name, name, type FROM lake.kloudkart.order_lines.refs
UNION ALL
SELECT 'promo_performance', name, type FROM lake.kloudkart.promo_performance.refs;

-- 2. Finance's corrections by time travel (FS2603A)
SELECT 'order_lines before' AS version, sum(discount_ghs) AS value
FROM lake.kloudkart.order_lines VERSION AS OF 'finance-corrections-before'
WHERE promo_code = 'FS2603A' AND channel = 'app'
UNION ALL
SELECT 'order_lines after', sum(discount_ghs)
FROM lake.kloudkart.order_lines VERSION AS OF 'finance-corrections-after'
WHERE promo_code = 'FS2603A' AND channel = 'app'
UNION ALL
SELECT 'promo net revenue before', net_revenue_ghs
FROM lake.kloudkart.promo_performance VERSION AS OF 'finance-corrections-before'
WHERE promo_code = 'FS2603A'
UNION ALL
SELECT 'promo net revenue after', net_revenue_ghs
FROM lake.kloudkart.promo_performance VERSION AS OF 'finance-corrections-after'
WHERE promo_code = 'FS2603A';

-- 3. Quarantine by reason
SELECT source, reason, count(*) AS records
FROM lake.kloudkart.quarantine GROUP BY source, reason ORDER BY source, reason;

-- 4. Baseline depth of the promotion table
SELECT baseline_days, count(*) AS promotions
FROM lake.kloudkart.promo_performance GROUP BY baseline_days ORDER BY baseline_days;

-- 5. Every step of the latest run (run ids sort by start time)
SELECT step, status, rows_in, rows_written, rows_quarantined, left(detail, 160) AS detail
FROM lake.kloudkart.pipeline_runs
WHERE run_id = (SELECT max(run_id) FROM lake.kloudkart.pipeline_runs)
ORDER BY started_at;
-- 6. Finance's reasons on corrected lines (ADR-0006): none may be empty
SELECT correction_reason, count(*) AS corrected_lines
FROM lake.kloudkart.order_lines WHERE corrected_by_finance
GROUP BY correction_reason ORDER BY 2 DESC;

-- 7. Data files by partition layout: spec 0 monthly, spec 1 month and category (ADR-0006)
SELECT 'events' AS table_name, spec_id, count(*) AS data_files
FROM lake.kloudkart.events.files GROUP BY spec_id
UNION ALL
SELECT 'order_lines', spec_id, count(*) FROM lake.kloudkart.order_lines.files GROUP BY spec_id
ORDER BY 1, 2;

-- 8. The day-by-category table sums to the events table (improvement)
SELECT (SELECT sum(events) FROM lake.kloudkart.daily_category) AS events_in_daily_table,
       (SELECT count(*) FROM lake.kloudkart.events) AS events_in_events_table;
