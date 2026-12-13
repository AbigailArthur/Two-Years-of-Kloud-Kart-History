-- Promotion performance: tags, Finance before/after, baseline depth, samples, run log
SELECT name, type, snapshot_id FROM lake.kloudkart.promo_performance.refs;

SELECT finance_corrections_applied, discount_given_ghs, net_revenue_ghs, net_revenue_ghs_lift
FROM lake.kloudkart.promo_performance VERSION AS OF 'finance-corrections-before'
WHERE promo_code = 'FS2603A'
UNION ALL
SELECT finance_corrections_applied, discount_given_ghs, net_revenue_ghs, net_revenue_ghs_lift
FROM lake.kloudkart.promo_performance VERSION AS OF 'finance-corrections-after'
WHERE promo_code = 'FS2603A';

SELECT baseline_days, count(*) AS promotions
FROM lake.kloudkart.promo_performance GROUP BY baseline_days ORDER BY baseline_days;

SELECT promo_code, category, views, views_baseline, orders, orders_baseline,
       net_revenue_ghs, net_revenue_ghs_baseline, net_revenue_ghs_lift_ratio, pending_revenue_share
FROM lake.kloudkart.promo_performance
WHERE promo_code IN ('FS2410A', 'BLACKFRI24', 'BLACKFRI25', 'FS2603A') ORDER BY starts_at;

SELECT started_at, rows_in, rows_written, detail
FROM lake.kloudkart.pipeline_runs WHERE step = 'promo_performance' ORDER BY started_at;