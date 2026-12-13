-- Adwoa's most common question (ADR-0006): views, orders and net revenue per day
-- and category over the last 90 days of the history (3 July to 30 September 2026).
-- Asked twice: from the curated events and order lines, and from daily_category.
-- Both must give the same totals; Spark prints the time each one took.

-- A. From events and order_lines. Filter on event_ts / order_ts, not the date
--    columns: only the time columns let a query skip whole months.
SELECT count(*) AS day_category_rows, sum(views) AS views, sum(orders) AS orders,
       sum(net_revenue_ghs) AS net_revenue_ghs
FROM (
    SELECT coalesce(e.day, o.day) AS day, coalesce(e.category, o.category) AS category,
           coalesce(e.views, 0) AS views, coalesce(o.orders, 0) AS orders,
           coalesce(o.net_revenue_ghs, 0) AS net_revenue_ghs
    FROM (SELECT event_date AS day, category, count_if(event_type = 'view') AS views
          FROM lake.kloudkart.events
          WHERE event_ts >= TIMESTAMP '2026-07-03 00:00:00'
            AND event_ts < TIMESTAMP '2026-10-01 00:00:00'
          GROUP BY 1, 2) e
    FULL JOIN
         (SELECT order_date AS day, category,
                 count(DISTINCT CASE WHEN status <> 'cancelled' THEN order_id END) AS orders,
                 sum(CASE WHEN status NOT IN ('cancelled', 'returned')
                          THEN quantity * unit_price_ghs - discount_ghs END) AS net_revenue_ghs
          FROM lake.kloudkart.order_lines
          WHERE order_ts >= TIMESTAMP '2026-07-03 00:00:00'
            AND order_ts < TIMESTAMP '2026-10-01 00:00:00'
          GROUP BY 1, 2) o
    ON e.day = o.day AND e.category <=> o.category);

-- B. From daily_category: the same question, already cleaned and summed.
SELECT count(*) AS day_category_rows, sum(views) AS views, sum(orders) AS orders,
       sum(net_revenue_ghs) AS net_revenue_ghs
FROM lake.kloudkart.daily_category
WHERE day >= DATE '2026-07-03' AND day < DATE '2026-10-01';