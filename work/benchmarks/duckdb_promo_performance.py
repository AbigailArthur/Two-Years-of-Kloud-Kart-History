"""The single-machine alternative: promotion performance in DuckDB, straight from the raw exports.

It applies the same rules as the Spark pipeline (data_findings.md, ADR-0001 and
ADR-0003) and produces the same figures as lake.kloudkart.promo_performance
after Finance's corrections, so the two can be compared row by row:

- events: one row per event_id, first arrival kept; one event vocabulary
- order lines: app orders recorded one hour late are corrected; latest export wins
- Finance's corrections: malformed, duplicate, conflicting, unmatched and
  out-of-range rows are left out; the rest set the discount
- promotions: window vs the median of the same clock window 1 to 4 weeks either
  side, skipping promotion days, the cut-over weekend and days outside the history

Every source is read with explicit columns and types, one column layout at a
time (no schema inference or merging). DuckDB streams through the files and
spills to disk when its memory limit is reached, instead of loading everything
at once as the Pandas script does. Its working tables live in a database file
(--database), not in memory: with an in-memory database the cleaned events
alone outgrew the 2 GB container (runtime_report.md, section 3).

Several dataset folders can be read as one history (--data a b): order and
event ids restart at 1 in every generated dataset, so each folder's ids get a
prefix (d1-, d2-, ...) and cannot collide. This is how the 3x volume test reads
history (1x) and history_x2 (2x) together; with one folder nothing is prefixed.

Run by benchmarks/laptop_probe.sh (tool "duckdb"), which measures it.
"""

from __future__ import annotations

import argparse
import time
from pathlib import Path

import duckdb

HISTORY_START = "2024-10-01"
HISTORY_END = "2026-09-30"
CUTOVER_FIRST_DAY = "2025-07-12"
CUTOVER_END = "2025-07-14"
WEEKS_EACH_SIDE = 4

EVENT_TYPES = ("('page_view','view'), ('view','view'), ('cart_add','cart_add'), "
               "('add_to_cart','cart_add'), ('search','search'), ('wishlist','wishlist'), "
               "('purchase','purchase')")


def files_by_customer_type(con: duckdb.DuckDBPyConnection, orders_glob: str) -> dict[str, list[str]]:
    """Order export files grouped by the footer type of customer_id (the two layouts)."""
    rows = con.execute("SELECT file_name, type FROM parquet_schema(?) WHERE name = 'customer_id'",
                       [orders_glob]).fetchall()
    groups: dict[str, list[str]] = {}
    for file_name, column_type in rows:
        groups.setdefault(column_type, []).append(file_name)
    unknown = set(groups) - {"INT64", "BYTE_ARRAY"}
    if unknown:
        raise SystemExit(f"SCHEMA CONTRACT FAILED: unknown customer_id types {unknown}")
    return groups


def run(con: duckdb.DuckDBPyConnection, script: str) -> None:
    """Run SQL statements one at a time, printing how long each took.

    The log then shows which step ran out of memory or took the time.
    """
    for statement in (part.strip() for part in script.split(";")):
        lines = [line.strip() for line in statement.splitlines()
                 if line.strip() and not line.strip().startswith("--")]
        if not lines:
            continue
        started = time.time()
        con.execute(statement)
        print(f"{time.time() - started:8.1f} s  {' '.join(lines)[:70]}", flush=True)


def sql_list(paths: list[str]) -> str:
    return "[" + ", ".join("'" + p.replace("'", "''") + "'" for p in sorted(paths)) + "]"


def build(con: duckdb.DuckDBPyConnection, datasets: list[Path]) -> None:
    data = datasets[0]   # products and the promotion calendar are the same in every dataset
    prefixes = [f"d{n}-" if len(datasets) > 1 else "" for n in range(1, len(datasets) + 1)]
    order_reads, event_reads, correction_reads = [], [], []
    for folder, prefix in zip(datasets, prefixes):
        order_reads += _order_reads(con, folder, prefix)
        event_reads.append(_event_reads(folder, prefix))
        correction_reads.append(f"""
            SELECT '{prefix}' || order_id AS order_id, line_no, correct_discount_ghs,
                   reason, raised_on
            FROM read_csv('{folder}/corrections/finance_corrections.csv', header = true,
                          columns = {{'order_id': 'VARCHAR', 'line_no': 'INTEGER',
                                     'correct_discount_ghs': 'DECIMAL(12,2)',
                                     'reason': 'VARCHAR', 'raised_on': 'DATE'}},
                          dateformat = '%Y-%m-%d', ignore_errors = true)""")
    _build(con, data, order_reads, event_reads, correction_reads)


def _order_reads(con: duckdb.DuckDBPyConnection, data: Path, prefix: str) -> list[str]:
    order_files = files_by_customer_type(con, str(data / "orders/*/*.parquet"))
    order_reads = []
    for column_type, files in sorted(order_files.items()):
        customer = "customer_id::VARCHAR"
        order_reads.append(f"""
            SELECT '{prefix}' || order_id::VARCHAR AS order_id, line_no::INTEGER AS line_no,
                   {customer} AS customer_id, product_id::INTEGER AS product_id,
                   quantity::INTEGER AS quantity, unit_price_ghs::DECIMAL(12,2) AS unit_price_ghs,
                   discount_ghs::DECIMAL(12,2) AS discount_ghs, promo_code::VARCHAR AS promo_code,
                   order_ts::TIMESTAMP AS order_ts, channel::VARCHAR AS channel,
                   status::VARCHAR AS status, exported_at::TIMESTAMP AS exported_at,
                   regexp_extract(filename, 'export_date=(\\d{{4}}-\\d{{2}}-\\d{{2}})', 1)::DATE
                       AS export_date
            FROM read_parquet({sql_list(files)}, filename = true, hive_partitioning = false)""")
    return order_reads


def _event_reads(data: Path, prefix: str) -> str:
    return f"""
        SELECT '{prefix}' || event_id::VARCHAR AS event_id, product_id::INTEGER AS product_id,
               event_type::VARCHAR AS event_type, event_ts::TIMESTAMP AS event_ts,
               '{prefix}' || order_id::VARCHAR AS order_id, filename AS source_file,
               regexp_extract(filename, '/clickstream/(.+)/[^/]+$', 1) AS arrival_partition
        FROM read_parquet('{data}/clickstream/year=*/month=*/*.parquet',
                          filename = true, hive_partitioning = false)
        UNION ALL
        SELECT '{prefix}' || event_id::VARCHAR, product_id::INTEGER, event_type::VARCHAR,
               timezone('UTC', event_ts::TIMESTAMPTZ), '{prefix}' || order_id::VARCHAR, filename,
               regexp_extract(filename, '/clickstream/(.+)/[^/]+$', 1)
        FROM read_parquet('{data}/clickstream/ingest_date=*/*.parquet',
                          filename = true, hive_partitioning = false)"""


def _build(con: duckdb.DuckDBPyConnection, data: Path, order_reads: list[str],
           event_reads: list[str], correction_reads: list[str]) -> None:
    run(con, f"""
        CREATE TABLE products AS
        SELECT product_id::INTEGER AS product_id, category::VARCHAR AS category
        FROM read_parquet('{data}/reference/products.parquet');

        CREATE TABLE vocabulary(raw VARCHAR, canonical VARCHAR);
        INSERT INTO vocabulary VALUES {EVENT_TYPES};

        CREATE VIEW raw_events AS {" UNION ALL ".join(event_reads)};

        -- One row per event_id: only ids seen more than once are ranked (ADR-0003).
        CREATE TABLE repeated_ids AS
        SELECT event_id FROM raw_events GROUP BY event_id HAVING count(*) > 1;

        -- The first arrival of each repeated id, ranked among the repeated rows only.
        -- Both joins below are against stored tables of known size, so DuckDB builds
        -- its lookup from the small side (about 430,000 ids), never the events.
        CREATE TABLE first_copies AS
        SELECT r.* FROM raw_events r SEMI JOIN repeated_ids USING (event_id)
        QUALIFY row_number() OVER (PARTITION BY event_id
                                   ORDER BY arrival_partition, source_file) = 1;

        CREATE TABLE events AS
        WITH unique_rows AS (
            SELECT r.* FROM raw_events r ANTI JOIN repeated_ids USING (event_id)
            UNION ALL
            SELECT * FROM first_copies)
        SELECT v.canonical AS event_type, u.event_ts, u.event_ts::DATE AS event_date,
               CASE WHEN v.canonical = 'purchase' THEN u.order_id END AS order_id,
               p.category
        FROM unique_rows u
        JOIN vocabulary v ON v.raw = u.event_type
        LEFT JOIN products p USING (product_id);
    """)
    unknown = con.execute("""SELECT count(*) FROM raw_events
                             WHERE event_type NOT IN (SELECT raw FROM vocabulary)
                                OR event_type IS NULL""").fetchone()[0]
    if unknown:
        raise SystemExit(f"VALUE CONTRACT FAILED: {unknown} events with an unknown type")

    run(con, f"""
        CREATE VIEW raw_lines AS {" UNION ALL ".join(order_reads)};

        -- App orders recorded one hour late (finding 3), then latest export wins.
        CREATE TABLE order_lines AS
        WITH purchase_times AS (
            SELECT order_id, max(event_ts) AS purchase_event_ts FROM events
            WHERE event_type = 'purchase' AND order_id IS NOT NULL GROUP BY order_id),
        timed AS (
            SELECT l.*, coalesce(l.channel = 'app'
                        AND epoch(l.order_ts) - epoch(t.purchase_event_ts) BETWEEN 3000 AND 4200,
                        false) AS shifted
            FROM raw_lines l LEFT JOIN purchase_times t USING (order_id))
        SELECT order_id, line_no, quantity, unit_price_ghs, discount_ghs, status, p.category,
               CASE WHEN shifted THEN order_ts - INTERVAL 1 HOUR ELSE order_ts END AS order_ts
        FROM timed LEFT JOIN products p USING (product_id)
        QUALIFY row_number() OVER (PARTITION BY order_id, line_no
                                   ORDER BY export_date DESC, exported_at DESC) = 1;

        -- Finance's corrections (ADR-0003): malformed lines are skipped by the reader.
        CREATE TABLE corrections AS
        WITH listed AS (
            SELECT DISTINCT order_id, line_no, correct_discount_ghs, reason, raised_on
            FROM ({" UNION ALL ".join(correction_reads)})),
        single AS (
            SELECT * FROM listed
            QUALIFY count(DISTINCT correct_discount_ghs) OVER (PARTITION BY order_id, line_no) = 1)
        SELECT s.order_id, s.line_no, s.correct_discount_ghs
        FROM single s JOIN order_lines o USING (order_id, line_no)
        WHERE s.correct_discount_ghs BETWEEN 0 AND o.quantity * o.unit_price_ghs;

        UPDATE order_lines o SET discount_ghs = c.correct_discount_ghs
        FROM corrections c WHERE o.order_id = c.order_id AND o.line_no = c.line_no;
    """)

    run(con, f"""
        CREATE TABLE promotions AS
        SELECT promo_code, promo_name, category, discount_pct,
               strptime(starts_at_local, '%Y-%m-%d %H:%M') AS starts_at,
               strptime(ends_at_local, '%Y-%m-%d %H:%M') AS ends_at
        FROM read_csv('{data}/reference/promotions.csv', header = true,
                      columns = {{'promo_code': 'VARCHAR', 'promo_name': 'VARCHAR',
                                 'category': 'VARCHAR', 'hero_product_id': 'INTEGER',
                                 'discount_pct': 'INTEGER', 'starts_at_local': 'VARCHAR',
                                 'ends_at_local': 'VARCHAR'}});

        -- Offset 0 is the promotion, the others are candidate baseline windows.
        CREATE TABLE windows AS
        WITH candidates AS (
            SELECT promo_code, category, offset_days,
                   starts_at + to_days(offset_days) AS window_start,
                   ends_at + to_days(offset_days) AS window_end
            FROM promotions,
                 unnest(range(-7 * {WEEKS_EACH_SIDE}, 7 * {WEEKS_EACH_SIDE} + 1, 7)) AS r(offset_days)),
        days AS (
            SELECT *, window_start::DATE AS first_day,
                   (window_end - INTERVAL 1 MICROSECOND)::DATE + 1 AS end_day
            FROM candidates)
        SELECT * FROM days d
        WHERE offset_days = 0
           OR (NOT EXISTS (SELECT 1 FROM promotions p
                           WHERE p.starts_at < d.end_day::TIMESTAMP
                             AND p.ends_at > d.first_day::TIMESTAMP)
               AND NOT (d.first_day < DATE '{CUTOVER_END}' AND d.end_day > DATE '{CUTOVER_FIRST_DAY}')
               AND d.first_day >= DATE '{HISTORY_START}'
               AND d.end_day <= DATE '{HISTORY_END}' + 1);

        CREATE TABLE window_days AS
        SELECT promo_code, offset_days, category AS w_category, window_start, window_end,
               unnest(range(first_day, end_day, INTERVAL 1 DAY))::DATE AS day
        FROM windows;

        CREATE TABLE measured AS
        WITH event_measures AS (
            SELECT w.promo_code, w.offset_days,
                   count(*) FILTER (WHERE e.event_type = 'view') AS views,
                   count(*) FILTER (WHERE e.event_type = 'cart_add') AS cart_adds,
                   count(*) FILTER (WHERE e.event_type = 'purchase') AS purchases
            FROM events e JOIN window_days w ON e.event_date = w.day
            WHERE e.event_ts >= w.window_start AND e.event_ts < w.window_end
              AND (w.w_category = 'ALL' OR w.w_category = e.category)
            GROUP BY ALL),
        order_measures AS (
            SELECT w.promo_code, w.offset_days,
                   count(DISTINCT o.order_id) FILTER (WHERE o.status <> 'cancelled') AS orders,
                   coalesce(sum(o.quantity * o.unit_price_ghs - o.discount_ghs)
                            FILTER (WHERE o.status <> 'cancelled'), 0)::DECIMAL(14,2)
                       AS gross_revenue_ghs,
                   coalesce(sum(o.quantity * o.unit_price_ghs - o.discount_ghs)
                            FILTER (WHERE o.status NOT IN ('cancelled', 'returned')), 0)::DECIMAL(14,2)
                       AS net_revenue_ghs,
                   coalesce(sum(o.quantity * o.unit_price_ghs - o.discount_ghs)
                            FILTER (WHERE o.status = 'pending'), 0)::DECIMAL(14,2)
                       AS pending_revenue_ghs,
                   coalesce(sum(o.discount_ghs) FILTER (WHERE o.status <> 'cancelled'), 0)::DECIMAL(14,2)
                       AS discount_given_ghs
            FROM order_lines o JOIN window_days w ON o.order_ts::DATE = w.day
            WHERE o.order_ts >= w.window_start AND o.order_ts < w.window_end
              AND (w.w_category = 'ALL' OR w.w_category = o.category)
            GROUP BY ALL)
        SELECT w.promo_code, w.offset_days, w.first_day,
               coalesce(views, 0) AS views, coalesce(cart_adds, 0) AS cart_adds,
               coalesce(purchases, 0) AS purchases, coalesce(orders, 0) AS orders,
               coalesce(gross_revenue_ghs, 0) AS gross_revenue_ghs,
               coalesce(net_revenue_ghs, 0) AS net_revenue_ghs,
               coalesce(pending_revenue_ghs, 0) AS pending_revenue_ghs,
               coalesce(discount_given_ghs, 0) AS discount_given_ghs
        FROM windows w
        LEFT JOIN event_measures USING (promo_code, offset_days)
        LEFT JOIN order_measures USING (promo_code, offset_days);
    """)


RESULT = """
WITH promo AS (SELECT * FROM measured WHERE offset_days = 0),
baseline AS (
    SELECT promo_code, count(*) AS baseline_days,
           median(views) AS views_baseline, median(cart_adds) AS cart_adds_baseline,
           median(purchases) AS purchases_baseline, median(orders) AS orders_baseline,
           round(median(gross_revenue_ghs::DECIMAL(16,4)), 2)::DECIMAL(14,2) AS gross_revenue_ghs_baseline,
           round(median(net_revenue_ghs::DECIMAL(16,4)), 2)::DECIMAL(14,2) AS net_revenue_ghs_baseline
    FROM measured WHERE offset_days <> 0 GROUP BY promo_code)
SELECT p.promo_code, w.views, b.views_baseline, w.cart_adds, b.cart_adds_baseline,
       w.purchases, b.purchases_baseline, w.orders, b.orders_baseline,
       w.gross_revenue_ghs, b.gross_revenue_ghs_baseline,
       w.net_revenue_ghs, b.net_revenue_ghs_baseline, w.discount_given_ghs,
       CASE WHEN w.gross_revenue_ghs > 0
            THEN round(w.pending_revenue_ghs::DOUBLE / w.gross_revenue_ghs::DOUBLE, 4) END
           AS pending_revenue_share,
       coalesce(b.baseline_days, 0) AS baseline_days
FROM promotions p
LEFT JOIN promo w USING (promo_code)
LEFT JOIN baseline b USING (promo_code)
ORDER BY p.starts_at
"""


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--data", required=True, type=Path, nargs="+",
                        help="dataset folder; several are read as one history")
    parser.add_argument("--out", required=True, type=Path, help="CSV to write the result to")
    parser.add_argument("--memory-limit", default="1500MB",
                        help="DuckDB memory limit, below the container's 2 GB (default 1500MB)")
    parser.add_argument("--threads", type=int, default=2, help="the container's CPUs")
    parser.add_argument("--database", type=Path, default=Path("/tmp/duckdb_work.duckdb"),
                        help="working database file, replaced on every run")
    args = parser.parse_args()

    started = time.time()
    for leftover in (args.database, args.database.with_name(args.database.name + ".wal")):
        leftover.unlink(missing_ok=True)
    con = duckdb.connect(str(args.database))
    con.execute("SET TimeZone = 'UTC'")
    con.execute(f"SET memory_limit = '{args.memory_limit}'")
    con.execute(f"SET threads = {args.threads}")
    con.execute("SET temp_directory = '/tmp/duckdb_spill'")
    con.execute("SET preserve_insertion_order = false")
    build(con, args.data)
    args.out.parent.mkdir(parents=True, exist_ok=True)
    con.execute(f"COPY ({RESULT}) TO '{args.out}' (HEADER, DELIMITER ',')")
    rows = con.execute(f"SELECT count(*) FROM ({RESULT})").fetchone()[0]
    print(f"duckdb {duckdb.__version__}: {rows} promotions written to {args.out} "
          f"in {time.time() - started:.1f} s")


if __name__ == "__main__":
    main()
