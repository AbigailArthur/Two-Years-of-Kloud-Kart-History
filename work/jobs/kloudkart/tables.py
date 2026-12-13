"""The curated Iceberg tables: definitions and the ways the pipeline writes them.

Table layout and its reasons are recorded in decisions/0002-curated-table-layout.md.
Tables are created only if they do not exist yet, so a rebuild replaces data
but keeps each table, and with it the snapshot history used for time travel,
rollback and audit.
"""

from __future__ import annotations

import os
from datetime import date

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

CATALOG = "lake"
# A volume test (e.g. the 2x dataset) sets KK_NAMESPACE=kloudkart_x2 so it writes
# its own tables and never over the real history in lake.kloudkart.
NAMESPACE = f"{CATALOG}.{os.environ.get('KK_NAMESPACE', 'kloudkart')}"

EVENTS = f"{NAMESPACE}.events"
ORDER_LINES = f"{NAMESPACE}.order_lines"
PRODUCTS = f"{NAMESPACE}.products"
PROMOTIONS = f"{NAMESPACE}.promotions"
PROMO_PERFORMANCE = f"{NAMESPACE}.promo_performance"
QUARANTINE = f"{NAMESPACE}.quarantine"
PIPELINE_RUNS = f"{NAMESPACE}.pipeline_runs"
DAILY_CATEGORY = f"{NAMESPACE}.daily_category"

# Rows one writer task sorts (ADR-0005). At 128 MB each task still spilled to
# disk (5.5 GB in total on the full history); 64 MB fits in a task's memory.
WRITER_SHARE_BYTES = 64 * 1024 * 1024

# Write settings shared by every table (ADR-0002).
COMMON_PROPERTIES = {
    "format-version": "2",
    "write.parquet.compression-codec": "zstd",
    "write.target-file-size-bytes": str(128 * 1024 * 1024),
    "write.delete.mode": "copy-on-write",
    "write.update.mode": "copy-on-write",
    "write.merge.mode": "copy-on-write",
}

DEFINITIONS = {
    EVENTS: {
        "columns": """
            event_id STRING, session_id STRING, customer_id BIGINT, product_id INT,
            category STRING, event_type STRING, event_ts TIMESTAMP, event_date DATE,
            price_ghs DECIMAL(12,2), device STRING, city STRING, referrer STRING,
            order_id STRING, app_version STRING, source_platform STRING,
            in_history_period BOOLEAN, source_file STRING""",
        # category was added later (ADR-0006) by partition evolution: files
        # already written keep their monthly layout, new writes add category.
        "partitioned_by": "months(event_ts), category",
        "write_order": "event_ts",
    },
    ORDER_LINES: {
        "columns": """
            order_id STRING, line_no INT, customer_id BIGINT, product_id INT,
            category STRING, quantity INT, unit_price_ghs DECIMAL(12,2),
            discount_ghs DECIMAL(12,2), discount_as_exported DECIMAL(12,2),
            corrected_by_finance BOOLEAN, promo_code STRING, order_ts TIMESTAMP,
            order_date DATE, order_ts_as_exported TIMESTAMP, order_ts_corrected BOOLEAN,
            channel STRING, city STRING, status STRING, exported_at TIMESTAMP,
            export_date DATE, source_file STRING, correction_reason STRING""",
        "partitioned_by": "months(order_ts), category",
        "write_order": "order_ts",
    },
    PRODUCTS: {
        "columns": """
            product_id INT, product_name STRING, category STRING, subcategory STRING,
            brand STRING, list_price_ghs DECIMAL(12,2), launched_on DATE""",
    },
    PROMOTIONS: {
        "columns": """
            promo_code STRING, promo_name STRING, category STRING, hero_product_id INT,
            discount_pct INT, starts_at TIMESTAMP, ends_at TIMESTAMP""",
    },
    PROMO_PERFORMANCE: {
        # One row per promotion, rebuilt whole on every run (ADR-0001).
        "columns": """
            promo_code STRING, promo_name STRING, category STRING, discount_pct INT,
            starts_at TIMESTAMP, ends_at TIMESTAMP, window_hours DOUBLE,
            views BIGINT, views_baseline DOUBLE, views_lift DOUBLE, views_lift_ratio DOUBLE,
            cart_adds BIGINT, cart_adds_baseline DOUBLE, cart_adds_lift DOUBLE,
            cart_adds_lift_ratio DOUBLE,
            purchases BIGINT, purchases_baseline DOUBLE, purchases_lift DOUBLE,
            purchases_lift_ratio DOUBLE,
            orders BIGINT, orders_baseline DOUBLE, orders_lift DOUBLE, orders_lift_ratio DOUBLE,
            gross_revenue_ghs DECIMAL(14,2), gross_revenue_ghs_baseline DECIMAL(14,2),
            gross_revenue_ghs_lift DECIMAL(14,2), gross_revenue_ghs_lift_ratio DOUBLE,
            net_revenue_ghs DECIMAL(14,2), net_revenue_ghs_baseline DECIMAL(14,2),
            net_revenue_ghs_lift DECIMAL(14,2), net_revenue_ghs_lift_ratio DOUBLE,
            discount_given_ghs DECIMAL(14,2), pending_revenue_share DOUBLE,
            view_to_buy DOUBLE, view_to_buy_baseline DOUBLE,
            baseline_days INT, baseline_dates ARRAY<DATE>,
            finance_corrections_applied BOOLEAN, built_by_run STRING""",
    },
    DAILY_CATEGORY: {
        # One row per day and category (kloudkart/daily.py), replaced by month.
        "columns": """
            day DATE, category STRING, events BIGINT, views BIGINT, cart_adds BIGINT,
            purchases BIGINT, searches BIGINT, wishlists BIGINT, order_lines BIGINT,
            orders BIGINT, gross_revenue_ghs DECIMAL(14,2), net_revenue_ghs DECIMAL(14,2),
            pending_revenue_ghs DECIMAL(14,2), discount_given_ghs DECIMAL(14,2),
            built_by_run STRING""",
        "partitioned_by": "months(day)",
    },
    QUARANTINE: {
        "columns": """
            run_id STRING, source STRING, reason STRING, record_key STRING, month DATE,
            source_file STRING, detail STRING, quarantined_at TIMESTAMP""",
    },
    PIPELINE_RUNS: {
        "columns": """
            run_id STRING, command STRING, scope STRING, step STRING, table_name STRING,
            started_at TIMESTAMP, finished_at TIMESTAMP, status STRING, rows_in BIGINT,
            rows_written BIGINT, rows_quarantined BIGINT, snapshot_id BIGINT,
            detail STRING""",
    },
}


def _evolve(spark: SparkSession, table: str, spec: dict) -> None:
    """Bring an existing table up to its definition without rewriting any data.

    A column in the definition but not in the table is added (existing rows
    read it as null); a plain column in partitioned_by that the table is not
    yet partitioned by is added as a partition field (files already written
    keep their layout; new writes use the new one). Both change metadata only.
    """
    existing = set(spark.table(table).columns)
    for field in spark.createDataFrame([], spec["columns"]).schema:
        if field.name not in existing:
            spark.sql(f"ALTER TABLE {table} ADD COLUMN {field.name} "
                      f"{field.dataType.simpleString()}")
    if "partitioned_by" in spec:
        current = spark.table(f"{table}.partitions").schema["partition"].dataType.names
        for name in (p.strip() for p in spec["partitioned_by"].split(",")):
            if "(" not in name and name not in current:
                spark.sql(f"ALTER TABLE {table} ADD PARTITION FIELD {name}")


def ensure_tables(spark: SparkSession) -> None:
    """Create the namespace and any missing table, and evolve existing ones.

    Never drops, replaces or rewrites a table.
    """
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {NAMESPACE}")
    properties = ", ".join(f"'{k}' = '{v}'" for k, v in COMMON_PROPERTIES.items())
    for table, spec in DEFINITIONS.items():
        partition = f"PARTITIONED BY ({spec['partitioned_by']})" if "partitioned_by" in spec else ""
        spark.sql(f"CREATE TABLE IF NOT EXISTS {table} ({spec['columns']}) "
                  f"USING iceberg {partition} TBLPROPERTIES ({properties})")
        _evolve(spark, table, spec)
        if "write_order" in spec:
            _set_write_order(spark, table, spec["write_order"])


def _set_write_order(spark: SparkSession, table: str, write_order: str) -> None:
    """Group rows by partition, sort them by time, and size each writer's share.

    Rows are grouped by month and sorted by time within each file, so a
    time-window query can skip files by their min/max. A month bigger than
    WRITER_SHARE_BYTES is split across several writers, each small enough to
    sort in memory instead of spilling to disk (ADR-0005, runtime_report.md
    section 2). Each statement rewrites table metadata, so it runs only when
    the table does not already have the setting.
    """
    current = {row["key"]: row["value"]
               for row in spark.sql(f"SHOW TBLPROPERTIES {table}").collect()}
    if (current.get("write.distribution-mode") != "hash"
            or write_order not in current.get("sort-order", "")):
        spark.sql(f"ALTER TABLE {table} WRITE DISTRIBUTED BY PARTITION "
                  f"LOCALLY ORDERED BY {write_order}")
    if current.get("write.spark.advisory-partition-size-bytes") != str(WRITER_SHARE_BYTES):
        spark.sql(f"ALTER TABLE {table} SET TBLPROPERTIES "
                  f"('write.spark.advisory-partition-size-bytes' = '{WRITER_SHARE_BYTES}')")


def month_range(month: date) -> tuple[date, date]:
    """First day of the month and first day of the next month."""
    nxt = date(month.year + (month.month == 12), month.month % 12 + 1, 1)
    return month, nxt


def replace_months(frame: DataFrame, table: str, time_column: str,
                   months: list[date] | None) -> None:
    """Replace whole months of a time-partitioned table in one commit.

    months=None replaces the whole table (full rebuild). Otherwise exactly the
    given months are replaced, even when the new data for a month is empty, so
    a reprocessed month can never leave old rows behind. The filter matches
    whole monthly partitions, so Iceberg drops and adds files without
    rewriting any other month.
    """
    if months is None:
        frame.writeTo(table).overwrite(F.lit(True))
        return
    condition = F.lit(False)
    for month in months:
        start, end = month_range(month)
        condition = condition | ((F.col(time_column) >= F.lit(start).cast("timestamp"))
                                 & (F.col(time_column) < F.lit(end).cast("timestamp")))
    frame.writeTo(table).overwrite(condition)


def replace_all(frame: DataFrame, table: str) -> None:
    """Replace every row of a small table in one commit."""
    frame.writeTo(table).overwrite(F.lit(True))


def create_tag(spark: SparkSession, table: str, tag: str, snapshot_id: int) -> None:
    """Point a named tag at a snapshot, so it can be read with VERSION AS OF 'tag'."""
    spark.sql(f"ALTER TABLE {table} CREATE OR REPLACE TAG `{tag}` AS OF VERSION {snapshot_id}")


def replace_quarantine(spark: SparkSession, records: DataFrame, sources: list[str],
                       months: list[date] | None) -> None:
    """Replace the quarantine records of the given sources (and months).

    Quarantine is small and unpartitioned, so the old records are deleted row
    by row and the new ones appended: two commits, recorded in the run log.
    """
    where = "source IN ({})".format(", ".join(f"'{s}'" for s in sources))
    if months is not None:
        where += " AND month IN ({})".format(
            ", ".join(f"DATE '{m.isoformat()}'" for m in months))
    spark.sql(f"DELETE FROM {QUARANTINE} WHERE {where}")
    records.writeTo(QUARANTINE).append()


def latest_snapshot(spark: SparkSession, table: str) -> dict:
    """Id and summary of the table's most recent snapshot (for the run log)."""
    row = spark.sql(f"SELECT snapshot_id, summary FROM {table}.snapshots "
                    "ORDER BY committed_at DESC LIMIT 1").first()
    if row is None:
        return {"snapshot_id": None, "summary": {}}
    return {"snapshot_id": row["snapshot_id"], "summary": dict(row["summary"] or {})}
