"""Table maintenance: compact small files, expire old snapshots, remove orphan files.

Why each step is needed is recorded in decisions/0002-curated-table-layout.md:

- compact      Each run adds files; reprocessed months and small appends (run
               log, quarantine) leave many small ones. Rewriting them into
               ~128 MB files, sorted by time for the big tables, keeps reads
               fast. The rows do not change: this is checked.
- expire       Every commit keeps the old files for time travel. Snapshots
               older than the retention period are dropped, but always at
               least the last few, and never one that a tag points to, so
               Finance's before/after tags survive maintenance.
- orphans      Files no snapshot refers to (left by failed or killed writes)
               are deleted, but only when older than a safety margin, so a
               write still in progress is never touched. After a killed run,
               with nothing else running, the runbook shortens the margin to
               clean up at once (runbooks/recovery.md).

Run it when no rebuild is running: a rebuild that commits while maintenance
rewrites the same table makes one of them fail and retry.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

from pyspark.sql import SparkSession

from kloudkart import tables

KEEP_DAYS = 7               # time travel and rollback window for ordinary snapshots
KEEP_LAST = 5               # never fewer snapshots than this, however old
ORPHAN_MARGIN_HOURS = 72    # Iceberg's own default (3 days); protects writes in progress

# Big tables are rewritten sorted by time, matching their write order (ADR-0002).
SORT_ORDER = {tables.EVENTS: "event_ts", tables.ORDER_LINES: "order_ts"}


def _short(table: str) -> str:
    """'lake.kloudkart.events' -> 'kloudkart.events', as the procedures expect."""
    return table.split(".", 1)[1]


def _call(spark: SparkSession, procedure: str, arguments: str) -> dict:
    row = spark.sql(f"CALL {tables.CATALOG}.system.{procedure}({arguments})").first()
    return row.asDict() if row is not None else {}


def table_state(spark: SparkSession, table: str) -> dict:
    """Rows, data files, snapshots and named refs, read from metadata only.

    Every table is copy-on-write (ADR-0002), so there are no delete files and
    the data files' record counts are the table's exact row count: no scan.
    """
    files = spark.sql(f"SELECT count(*) AS files, coalesce(sum(record_count), 0) AS rows "
                      f"FROM {table}.files").first()
    snapshots = spark.sql(f"SELECT count(*) AS n FROM {table}.snapshots").first()["n"]
    refs = sorted(r["name"] for r in spark.sql(f"SELECT name FROM {table}.refs").collect())
    return {"rows": files["rows"], "files": files["files"], "snapshots": snapshots, "refs": refs}


def compact(spark: SparkSession, table: str) -> dict:
    arguments = f"table => '{_short(table)}'"
    if table in SORT_ORDER:
        arguments += f", strategy => 'sort', sort_order => '{SORT_ORDER[table]}'"
    return _call(spark, "rewrite_data_files", arguments)


def expire(spark: SparkSession, table: str, now: datetime, keep_days: int = KEEP_DAYS) -> dict:
    cutoff = (now - timedelta(days=keep_days)).strftime("%Y-%m-%d %H:%M:%S")
    return _call(spark, "expire_snapshots",
                 f"table => '{_short(table)}', older_than => TIMESTAMP '{cutoff}', "
                 f"retain_last => {KEEP_LAST}")


def remove_orphans(spark: SparkSession, table: str, now: datetime, dry_run: bool,
                   margin_hours: int = ORPHAN_MARGIN_HOURS) -> int:
    """Delete (or with dry_run only count) files no snapshot refers to."""
    cutoff = now - timedelta(hours=margin_hours)
    if margin_hours >= 24:
        rows = spark.sql(f"CALL {tables.CATALOG}.system.remove_orphan_files("
                         f"table => '{_short(table)}', "
                         f"older_than => TIMESTAMP '{cutoff:%Y-%m-%d %H:%M:%S}', "
                         f"dry_run => {'true' if dry_run else 'false'})").collect()
        return len(rows)
    # Iceberg's SQL procedure refuses margins under 24 hours, because a job
    # writing at the same time could lose its new files. Its action API takes
    # any margin; the runbook uses it only when no other job is running.
    if dry_run:
        raise ValueError("a dry run needs --orphan-hours 24 or more (Iceberg's safety limit)")
    jvm = spark._jvm
    iceberg_table = jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable(
        spark._jsparkSession, table)
    millis = int(cutoff.replace(tzinfo=timezone.utc).timestamp() * 1000)
    result = (jvm.org.apache.iceberg.spark.actions.SparkActions.get(spark._jsparkSession)
              .deleteOrphanFiles(iceberg_table).olderThan(millis).execute())
    return len(list(result.orphanFileLocations()))


def utc_now() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)
