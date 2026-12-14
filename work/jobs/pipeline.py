#!/usr/bin/env python3
"""Kloud Kart history pipeline: the one entry point.

    # rebuild every curated table from the exports
    docker compose exec spark spark-submit --driver-memory 3g /home/jovyan/work/jobs/pipeline.py rebuild --all

    # reprocess one month only; other months are not touched
    docker compose exec spark spark-submit --driver-memory 3g /home/jovyan/work/jobs/pipeline.py rebuild --month 2026-03

    # test against the small development copy
    ... pipeline.py rebuild --all --dataset dev

    # compact files, expire old snapshots (tags are kept), remove orphan files
    ... pipeline.py maintain            (--dry-run lists orphan files without deleting;
                                         --keep-days N changes the 7-day snapshot window;
                                         --orphan-hours N the 72-hour orphan margin)

Steps of a rebuild, each logged to lake.kloudkart.pipeline_runs:

    contract    every source file matches a known layout (else stop, exit 3)
    reference   products and promotions (--all only)
    order prices every order export's prices are the catalogue's (else stop, exit 5)
    events      clean, remove duplicate copies, replace the month(s)
    order_lines latest export, one-hour fix, replace the month(s)
    finance_corrections  refuse awkward rows, tag, MERGE, tag (every rebuild)
    promo_performance    every promotion against its baseline, before and after
                         Finance's corrections, each version tagged (every rebuild)
    daily_category       day-by-category figures for the reprocessed months

Maintenance logs one step per table and checks that it changes no rows and
loses no tag.

Every step checks that rows in = rows written + rows quarantined; any
difference stops the run (exit 4). An unknown value in a known column stops
it too (exit 5). Built-in Spark functions only; no Python UDFs.

--driver-memory 3g leaves room in the 6 GiB container for memory Java uses
outside its heap; see the header of profile_sources.py.
"""

from __future__ import annotations

import argparse
import shutil
import sys
import time
from datetime import date, timedelta

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from kloudkart import (clean, corrections, daily, maintenance, performance, settings, sources,
                       tables)
from kloudkart.runlog import RunLog, new_run_id

EXIT_SCHEMA_CONTRACT = 3
EXIT_RECONCILIATION = 4
EXIT_VALUE_CONTRACT = 5

# A month's orders can carry recorded times up to a day either side of it (the
# one-hour shift moves late orders past midnight), and their purchase events
# come shortly before them. These margins widen the reads so that no order or
# purchase near a month boundary is missed; rows are then cut to the month.
ORDER_READ_MARGIN = timedelta(days=1)
PURCHASE_READ_MARGIN = timedelta(days=2)


class ReconciliationError(RuntimeError):
    """Rows in do not equal rows written plus rows quarantined."""


def parse_month(text: str) -> date:
    try:
        year, month = (int(part) for part in text.split("-"))
        return date(year, month, 1)
    except ValueError as error:
        raise argparse.ArgumentTypeError(f"month must look like 2026-03, got {text!r}") from error


def next_month(month: date) -> date:
    return tables.month_range(month)[1]


def in_window(column: str, start: date, end: date) -> F.Column:
    col = F.col(column).cast("timestamp")
    return (col >= F.lit(start).cast("timestamp")) & (col < F.lit(end).cast("timestamp"))


def check_reconciled(step: str, rows_in: int, written: int, quarantined: int) -> None:
    if rows_in != written + quarantined:
        raise ReconciliationError(
            f"RECONCILIATION FAILED in {step}: {rows_in:,} rows in, but {written:,} written "
            f"+ {quarantined:,} quarantined = {written + quarantined:,}")


def load_reference(spark: SparkSession, dataset_dir, log: RunLog) -> None:
    with log.step("reference: products", tables.PRODUCTS) as result:
        products = sources.read_products(spark, dataset_dir)
        tables.replace_all(products, tables.PRODUCTS)
        written = spark.table(tables.PRODUCTS).count()
        result.update(rows_in=products.count(), rows_written=written, rows_quarantined=0,
                      snapshot_id=tables.latest_snapshot(spark, tables.PRODUCTS)["snapshot_id"])
        check_reconciled("products", result["rows_in"], written, 0)

    with log.step("reference: promotions", tables.PROMOTIONS) as result:
        raw = sources.read_promotions(spark, dataset_dir).cache()
        malformed = raw.filter(F.col("_corrupt_record").isNotNull()).count()
        if malformed:
            raise clean.ValueContractError(f"{malformed} promotion line(s) do not fit the schema")
        promotions = raw.select(
            "promo_code", "promo_name", "category", "hero_product_id", "discount_pct",
            F.col("starts_at_local").cast("timestamp").alias("starts_at"),
            F.col("ends_at_local").cast("timestamp").alias("ends_at"))
        tables.replace_all(promotions, tables.PROMOTIONS)
        written = spark.table(tables.PROMOTIONS).count()
        result.update(rows_in=raw.count(), rows_written=written, rows_quarantined=0,
                      snapshot_id=tables.latest_snapshot(spark, tables.PROMOTIONS)["snapshot_id"])
        check_reconciled("promotions", result["rows_in"], written, 0)


def any_month(time_column: str, months: list[date]) -> F.Column:
    """True for rows whose time falls in any of the given months."""
    condition = F.lit(False)
    for month in months:
        condition = condition | in_window(time_column, month, next_month(month))
    return condition


def rows_in_months(spark: SparkSession, table: str, time_column: str,
                   months: list[date] | None) -> int:
    """Rows a table holds in the given months (all rows when months is None)."""
    frame = spark.table(table)
    if months is not None:
        frame = frame.filter(any_month(time_column, months))
    return frame.count()


def quarantined_by_run(spark: SparkSession, run_id: str, source: str) -> int:
    return (spark.table(tables.QUARANTINE)
            .filter((F.col("run_id") == run_id) & (F.col("source") == source)).count())


def stamp_quarantine(records: DataFrame, run_id: str) -> DataFrame:
    return records.select(F.lit(run_id).alias("run_id"), *clean.QUARANTINE_COLUMNS,
                          F.current_timestamp().alias("quarantined_at"))


def working_copy(spark: SparkSession, frame: DataFrame, name: str) -> DataFrame:
    """Read raw rows once into a compact copy in scratch, and use the copy from then on.

    The events step reads its input several times (find repeated ids, rank
    them, write the table, write the quarantine). Each pass over the 9,199
    small clickstream files cost 10 to 18 task-minutes on the full history,
    mostly opening files (runtime_report.md, section 2). The copy is a few
    hundred files with the same explicit schema; the raw exports are never
    touched. It is replaced on every run and deleted when the step ends.
    """
    path = settings.SCRATCH_ROOT / "pipeline" / name
    frame.write.mode("overwrite").parquet(str(path))
    return spark.read.schema(frame.schema).parquet(str(path))


def load_events(spark: SparkSession, contract: sources.ContractResult,
                months: list[date] | None, log: RunLog) -> None:
    with log.step("events", tables.EVENTS) as result:
        if months is None:
            raw = working_copy(spark, sources.read_events(spark, contract), "events_raw")
            rows_in = (contract.rows_by_layout["clickstream_legacy"]
                       + contract.rows_by_layout["clickstream_platform"])
        else:
            # A month's events arrive in its own folders or the next month's.
            arrival = {m for month in months for m in (month, next_month(month))}
            raw = sources.read_events(spark, contract, arrival)
            condition = F.lit(False)
            for month in months:
                condition = condition | in_window("event_ts", month, next_month(month))
            raw = working_copy(spark, raw.filter(condition), "events_raw")
            rows_in = raw.count()
        products = spark.table(tables.PRODUCTS)
        curated, quarantine = clean.clean_events(raw, products)
        tables.replace_months(curated, tables.EVENTS, "event_ts", months)
        snapshot_id = tables.latest_snapshot(spark, tables.EVENTS)["snapshot_id"]
        tables.replace_quarantine(spark, stamp_quarantine(quarantine, log.run_id),
                                  ["events"], months)
        written = rows_in_months(spark, tables.EVENTS, "event_ts", months)
        quarantined = quarantined_by_run(spark, log.run_id, "events")
        result.update(rows_in=rows_in, rows_written=written,
                      rows_quarantined=quarantined, snapshot_id=snapshot_id)
        check_reconciled("events", rows_in, written, quarantined)
    shutil.rmtree(settings.SCRATCH_ROOT / "pipeline" / "events_raw", ignore_errors=True)


def load_order_lines(spark: SparkSession, contract: sources.ContractResult,
                     months: list[date] | None, log: RunLog) -> None:
    with log.step("order_lines", tables.ORDER_LINES) as result:
        raw = sources.read_order_lines(spark, contract)
        purchases = spark.table(tables.EVENTS).filter(F.col("event_type") == "purchase")
        if months is not None:
            read_window = F.lit(False)
            purchase_window = F.lit(False)
            for month in months:
                start, end = month, next_month(month)
                read_window = read_window | in_window(
                    "order_ts", start - ORDER_READ_MARGIN, end + ORDER_READ_MARGIN)
                purchase_window = purchase_window | in_window(
                    "event_ts", start - PURCHASE_READ_MARGIN, end + PURCHASE_READ_MARGIN)
            raw = raw.filter(read_window)
            purchases = purchases.filter(purchase_window)
        products = spark.table(tables.PRODUCTS)
        curated, quarantine = clean.clean_order_lines(raw, products, purchases)
        if months is None:
            rows_in = (contract.rows_by_layout["orders_legacy"]
                       + contract.rows_by_layout["orders_platform"])
        else:
            # Keep only lines whose corrected time falls in the month(s).
            in_scope = F.lit(False)
            for month in months:
                in_scope = in_scope | in_window("order_ts", month, next_month(month))
            curated = curated.filter(in_scope).cache()
            quarantine = quarantine.filter(F.col("month").isin(months)).cache()
            rows_in = curated.count() + quarantine.count()
        tables.replace_months(curated, tables.ORDER_LINES, "order_ts", months)
        snapshot_id = tables.latest_snapshot(spark, tables.ORDER_LINES)["snapshot_id"]
        tables.replace_quarantine(spark, stamp_quarantine(quarantine, log.run_id),
                                  ["order_lines"], months)
        written = rows_in_months(spark, tables.ORDER_LINES, "order_ts", months)
        quarantined = quarantined_by_run(spark, log.run_id, "order_lines")
        result.update(rows_in=rows_in, rows_written=written,
                      rows_quarantined=quarantined, snapshot_id=snapshot_id)
        check_reconciled("order_lines", rows_in, written, quarantined)


def apply_finance_corrections(spark: SparkSession, dataset_dir, log: RunLog) -> None:
    """Re-apply Finance's whole correction list (ADR-0003); cheap, and idempotent."""
    with log.step("finance_corrections", tables.ORDER_LINES) as result:
        raw = sources.read_corrections(spark, dataset_dir).cache()
        applicable, quarantine = corrections.classify(raw, spark.table(tables.ORDER_LINES))
        applicable = applicable.cache()
        applied = applicable.count()
        outcome = corrections.apply(spark, applicable)
        tables.replace_quarantine(spark, stamp_quarantine(quarantine, log.run_id),
                                  [corrections.SOURCE], None)
        quarantined = quarantined_by_run(spark, log.run_id, corrections.SOURCE)
        corrected = spark.table(tables.ORDER_LINES).filter(F.col("corrected_by_finance"))
        flagged = corrected.count()
        without_reason = corrected.filter(F.col("correction_reason").isNull()).count()
        if flagged != applied or without_reason:
            raise ReconciliationError(
                f"RECONCILIATION FAILED in finance_corrections: {applied:,} corrections "
                f"apply, but {flagged:,} order lines are marked corrected and "
                f"{without_reason:,} of them have no correction_reason")
        tags = (f"tag {corrections.TAG_BEFORE}={outcome['before']}, "
                if outcome["before"] else f"tag {corrections.TAG_BEFORE} unchanged, ")
        tags += (f"tag {corrections.TAG_AFTER}={outcome['after']}"
                 if outcome["after"] else f"tag {corrections.TAG_AFTER} unchanged")
        result.update(rows_in=raw.count(), rows_written=applied, rows_quarantined=quarantined,
                      snapshot_id=outcome["after"],
                      detail=(f"amounts changed this run: {outcome['lines_changed']:,}; "
                              f"reasons filled in: {outcome['reasons_filled']:,}; {tags}"))
        check_reconciled("finance_corrections", result["rows_in"], applied, quarantined)


def build_promo_performance(spark: SparkSession, log: RunLog) -> None:
    """Rebuild the promotion table twice: before, then after Finance's corrections.

    Both versions are tagged with the same names as on order_lines, so Adwoa
    can compare them with VERSION AS OF 'finance-corrections-before' / '-after'.
    """
    with log.step("promo_performance", tables.PROMO_PERFORMANCE) as result:
        promotions = spark.table(tables.PROMOTIONS).cache()
        windows = performance.usable_windows(promotions).cache()
        event_measures = performance.measure_events(spark.table(tables.EVENTS), windows).cache()
        order_lines = spark.table(tables.ORDER_LINES)
        snapshots, versions = {}, {}
        for applied, tag, discount in (
                (False, corrections.TAG_BEFORE, "discount_as_exported"),
                (True, corrections.TAG_AFTER, "discount_ghs")):
            order_measures = performance.measure_orders(order_lines, windows, discount)
            # 74 rows, kept in memory: written once, then counted without
            # reading the table back.
            versions[tag] = performance.build(promotions, windows, event_measures,
                                              order_measures, applied, log.run_id).cache()
            tables.replace_all(versions[tag], tables.PROMO_PERFORMANCE)
            snapshots[tag] = tables.latest_snapshot(spark, tables.PROMO_PERFORMANCE)["snapshot_id"]
            tables.create_tag(spark, tables.PROMO_PERFORMANCE, tag, snapshots[tag])
        before, after = versions[corrections.TAG_BEFORE], versions[corrections.TAG_AFTER]
        promoted = promotions.count()
        written = spark.table(tables.PROMO_PERFORMANCE).count()
        thin = after.filter(F.col("baseline_days") < performance.MIN_BASELINE_DAYS).count()
        changed = (before.alias("before").join(after.alias("after"), "promo_code")
                   .filter(F.col("before.net_revenue_ghs") != F.col("after.net_revenue_ghs"))
                   .count())
        result.update(rows_in=promoted, rows_written=written, rows_quarantined=0,
                      snapshot_id=snapshots[corrections.TAG_AFTER],
                      detail=(f"promotions whose net revenue Finance's corrections change: "
                              f"{changed}; promotions with fewer than "
                              f"{performance.MIN_BASELINE_DAYS} baseline days: {thin}"))
        check_reconciled("promo_performance", promoted, written, 0)


def build_daily_category(spark: SparkSession, months: list[date] | None, log: RunLog) -> None:
    """Day-by-category figures for the reprocessed months (all of them the first time)."""
    with log.step("daily_category", tables.DAILY_CATEGORY) as result:
        if months is not None and spark.table(tables.DAILY_CATEGORY).limit(1).count() == 0:
            months = None   # first run with this table: fill every month once
        events, lines = spark.table(tables.EVENTS), spark.table(tables.ORDER_LINES)
        if months is not None:
            events = events.filter(any_month("event_ts", months))
            lines = lines.filter(any_month("order_ts", months))
        figures = daily.build(events, lines).withColumn("built_by_run", F.lit(log.run_id)).cache()
        totals = figures.agg(F.sum("events"), F.sum("order_lines"), F.count("*")).first()
        daily.replace_days(figures, months)
        events_in = rows_in_months(spark, tables.EVENTS, "event_ts", months)
        lines_in = rows_in_months(spark, tables.ORDER_LINES, "order_ts", months)
        figures.unpersist()
        if (totals[0], totals[1]) != (events_in, lines_in):
            raise ReconciliationError(
                f"RECONCILIATION FAILED in daily_category: {totals[0]:,} events and "
                f"{totals[1]:,} order lines summed, but the months hold {events_in:,} and "
                f"{lines_in:,}")
        result.update(rows_in=events_in + lines_in, rows_written=totals[2], rows_quarantined=0,
                      snapshot_id=tables.latest_snapshot(spark, tables.DAILY_CATEGORY)["snapshot_id"],
                      detail=(f"{totals[2]:,} day-and-category rows from {events_in:,} events "
                              f"and {lines_in:,} order lines; months: "
                              + ("all" if months is None else
                                 ", ".join(m.strftime("%Y-%m") for m in months))))


def check_order_prices(spark: SparkSession, contract: sources.ContractResult,
                       log: RunLog) -> None:
    """Stop before events or order lines are written if an export's prices are not
    the catalogue's: a change of units keeps names and types, so the schema
    contract cannot see it (drill 2, runbooks/recovery.md section 5)."""
    with log.step("order prices") as result:
        clean.require_catalogue_prices(sources.read_order_lines(spark, contract),
                                       spark.table(tables.PRODUCTS))
        low, high = clean.PRICE_RATIO_LIMITS
        result["detail"] = f"every order export's median price/list ratio within {low}-{high}"


def rebuild(spark: SparkSession, args, contract: sources.ContractResult, log: RunLog) -> None:
    dataset_dir = settings.dataset_path(args.dataset)
    months = None if args.all else [args.month]
    if months is None:
        load_reference(spark, dataset_dir, log)
    elif spark.table(tables.PRODUCTS).limit(1).count() == 0:
        raise RuntimeError("the curated tables are empty: run 'rebuild --all' once first")
    check_order_prices(spark, contract, log)
    load_events(spark, contract, months, log)
    load_order_lines(spark, contract, months, log)
    apply_finance_corrections(spark, dataset_dir, log)
    build_promo_performance(spark, log)
    build_daily_category(spark, months, log)


def maintain(spark: SparkSession, args, log: RunLog) -> None:
    """Compact, expire and clean every curated table, one logged step each."""
    now = maintenance.utc_now()
    for table in tables.DEFINITIONS:
        with log.step(f"maintain: {table.rsplit('.', 1)[1]}", table) as result:
            before = maintenance.table_state(spark, table)
            compacted = maintenance.compact(spark, table)
            expired = maintenance.expire(spark, table, now, args.keep_days)
            orphans = maintenance.remove_orphans(spark, table, now, args.dry_run,
                                                 args.orphan_hours)
            after = maintenance.table_state(spark, table)
            if after["refs"] != before["refs"]:
                raise ReconciliationError(f"MAINTENANCE FAILED on {table}: refs were "
                                          f"{before['refs']}, now {after['refs']}")
            result.update(
                rows_in=before["rows"], rows_written=after["rows"], rows_quarantined=0,
                snapshot_id=tables.latest_snapshot(spark, table)["snapshot_id"],
                detail=(f"data files {before['files']} -> {after['files']} "
                        f"(rewritten {compacted.get('rewritten_data_files_count', 0)}); "
                        f"snapshots {before['snapshots']} -> {after['snapshots']}; "
                        f"expired data files {expired.get('deleted_data_files_count', 0)}; "
                        f"orphan files {'found' if args.dry_run else 'removed'} {orphans}; "
                        f"refs kept: {', '.join(after['refs'])}"))
            check_reconciled(f"maintain {table}", before["rows"], after["rows"], 0)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    commands = parser.add_subparsers(dest="command", required=True)
    rebuild_parser = commands.add_parser("rebuild", help="rebuild curated tables from the exports")
    scope = rebuild_parser.add_mutually_exclusive_group(required=True)
    scope.add_argument("--all", action="store_true", help="every month")
    scope.add_argument("--month", type=parse_month, help="one month, e.g. 2026-03")
    rebuild_parser.add_argument("--dataset", default="history",
                                help="folder under /home/jovyan/data (default: history)")
    maintain_parser = commands.add_parser("maintain", help="compact, expire snapshots, "
                                                           "remove orphan files")
    maintain_parser.add_argument("--dry-run", action="store_true",
                                 help="list orphan files without deleting them")
    maintain_parser.add_argument("--keep-days", type=int, default=maintenance.KEEP_DAYS,
                                 help=f"expire snapshots older than this many days "
                                      f"(default {maintenance.KEEP_DAYS}); the last "
                                      f"{maintenance.KEEP_LAST} and every tagged one are kept")
    maintain_parser.add_argument("--orphan-hours", type=int,
                                 default=maintenance.ORPHAN_MARGIN_HOURS,
                                 help="delete orphan files older than this many hours (default "
                                      f"{maintenance.ORPHAN_MARGIN_HOURS}); below 24 only when no "
                                      "other job is running (runbooks/recovery.md)")
    args = parser.parse_args()

    started = time.time()
    run_id = new_run_id()
    if args.command == "maintain":
        scope_text = (f"all tables, keep {args.keep_days} days, orphans older than "
                      f"{args.orphan_hours} h" + (", dry run" if args.dry_run else ""))
        print(f"run {run_id}: maintain {scope_text}", flush=True)
    else:
        scope_text = "all" if args.all else args.month.strftime("%Y-%m")
        print(f"run {run_id}: {args.command} {scope_text} from dataset '{args.dataset}'",
              flush=True)
        try:
            contract = sources.require_contract(settings.dataset_path(args.dataset))
        except sources.SchemaContractError as error:
            print(error, file=sys.stderr)
            return EXIT_SCHEMA_CONTRACT

    spark = settings.build_session(f"pipeline_{args.command}_{scope_text}")
    tables.ensure_tables(spark)
    log = RunLog(spark, run_id, args.command, scope_text)
    try:
        if args.command == "maintain":
            maintain(spark, args, log)
        else:
            with log.step("contract") as result:
                result["rows_in"] = sum(contract.rows_by_layout.values())
                result["detail"] = "; ".join(f"{name}: {len(files)} files"
                                             for name, files in contract.files_by_layout.items())
            rebuild(spark, args, contract, log)
    except clean.ValueContractError as error:
        print(error, file=sys.stderr)
        return EXIT_VALUE_CONTRACT
    except ReconciliationError as error:
        print(error, file=sys.stderr)
        return EXIT_RECONCILIATION
    finally:
        print(f"run {run_id} ended after {time.time() - started:.0f}s", flush=True)
    spark.stop()
    print(f"run {run_id} succeeded")
    return 0


if __name__ == "__main__":
    sys.exit(main())
