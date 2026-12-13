#!/usr/bin/env python3
"""Profile the source exports: the evidence behind data_findings.md.

Reads every source through the schema contract and explicit schemas, then
measures each suspected problem with counts. Nothing is cleaned or changed
here; every number describes the exports as they were delivered.

Each profile is written to evidence/data_profile/<dataset>/<name>.csv. The
file names are numbered in the order data_findings.md discusses them.

The raw rows are first copied, unchanged, into a compact working copy under
/home/jovyan/lake/scratch/profiling/<dataset> (plain Parquet, outside Git);
every profile reads that copy instead of the ~9,250 small source files.
Pass --reuse-staging to skip the copy when an earlier run already made it.
Pass --resume to also skip every profile whose CSV already exists, so a run
that stopped part-way picks up where it left off.

    docker compose exec spark spark-submit --driver-memory 3g /home/jovyan/work/jobs/profile_sources.py --dataset history

--driver-memory 3g (instead of the 4g in spark-defaults.conf) leaves room in the
6 GiB container for Java's memory outside the heap and for Python: with 4g the
first full-history run was killed by the kernel for exceeding 6 GiB.

Built-in Spark functions only; no Python UDFs.
"""

from __future__ import annotations

import argparse
import csv
import sys
import time
from datetime import date
from pathlib import Path

from pyspark import StorageLevel
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from kloudkart import settings, sources

# The period the history is meant to cover, as stated in the project brief.
HISTORY_START = date(2024, 10, 1)
HISTORY_END = date(2026, 9, 30)
# Business columns of an event: everything except lineage. Two rows with the
# same event_id and the same values here are exact copies.
EVENT_BUSINESS_COLUMNS = ["event_id", "session_id", "customer_id", "product_id",
                          "event_type", "event_ts", "price_ghs", "price_pesewas",
                          "device", "city", "referrer", "order_id", "app_version"]
# Columns of an order line that should not change between two exports of it.
ORDER_FIXED_COLUMNS = ["customer_id", "product_id", "quantity", "unit_price_ghs",
                       "discount_ghs", "promo_code", "order_ts", "channel", "city"]
TOP_N = 25


class ProfileWriter:
    """Collects small result tables and writes each one to a CSV file."""

    def __init__(self, out_dir: Path, skip_existing: bool = False):
        self.out_dir = out_dir
        self.out_dir.mkdir(parents=True, exist_ok=True)
        self.skip_existing = skip_existing
        self.written: list[tuple[str, int, float]] = []
        self.skipped: list[str] = []

    def save(self, name: str, frame: DataFrame, max_rows: int = 5000) -> None:
        if self.skip_existing and (self.out_dir / f"{name}.csv").is_file():
            self.skipped.append(name)
            print(f"  {name:<44}skipped: already written", flush=True)
            return
        started = time.time()
        rows = [row.asDict() for row in frame.limit(max_rows + 1).collect()]
        if len(rows) > max_rows:
            raise ValueError(f"profile {name} has more than {max_rows} rows; aggregate it first")
        path = self.out_dir / f"{name}.csv"
        with path.open("w", encoding="utf-8", newline="") as handle:
            writer = csv.writer(handle, lineterminator="\n")
            writer.writerow(frame.columns)
            for row in rows:
                writer.writerow(["" if row[c] is None else row[c] for c in frame.columns])
        self.written.append((name, len(rows), time.time() - started))
        print(f"  {name:<44}{len(rows):>7} rows  {time.time() - started:6.1f}s", flush=True)


def file_name(column: str) -> F.Column:
    return F.regexp_extract(column, r"([^/]+)$", 1)


# ------------------------------------------------------------------ events

def profile_event_duplicates(out: ProfileWriter, events: DataFrame) -> None:
    # Two steps keep the expensive regrouping of all rows narrow: first find the
    # repeated ids using only the id and a fingerprint of each row's values,
    # then look up details for those few ids alone. Copies differ if the
    # smallest and largest fingerprint of an id differ.
    repeated = (events
                .groupBy("event_id")
                .agg(F.count("*").alias("copies"),
                     F.min(F.xxhash64(*EVENT_BUSINESS_COLUMNS)).alias("low_hash"),
                     F.max(F.xxhash64(*EVENT_BUSINESS_COLUMNS)).alias("high_hash"))
                .filter("copies > 1"))
    per_id = (events.join(repeated, "event_id")
              .groupBy("event_id")
              .agg(F.first("copies").alias("copies"),
                   F.max(F.when(F.col("low_hash") != F.col("high_hash"), 2).otherwise(1))
                   .alias("distinct_versions"),
                   F.min("event_ts").alias("event_ts"),
                   F.collect_set(F.struct(F.col("arrival_partition"),
                                          file_name("source_file").alias("file_name")))
                   .alias("copies_in"))
              .persist(StorageLevel.MEMORY_AND_DISK))
    out.save("01a_event_duplicates_summary", per_id.agg(
        F.count("*").alias("duplicated_event_ids"),
        F.sum(F.col("copies") - 1).alias("extra_rows"),
        F.max("copies").alias("max_copies_of_one_event"),
        F.sum(F.when(F.col("distinct_versions") > 1, 1).otherwise(0))
        .alias("ids_whose_copies_differ"),
        F.min(F.to_date("event_ts")).alias("first_event_date"),
        F.max(F.to_date("event_ts")).alias("last_event_date")))
    out.save("01b_event_duplicates_by_event_date", per_id
             .groupBy(F.to_date("event_ts").alias("event_date"))
             .agg(F.count("*").alias("duplicated_event_ids"),
                  F.sum(F.col("copies") - 1).alias("extra_rows"))
             .orderBy("event_date"))
    out.save("01c_event_duplicates_by_file", per_id
             .select(F.explode("copies_in").alias("copy"))
             .groupBy("copy.arrival_partition", "copy.file_name").count()
             .orderBy(F.desc("count")).limit(TOP_N))
    per_id.unpersist()


def profile_event_types(out: ProfileWriter, events: DataFrame) -> None:
    out.save("02_event_types_by_layout", events
             .groupBy("source_layout", "event_type")
             .agg(F.count("*").alias("rows"),
                  F.min(F.to_date("event_ts")).alias("first_event_date"),
                  F.max(F.to_date("event_ts")).alias("last_event_date"))
             .orderBy("source_layout", "event_type"))


def spark_calendar(frame: DataFrame) -> DataFrame:
    """One row per day of the history period."""
    return frame.sparkSession.range(1).select(F.explode(F.sequence(
        F.lit(HISTORY_START), F.lit(HISTORY_END), F.expr("interval 1 day"))).alias("event_date"))


def profile_event_dates(out: ProfileWriter, events: DataFrame) -> None:
    dated = events.withColumn("event_date", F.to_date("event_ts"))
    out.save("03a_events_per_day", dated
             .groupBy("event_date")
             .agg(F.count("*").alias("rows"),
                  F.sum(F.when(F.col("source_layout") == "clickstream_legacy", 1).otherwise(0))
                  .alias("legacy_rows"),
                  F.sum(F.when(F.col("source_layout") == "clickstream_platform", 1).otherwise(0))
                  .alias("platform_rows"))
             .orderBy("event_date"), max_rows=1000)

    calendar = spark_calendar(events)
    out.save("03b_days_without_events", calendar
             .join(dated.select("event_date").distinct(), "event_date", "left_anti")
             .orderBy("event_date"))

    outside = dated.filter((F.col("event_date") < F.lit(HISTORY_START))
                           | (F.col("event_date") > F.lit(HISTORY_END)))
    out.save("03c_events_outside_history_period", outside
             .groupBy("source_layout", "event_date", "event_type")
             .agg(F.count("*").alias("rows"),
                  F.min("event_ts").alias("earliest"), F.max("event_ts").alias("latest"))
             .orderBy("event_date", "event_type"))

    # Days with almost no traffic (cut-over weekend, edges of the period): do
    # their events belong to sessions that cross midnight, either browsing just
    # before an after-midnight order, or a session that began the evening before?
    daily = dated.groupBy("event_date").count()
    median_day = daily.agg(F.percentile_approx("count", 0.5)).first()[0]
    quiet_days = daily.filter(F.col("count") < 0.05 * median_day).select("event_date")
    quiet = dated.join(F.broadcast(quiet_days), "event_date")
    quiet_sessions = quiet.select("session_id").distinct()
    session_days = (dated.join(F.broadcast(quiet_sessions), "session_id")
                    .groupBy("session_id")
                    .agg(F.min("event_date").alias("session_first_date"),
                         F.min(F.when(F.col("order_id").isNotNull(), F.col("event_date")))
                         .alias("purchase_date")))
    out.save("03d_events_on_quiet_days", quiet
             .join(session_days, "session_id", "left")
             .groupBy("event_date", "source_layout")
             .agg(F.count("*").alias("rows"),
                  F.countDistinct("session_id").alias("sessions"),
                  F.sum(F.when(F.col("purchase_date") == F.date_add("event_date", 1), 1)
                        .otherwise(0)).alias("rows_in_sessions_buying_next_day"),
                  F.sum(F.when(F.col("session_first_date") == F.date_sub("event_date", 1), 1)
                        .otherwise(0)).alias("rows_in_sessions_started_day_before"),
                  F.sum(F.when(F.col("purchase_date").isNull(), 1).otherwise(0))
                  .alias("rows_in_sessions_without_purchase"),
                  F.min("event_ts").alias("earliest"), F.max("event_ts").alias("latest"))
             .withColumn("median_rows_per_day", F.lit(median_day))
             .orderBy("event_date"))


def profile_arrival_lag(out: ProfileWriter, events: DataFrame) -> None:
    arrival = (events
               .withColumn("arrival_date", F.when(
                   F.col("arrival_partition").startswith("ingest_date="),
                   F.to_date(F.regexp_extract("arrival_partition", r"(\d{4}-\d{2}-\d{2})", 1))))
               .withColumn("arrival_month", F.coalesce(
                   F.date_trunc("month", "arrival_date").cast("date"),
                   F.to_date(F.regexp_extract("arrival_partition",
                                              r"year=\d{4}/month=\d{2}", 0),
                             "'year='yyyy'/month='MM")))
               .withColumn("event_date", F.to_date("event_ts"))
               .withColumn("event_month", F.date_trunc("month", "event_ts").cast("date")))
    out.save("04a_arrival_lag_days_platform", arrival
             .filter(F.col("arrival_date").isNotNull())
             .withColumn("lag_days", F.datediff("arrival_date", "event_date"))
             .groupBy("lag_days").count().orderBy("lag_days"))
    out.save("04b_arrival_month_vs_event_month", arrival
             .withColumn("months_late", F.months_between("arrival_month", "event_month").cast("int"))
             .groupBy("source_layout", "months_late").count()
             .orderBy("source_layout", "months_late"))


def profile_event_values(out: ProfileWriter, events: DataFrame, products: DataFrame) -> None:
    priced = (events.filter(F.col("event_type") != "search")
              .join(F.broadcast(products.select("product_id", "list_price_ghs")),
                    "product_id", "left")
              .withColumn("price_as_exported",
                          F.coalesce(F.col("price_ghs"), F.col("price_pesewas").cast("double")))
              .withColumn("ratio_to_list_price",
                          F.col("price_as_exported") / F.col("list_price_ghs").cast("double")))
    out.save("05_event_price_vs_list_price", priced
             .groupBy("source_layout")
             .agg(F.count("*").alias("priced_rows"),
                  F.sum(F.when(F.col("price_as_exported").isNull(), 1).otherwise(0))
                  .alias("null_prices"),
                  F.min("price_as_exported").alias("min_price_as_exported"),
                  F.max("price_as_exported").alias("max_price_as_exported"),
                  F.percentile_approx("ratio_to_list_price", [0.05, 0.5, 0.95])
                  .cast("string").alias("ratio_to_list_price_p05_p50_p95")))
    out.save("06_customer_id_by_layout", events
             .groupBy("source_layout")
             .agg(F.count("*").alias("rows"),
                  F.sum(F.when(F.col("customer_id").isNull(), 1).otherwise(0)).alias("null_ids"),
                  F.sum(F.when(F.col("customer_id") == 0, 1).otherwise(0)).alias("zero_ids"),
                  F.sum(F.when(F.col("customer_id") < 0, 1).otherwise(0)).alias("negative_ids"),
                  F.min("customer_id").alias("min_id"), F.max("customer_id").alias("max_id")))
    null_counts = [F.sum(F.when(F.col(c).isNull(), 1).otherwise(0)).alias(f"null_{c}")
                   for c in EVENT_BUSINESS_COLUMNS]
    out.save("07_event_nulls_by_layout_and_type", events
             .groupBy("source_layout", "event_type")
             .agg(F.count("*").alias("rows"), *null_counts)
             .orderBy("source_layout", "event_type"))
    out.save("08_event_category_values", events
             .groupBy("source_layout")
             .agg(*[F.sort_array(F.collect_set(c)).cast("string").alias(c)
                    for c in ("device", "city", "referrer", "app_version")]))


def profile_reference_integrity(out: ProfileWriter, events: DataFrame, lines: DataFrame,
                                products: DataFrame) -> None:
    known = products.select("product_id", "launched_on", "category")
    rows = []
    for label, frame, ts in (("events", events.filter(F.col("product_id").isNotNull()), "event_ts"),
                             ("order_lines", lines, "order_ts")):
        joined = frame.join(F.broadcast(known), "product_id", "left")
        rows.append(joined.agg(
            F.lit(label).alias("source"),
            F.count("*").alias("rows_with_product"),
            F.sum(F.when(F.col("launched_on").isNull(), 1).otherwise(0))
            .alias("unknown_product_rows"),
            F.sum(F.when(F.to_date(ts) < F.col("launched_on"), 1).otherwise(0))
            .alias("rows_before_product_launch")))
    out.save("09_product_reference_integrity", rows[0].unionByName(rows[1]))

    # Which rows are dated before their product's launch, and how early?
    early_events = (events.filter(F.col("product_id").isNotNull())
                    .join(F.broadcast(known), "product_id")
                    .filter(F.to_date("event_ts") < F.col("launched_on"))
                    .select(F.lit("events").alias("source"),
                            F.col("event_type").alias("kind"),
                            F.datediff("launched_on", F.to_date("event_ts")).alias("days_early")))
    early_lines = (lines.join(F.broadcast(known), "product_id")
                   .filter(F.to_date("order_ts") < F.col("launched_on"))
                   .select(F.lit("order_lines").alias("source"),
                           F.coalesce(F.col("promo_code"), F.lit("(none)")).alias("kind"),
                           F.datediff("launched_on", F.to_date("order_ts")).alias("days_early")))
    out.save("09b_rows_before_product_launch", early_events.unionByName(early_lines)
             .withColumn("days_early_band", F.when(F.col("days_early") == 1, "1 day")
                         .when(F.col("days_early") <= 7, "2-7 days").otherwise("over 7 days"))
             .groupBy("source", "kind", "days_early_band").count()
             .orderBy("source", "kind", "days_early_band"))

    total_events = events.filter(F.col("product_id").isNotNull()).count()
    out.save("10a_top_products_by_events", events
             .filter(F.col("product_id").isNotNull())
             .groupBy("product_id").count()
             .join(F.broadcast(known), "product_id", "left")
             .withColumn("share", F.round(F.col("count") / F.lit(total_events), 4))
             .orderBy(F.desc("count")).limit(10))


# ------------------------------------------------------------------ orders

def profile_order_duplicates(out: ProfileWriter, lines: DataFrame) -> None:
    per_key = (lines.groupBy("order_id", "line_no").agg(
        F.count("*").alias("copies"),
        F.sort_array(F.collect_set("export_date")).cast("string").alias("export_dates"),
        F.countDistinct("status").alias("distinct_statuses"),
        F.countDistinct(F.xxhash64(*ORDER_FIXED_COLUMNS)).alias("distinct_fixed_values"))
        .filter("copies > 1"))
    out.save("11a_order_line_duplicates_summary", per_key.agg(
        F.count("*").alias("duplicated_order_lines"),
        F.sum(F.col("copies") - 1).alias("extra_rows"),
        F.max("copies").alias("max_copies"),
        F.sum(F.when(F.col("distinct_statuses") > 1, 1).otherwise(0)).alias("status_changed"),
        F.sum(F.when(F.col("distinct_fixed_values") > 1, 1).otherwise(0))
        .alias("other_columns_changed")))
    out.save("11b_order_line_duplicates_by_exports", per_key
             .groupBy("export_dates").agg(F.count("*").alias("order_lines"))
             .orderBy("export_dates"))
    # What do the second copies carry? Their value is what a sum over every
    # export would count twice.
    reexported = (lines.join(per_key.select("order_id", "line_no"), ["order_id", "line_no"])
                  .withColumn("rank", F.row_number().over(
                      Window.partitionBy("order_id", "line_no").orderBy(F.desc("export_date"))))
                  .filter("rank = 1"))
    out.save("11d_reexported_lines_by_promo_code", reexported
             .groupBy(F.coalesce(F.col("promo_code"), F.lit("(none)")).alias("promo_code"))
             .agg(F.count("*").alias("lines"),
                  F.countDistinct("order_id").alias("orders"),
                  F.sum(F.col("quantity") * F.col("unit_price_ghs") - F.col("discount_ghs"))
                  .alias("line_value_ghs"),
                  F.min(F.to_date("order_ts")).alias("first_order_date"),
                  F.max(F.to_date("order_ts")).alias("last_order_date"))
             .orderBy(F.desc("line_value_ghs")))
    # How did the status of the re-exported lines change between the exports?
    w = Window.partitionBy("order_id", "line_no").orderBy("export_date")
    out.save("11c_status_change_on_reexport", lines
             .join(per_key.select("order_id", "line_no"), ["order_id", "line_no"])
             .withColumn("previous_status", F.lag("status").over(w))
             .filter(F.col("previous_status").isNotNull())
             .groupBy("previous_status", "status").count()
             .orderBy(F.desc("count")))


def profile_order_status(out: ProfileWriter, lines: DataFrame) -> None:
    out.save("12a_status_by_export", lines
             .groupBy("export_date", "status").count()
             .orderBy("export_date", "status"))
    out.save("12b_pending_by_days_before_export", lines
             .withColumn("days_before_export", F.datediff("export_date", F.to_date("order_ts")))
             .groupBy("days_before_export")
             .agg(F.count("*").alias("lines"),
                  F.sum(F.when(F.col("status") == "pending", 1).otherwise(0)).alias("pending"))
             .withColumn("pending_share", F.round(F.col("pending") / F.col("lines"), 4))
             .orderBy("days_before_export"))


def profile_order_values(out: ProfileWriter, lines: DataFrame) -> None:
    out.save("13a_order_value_checks", lines.agg(
        F.count("*").alias("lines"),
        F.min("order_ts").alias("first_order_ts"), F.max("order_ts").alias("last_order_ts"),
        F.sum(F.when(F.col("quantity") <= 0, 1).otherwise(0)).alias("non_positive_quantity"),
        F.sum(F.when(F.col("unit_price_ghs") < 0, 1).otherwise(0)).alias("negative_price"),
        F.sum(F.when(F.col("unit_price_ghs") == 0, 1).otherwise(0)).alias("zero_price"),
        F.sum(F.when(F.col("discount_ghs") < 0, 1).otherwise(0)).alias("negative_discount"),
        F.sum(F.when(F.col("discount_ghs") > F.col("unit_price_ghs") * F.col("quantity"), 1)
              .otherwise(0)).alias("discount_above_line_value"),
        F.sum(F.when(F.col("order_id").isNull() | F.col("line_no").isNull(), 1).otherwise(0))
        .alias("missing_key")))
    out.save("13b_order_promo_codes", lines
             .withColumn("promo_code_kind", F.when(F.col("promo_code").isNull(), "(none)")
                         .when(F.col("promo_code").startswith("FS"), "flash sale FS...")
                         .when(F.col("promo_code").startswith("BLACKFRI"), "black friday")
                         .otherwise(F.col("promo_code")))
             .groupBy("promo_code_kind")
             .agg(F.count("*").alias("lines"),
                  F.sum(F.when(F.col("unit_price_ghs") == 0, 1).otherwise(0)).alias("zero_price_lines"),
                  F.sum(F.when(F.col("discount_ghs") > 0, 1).otherwise(0)).alias("discounted_lines"))
             .orderBy("promo_code_kind"))
    out.save("13c_order_category_values", lines.agg(
        *[F.sort_array(F.collect_set(c)).cast("string").alias(c)
          for c in ("channel", "city", "status")]))
    out.save("13d_top_customers_by_quantity", lines
             .groupBy("customer_id")
             .agg(F.count("*").alias("lines"), F.sum("quantity").alias("units"),
                  F.max("quantity").alias("max_quantity"),
                  F.countDistinct("order_id").alias("orders"))
             .orderBy(F.desc("units")).limit(10))


def profile_order_vs_purchase_time(out: ProfileWriter, events: DataFrame,
                                   lines: DataFrame) -> None:
    """Seconds from the shopper's purchase event to the order's recorded time."""
    purchases = (events.filter(F.col("order_id").isNotNull())
                 .groupBy("order_id").agg(F.max("event_ts").alias("purchase_event_ts")))
    orders = (lines.groupBy("order_id")
              .agg(F.first("channel").alias("channel"),
                   F.min(F.col("order_ts").cast("timestamp")).alias("order_ts")))
    joined = orders.join(purchases, "order_id", "full_outer")
    out.save("14a_orders_vs_purchase_events", joined.agg(
        F.sum(F.when(F.col("order_ts").isNotNull() & F.col("purchase_event_ts").isNotNull(), 1)
              .otherwise(0)).alias("orders_with_purchase_events"),
        F.sum(F.when(F.col("purchase_event_ts").isNull(), 1).otherwise(0))
        .alias("orders_without_purchase_events"),
        F.sum(F.when(F.col("order_ts").isNull(), 1).otherwise(0))
        .alias("purchase_events_without_order")))
    gap = (joined.filter(F.col("order_ts").isNotNull() & F.col("purchase_event_ts").isNotNull())
           .withColumn("gap_seconds",
                       F.unix_timestamp("order_ts") - F.unix_timestamp("purchase_event_ts"))
           .withColumn("order_month", F.date_format("order_ts", "yyyy-MM")))
    out.save("14b_order_time_minus_purchase_time", gap
             .groupBy("channel", "order_month")
             .agg(F.count("*").alias("orders"),
                  F.percentile_approx("gap_seconds", 0.05).alias("p05_seconds"),
                  F.percentile_approx("gap_seconds", 0.5).alias("median_seconds"),
                  F.percentile_approx("gap_seconds", 0.95).alias("p95_seconds"))
             .orderBy("channel", "order_month"))


# ----------------------------------------------- corrections and promotions

def profile_corrections(out: ProfileWriter, corrections: DataFrame, lines: DataFrame) -> None:
    rows = corrections.drop("_corrupt_record")
    keys = rows.groupBy("order_id", "line_no").agg(
        F.count("*").alias("copies"),
        F.countDistinct("correct_discount_ghs").alias("distinct_amounts"))
    latest = Window.partitionBy("order_id", "line_no").orderBy(F.desc("exported_at"))
    current = (lines.withColumn("rank", F.row_number().over(latest)).filter("rank = 1")
               .select("order_id", "line_no", "discount_ghs", "promo_code", "channel",
                       "status", F.to_date("order_ts").alias("order_date")))
    matched = rows.dropDuplicates().join(current, ["order_id", "line_no"], "left")
    out.save("15a_corrections_summary", rows.agg(
        F.count("*").alias("rows"),
        F.countDistinct("order_id", "line_no").alias("distinct_order_lines"),
        F.countDistinct(*rows.columns).alias("distinct_rows")).crossJoin(keys.agg(
            F.sum(F.when(F.col("copies") > 1, 1).otherwise(0)).alias("keys_listed_twice"),
            F.sum(F.when(F.col("distinct_amounts") > 1, 1).otherwise(0))
            .alias("keys_with_conflicting_amounts"))))
    out.save("15b_corrections_match_to_order_lines", matched
             .groupBy("reason", F.col("discount_ghs").isNotNull().alias("order_line_found"))
             .agg(F.count("*").alias("distinct_correction_rows"),
                  F.sum("correct_discount_ghs").alias("correct_discount_total_ghs"),
                  F.sum("discount_ghs").alias("current_discount_total_ghs"),
                  F.sort_array(F.collect_set("promo_code")).cast("string").alias("promo_codes"),
                  F.sort_array(F.collect_set("channel")).cast("string").alias("channels"),
                  F.min("order_date").alias("first_order_date"),
                  F.max("order_date").alias("last_order_date"))
             .orderBy("reason", "order_line_found"))
    out.save("15c_unmatched_corrections", matched
             .filter(F.col("discount_ghs").isNull())
             .select("order_id", "line_no", "correct_discount_ghs", "reason", "raised_on")
             .orderBy("order_id"))


def profile_promotions(out: ProfileWriter, promotions: DataFrame, products: DataFrame) -> None:
    promos = promotions.drop("_corrupt_record")
    categories = products.select("category").distinct()
    out.save("16a_promotions_checks", promos.agg(
        F.count("*").alias("promotions"),
        F.countDistinct("promo_code").alias("distinct_codes"),
        F.min("starts_at_local").alias("first_start"), F.max("ends_at_local").alias("last_end"),
        F.sort_array(F.collect_set(
            ((F.unix_timestamp("ends_at_local") - F.unix_timestamp("starts_at_local")) / 3600)
            .cast("int"))).cast("string").alias("durations_hours"),
        F.sort_array(F.collect_set("discount_pct")).cast("string").alias("discount_pcts"))
        .crossJoin(promos.join(categories, "category", "left_anti").agg(
            F.sort_array(F.collect_set("category")).cast("string")
            .alias("categories_not_in_catalogue")))
        .crossJoin(promos.join(products.select(F.col("product_id").alias("hero_product_id")),
                               "hero_product_id", "left_anti")
                   .agg(F.count("*").alias("hero_products_not_in_catalogue"))))
    a, b = promos.alias("a"), promos.alias("b")
    out.save("16b_overlapping_promotions", a.join(
        b, (F.col("a.promo_code") < F.col("b.promo_code"))
        & (F.col("a.starts_at_local") < F.col("b.ends_at_local"))
        & (F.col("b.starts_at_local") < F.col("a.ends_at_local")))
        .select(F.col("a.promo_code").alias("promo_a"), F.col("a.category").alias("category_a"),
                F.col("a.starts_at_local").alias("starts_a"), F.col("a.ends_at_local").alias("ends_a"),
                F.col("b.promo_code").alias("promo_b"), F.col("b.category").alias("category_b"),
                F.col("b.starts_at_local").alias("starts_b"), F.col("b.ends_at_local").alias("ends_b"))
        .orderBy("starts_a"))


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--dataset", default="history", help="folder under /home/jovyan/data")
    parser.add_argument("--reuse-staging", action="store_true",
                        help="reuse the working copy from an earlier run instead of rebuilding it")
    parser.add_argument("--resume", action="store_true",
                        help="reuse the working copy and skip profiles already written")
    args = parser.parse_args()
    if args.resume:
        args.reuse_staging = True
    started = time.time()
    dataset_dir = settings.dataset_path(args.dataset)
    try:
        contract = sources.require_contract(dataset_dir)
    except sources.SchemaContractError as error:
        print(error, file=sys.stderr)
        return 3

    spark: SparkSession = settings.build_session(f"profile_sources_{args.dataset}")
    out = ProfileWriter(settings.EVIDENCE_ROOT / "data_profile" / args.dataset,
                        skip_existing=args.resume)
    print(f"profiling {args.dataset} -> {out.out_dir}", flush=True)

    # The sources are ~9,250 small files. Opening them for every profile would
    # repeat the cost dozens of times, and caching 108 million rows in memory
    # does not fit this machine. So the raw rows are copied once, unchanged,
    # into a compact Parquet working copy, and every profile reads that copy.
    staging = settings.SCRATCH_ROOT / "profiling" / args.dataset
    copy_complete = all((staging / part / "_SUCCESS").is_file()
                        for part in ("events", "order_lines"))
    if args.reuse_staging and copy_complete:
        print(f"  reusing working copy {staging}", flush=True)
    else:
        sources.read_events(spark, contract).write.mode("overwrite").parquet(
            str(staging / "events"))
        sources.read_order_lines(spark, contract).write.mode("overwrite").parquet(
            str(staging / "order_lines"))
    events = spark.read.parquet(str(staging / "events"))
    # Not cached: the compact copy is cheap to reread, and holding it in memory
    # pushed the driver past the container's 6 GiB in the first full run.
    lines = spark.read.parquet(str(staging / "order_lines"))
    products = sources.read_products(spark, dataset_dir).cache()
    corrections = sources.read_corrections(spark, dataset_dir).cache()
    promotions = sources.read_promotions(spark, dataset_dir).cache()
    print(f"  working copy holds {events.count():,} event rows and {lines.count():,} "
          f"order lines ({time.time() - started:.0f}s)", flush=True)

    profile_event_duplicates(out, events)
    profile_event_types(out, events)
    profile_event_dates(out, events)
    profile_arrival_lag(out, events)
    profile_event_values(out, events, products)
    profile_reference_integrity(out, events, lines, products)
    profile_order_duplicates(out, lines)
    profile_order_status(out, lines)
    profile_order_values(out, lines)
    profile_order_vs_purchase_time(out, events, lines)
    profile_corrections(out, corrections, lines)
    profile_promotions(out, promotions, products)

    print(f"\n{len(out.written)} profiles written, {len(out.skipped)} skipped as already "
          f"written, in {out.out_dir} ({time.time() - started:.0f}s)")
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
