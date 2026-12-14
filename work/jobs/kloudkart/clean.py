"""Cleaning rules: turn the raw source rows into curated rows.

Every rule here is one recorded in data_findings.md or an ADR; the comments
name which. Functions take and return DataFrames and never write anything, so
the same rules serve a full rebuild, a single month and the tests.

Each cleaning step returns two DataFrames: the rows that go forward, and the
rows that do not, as quarantine records (see QUARANTINE_COLUMNS) with a
reason, so every raw row is accounted for.
"""

from __future__ import annotations

from datetime import date

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window

# The period the history covers (project brief).
HISTORY_START = date(2024, 10, 1)
HISTORY_END = date(2026, 9, 30)

# One event vocabulary for both storefronts (data_findings.md, finding 2).
EVENT_TYPE_MAP = {
    "page_view": "view", "view": "view",
    "cart_add": "cart_add", "add_to_cart": "cart_add",
    "search": "search", "wishlist": "wishlist", "purchase": "purchase",
}
KNOWN_STATUSES = ("delivered", "pending", "cancelled", "returned")
KNOWN_CHANNELS = ("web", "app", "whatsapp")

# The app payment path recorded order times one hour late from March 2025 to
# April 2026 (finding 3). An order is corrected when its recorded time is this
# many seconds after its own purchase event; the normal gap is 5 to 60 seconds
# (ADR-0001, decision 3).
CLOCK_SHIFT_SECONDS = 3600
CLOCK_SHIFT_MIN_GAP = 3000
CLOCK_SHIFT_MAX_GAP = 4200

# Business columns of an event (everything except lineage): two copies of an
# event with equal values here are exact duplicates.
EVENT_BUSINESS_COLUMNS = ["event_id", "session_id", "customer_id", "product_id",
                          "event_type", "event_ts", "price_ghs", "price_pesewas",
                          "device", "city", "referrer", "order_id", "app_version"]

QUARANTINE_COLUMNS = ["source", "reason", "record_key", "month", "source_file", "detail"]

MONEY = "decimal(12,2)"

# Order lines record the catalogue list price, with the discount in its own
# column (data_findings.md). In every export file of the history the typical
# line costs its list price (evidence/drills/rehearsal_11_price_ratio_history.txt).
# A file whose median price/list ratio is outside these limits is in other
# units (pesewas: 100) or another column, with names and types unchanged, so the
# schema contract cannot see it; it would publish wrong revenue (drill 2).
PRICE_RATIO_LIMITS = (0.5, 2.0)


class ValueContractError(RuntimeError):
    """A column holds a value the cleaning rules do not know how to handle."""


def month_start(column: str) -> F.Column:
    """First day of the month of a timestamp column, as a date."""
    return F.trunc(F.col(column), "month")


def _require_known_values(frame: DataFrame, column: str, allowed, what: str) -> None:
    unknown = [row[0] for row in frame.select(column).distinct()
               .filter(~F.col(column).isin(list(allowed)) | F.col(column).isNull())
               .limit(20).collect()]
    if unknown:
        raise ValueContractError(
            f"VALUE CONTRACT FAILED: unknown {what} {sorted(map(str, unknown))} in column "
            f"'{column}'. Add them to kloudkart/clean.py only once their meaning is known.")


def require_catalogue_prices(raw: DataFrame, products: DataFrame) -> None:
    """Stop if any export file's typical price is far from the catalogue's list price."""
    low, high = PRICE_RATIO_LIMITS
    ratio = F.col("unit_price_ghs").cast("double") / F.col("list_price_ghs").cast("double")
    files = (raw.filter(F.col("unit_price_ghs") > 0)
             .join(F.broadcast(products.select("product_id", "list_price_ghs")), "product_id")
             .groupBy("source_file")
             .agg(F.percentile_approx(ratio, 0.5).alias("median_ratio"))
             .filter((F.col("median_ratio") < low) | (F.col("median_ratio") > high))
             .orderBy("source_file").limit(20).collect())
    if files:
        shown = "\n      ".join(f"{row.source_file} (median {row.median_ratio:g})" for row in files)
        raise ValueContractError(
            f"VALUE CONTRACT FAILED: in {len(files)} order export file(s) the typical "
            f"unit_price_ghs is not the catalogue's list price (median price/list ratio "
            f"outside {low}-{high}; 100 means pesewas). The run stopped before writing "
            f"events or order lines.\n      {shown}")


# ------------------------------------------------------------------ events

def clean_events(raw: DataFrame, products: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Raw events (sources.read_events) -> (curated events, quarantine records).

    - one row per event_id; extra copies are quarantined (ADR-0003)
    - one event vocabulary (finding 2); unknown types stop the run
    - prices in cedis as exact decimals (finding 9)
    - anonymous shoppers always have an empty customer_id (finding 10)
    - events outside the history period are kept and flagged (data_findings.md)
    """
    _require_known_values(raw, "event_type", EVENT_TYPE_MAP, "event types")

    # Duplicates are rare (0.4%), so only ids seen more than once are ranked;
    # the other 99.6% of rows skip the sort entirely. The list of repeated ids
    # is small (about 430,000 on the full history), so it is kept in memory and
    # broadcast: the 108 million events are then matched against it where they
    # are read, instead of all being shuffled across disk to meet it (measured
    # in runtime_report.md: this join was most of the events step).
    repeated_ids = (raw.groupBy("event_id").count().filter("count > 1")
                    .select("event_id", F.lit(True).alias("is_repeated"))).cache()
    tagged = raw.join(F.broadcast(repeated_ids), "event_id", "left")
    first_arrival = Window.partitionBy("event_id").orderBy("arrival_partition", "source_file")
    fingerprint = F.xxhash64(*EVENT_BUSINESS_COLUMNS)
    ranked = (tagged.filter(F.col("is_repeated"))
              .withColumn("copy_rank", F.row_number().over(first_arrival))
              .withColumn("first_fingerprint", F.first(fingerprint).over(first_arrival))
              .withColumn("fingerprint", fingerprint))
    kept = (tagged.filter(F.col("is_repeated").isNull()).drop("is_repeated")
            .unionByName(ranked.filter("copy_rank = 1")
                         .drop("is_repeated", "copy_rank", "first_fingerprint", "fingerprint")))
    quarantine = (ranked.filter("copy_rank > 1")
                  .select(F.lit("events").alias("source"),
                          F.when(F.col("fingerprint") == F.col("first_fingerprint"),
                                 "duplicate_event")
                          .otherwise("conflicting_duplicate_event").alias("reason"),
                          F.col("event_id").alias("record_key"),
                          month_start("event_ts").alias("month"),
                          "source_file",
                          F.concat(F.lit("arrived in "), F.col("arrival_partition"))
                          .alias("detail")))

    type_map = F.create_map(*[F.lit(x) for pair in EVENT_TYPE_MAP.items() for x in pair])
    curated = (kept
               .join(F.broadcast(products.select("product_id", "category")), "product_id", "left")
               .select(
                   "event_id", "session_id",
                   F.when(F.col("customer_id") > 0, F.col("customer_id"))
                   .cast("bigint").alias("customer_id"),
                   "product_id", "category",
                   type_map[F.col("event_type")].alias("event_type"),
                   "event_ts",
                   F.to_date("event_ts").alias("event_date"),
                   F.coalesce(
                       F.round(F.col("price_ghs"), 2).cast(MONEY),
                       (F.col("price_pesewas").cast("decimal(14,0)") / 100).cast(MONEY))
                   .alias("price_ghs"),
                   "device", "city", "referrer", "order_id", "app_version",
                   F.when(F.col("source_layout") == "clickstream_legacy", "old_storefront")
                   .otherwise("new_platform").alias("source_platform"),
                   F.to_date("event_ts").between(F.lit(HISTORY_START), F.lit(HISTORY_END))
                   .alias("in_history_period"),
                   "source_file"))
    return curated, quarantine


# ------------------------------------------------------------------ orders

def clean_order_lines(raw: DataFrame, products: DataFrame,
                      purchase_events: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Raw order lines (sources.read_order_lines) -> (curated lines, quarantine).

    `purchase_events` is the curated events table, or the part of it that
    covers these orders; it supplies each order's purchase time for the
    one-hour correction.

    - one row per (order_id, line_no), latest export wins (ADR-0003, finding 1)
    - app orders recorded one hour late are corrected, the exported time kept
      (ADR-0001, decision 3, finding 3)
    - one numeric customer_id (finding 10)
    - unknown statuses or channels stop the run (prices are checked before any
      table is written: require_catalogue_prices)
    """
    _require_known_values(raw, "status", KNOWN_STATUSES, "order statuses")
    _require_known_values(raw, "channel", KNOWN_CHANNELS, "order channels")

    # The time correction comes first, so every copy of a line, kept or not,
    # is assigned to the same (corrected) month.
    purchase_times = (purchase_events
                      .filter((F.col("event_type") == "purchase") & F.col("order_id").isNotNull())
                      .groupBy("order_id").agg(F.max("event_ts").alias("purchase_event_ts")))
    recorded_ts = F.col("order_ts").cast("timestamp")
    gap = F.unix_timestamp(recorded_ts) - F.unix_timestamp("purchase_event_ts")
    shifted = ((F.col("channel") == "app")
               & gap.between(CLOCK_SHIFT_MIN_GAP, CLOCK_SHIFT_MAX_GAP))
    timed = (raw.join(purchase_times, "order_id", "left")
             .withColumn("order_ts_corrected", F.coalesce(shifted, F.lit(False)))
             .withColumn("order_ts_as_exported", recorded_ts)
             .withColumn("order_ts", F.when(
                 F.col("order_ts_corrected"),
                 recorded_ts - F.expr(f"INTERVAL {CLOCK_SHIFT_SECONDS} SECONDS"))
                 .otherwise(recorded_ts)))

    latest_first = (Window.partitionBy("order_id", "line_no")
                    .orderBy(F.desc("export_date"), F.desc("exported_at")))
    ranked = timed.withColumn("export_rank", F.row_number().over(latest_first))
    quarantine = (ranked.filter("export_rank > 1")
                  .select(F.lit("order_lines").alias("source"),
                          F.lit("superseded_by_later_export").alias("reason"),
                          F.concat_ws("#", "order_id", F.col("line_no").cast("string"))
                          .alias("record_key"),
                          month_start("order_ts").alias("month"),
                          "source_file",
                          F.concat(F.lit("exported "), F.col("export_date").cast("string"))
                          .alias("detail")))

    curated = (ranked.filter("export_rank = 1")
               .join(F.broadcast(products.select("product_id", "category")), "product_id", "left")
               .select(
                   "order_id", "line_no",
                   F.regexp_replace("customer_id", "^C", "").cast("bigint").alias("customer_id"),
                   "product_id", "category", "quantity", "unit_price_ghs",
                   "discount_ghs",
                   F.col("discount_ghs").alias("discount_as_exported"),
                   F.lit(False).alias("corrected_by_finance"),
                   "promo_code",
                   "order_ts",
                   F.to_date("order_ts").alias("order_date"),
                   "order_ts_as_exported", "order_ts_corrected",
                   "channel", "city", "status",
                   F.col("exported_at").cast("timestamp").alias("exported_at"),
                   "export_date", "source_file",
                   # Filled in by Finance's corrections (ADR-0006).
                   F.lit(None).cast("string").alias("correction_reason")))
    return curated, quarantine
