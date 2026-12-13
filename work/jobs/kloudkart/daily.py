"""Daily figures by category: the improvement beyond the brief.

Adwoa's questions now mostly look at the last 90 days by day and by category
(ADR-0006). Answering them from `events` means reading about 13 million rows
each time; this table holds one row per day and category (about 450 rows for
90 days), built from the same cleaned tables as promo_performance, so the two
always agree. Module 5B can add each new day to it.

A reprocessed month replaces only its own days here, after Finance's
corrections, so the figures always include them. Searches have no product, so
their row carries an empty category.
"""

from __future__ import annotations

from datetime import date

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from kloudkart import tables

MONEY = "decimal(14,2)"
COUNTS = ["events", "views", "cart_adds", "purchases", "searches", "wishlists",
          "order_lines", "orders"]
AMOUNTS = ["gross_revenue_ghs", "net_revenue_ghs", "pending_revenue_ghs", "discount_given_ghs"]


def _money(condition: Column, value: Column) -> Column:
    return F.coalesce(F.sum(F.when(condition, value)), F.lit(0)).cast(MONEY)


def build(events: DataFrame, order_lines: DataFrame) -> DataFrame:
    """One row per day and category; definitions as in promo_performance (ADR-0001)."""
    by_day = ["day", "category"]
    shopper = events.groupBy(F.col("event_date").alias("day"), "category").agg(
        F.count("*").alias("events"),
        F.count_if(F.col("event_type") == "view").alias("views"),
        F.count_if(F.col("event_type") == "cart_add").alias("cart_adds"),
        F.count_if(F.col("event_type") == "purchase").alias("purchases"),
        F.count_if(F.col("event_type") == "search").alias("searches"),
        F.count_if(F.col("event_type") == "wishlist").alias("wishlists"))
    kept = F.col("status") != "cancelled"
    value = F.col("quantity") * F.col("unit_price_ghs") - F.col("discount_ghs")
    sales = order_lines.groupBy(F.col("order_date").alias("day"), "category").agg(
        F.count("*").alias("order_lines"),
        F.count_distinct(F.when(kept, F.col("order_id"))).alias("orders"),
        _money(kept, value).alias("gross_revenue_ghs"),
        _money(kept & (F.col("status") != "returned"), value).alias("net_revenue_ghs"),
        _money(F.col("status") == "pending", value).alias("pending_revenue_ghs"),
        _money(kept, F.col("discount_ghs")).alias("discount_given_ghs"))
    joined = shopper.join(sales, by_day, "full")
    return joined.select(
        *by_day,
        *[F.coalesce(c, F.lit(0)).cast("bigint").alias(c) for c in COUNTS],
        *[F.coalesce(c, F.lit(0).cast(MONEY)).cast(MONEY).alias(c) for c in AMOUNTS])


def replace_days(frame: DataFrame, months: list[date] | None) -> None:
    """Replace the given months' days (all days when months is None) in one commit."""
    if months is None:
        frame.writeTo(tables.DAILY_CATEGORY).overwrite(F.lit(True))
        return
    condition = F.lit(False)
    for month in months:
        start, end = tables.month_range(month)
        condition = condition | ((F.col("day") >= F.lit(start)) & (F.col("day") < F.lit(end)))
    frame.writeTo(tables.DAILY_CATEGORY).overwrite(condition)
