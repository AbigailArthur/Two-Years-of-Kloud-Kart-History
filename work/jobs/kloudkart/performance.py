"""Promotion performance: each promotion's window against comparable ordinary days.

The rules are recorded in decisions/0001-promotion-measurement-rules.md:

- A promotion is measured over [starts_at, ends_at), on its own category
  (category 'ALL' means the whole store), exactly as the analyst's report does.
- Comparable ordinary days: the same clock window moved by 1 to 4 weeks
  before and after. A candidate is skipped if any promotion touches its
  days, if it touches the storefront cut-over weekend, or if it falls
  outside the history. The baseline is the median of what remains, and the
  number of days used is reported next to it.
- Revenue = quantity x unit price - discount, in exact decimals. Gross leaves
  out cancelled lines; net also leaves out returned lines. Pending lines
  count, and their share of gross revenue is shown.
- Lift is reported as a difference and as a ratio.

Every window (promotion and baseline) is measured by the same code, so a
promotion and its baseline can never be counted differently. Windows are
joined to the events and order lines by date first, then by time, so the
join is a hash join on a small table rather than a scan per window.
"""

from __future__ import annotations

from datetime import date

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from kloudkart import clean

WEEKS_EACH_SIDE = 4
MIN_BASELINE_DAYS = 4                    # fewer is reported as a thin baseline
CUTOVER_FIRST_DAY = date(2025, 7, 12)   # storefront cut-over weekend: no trade (profile 03d)
CUTOVER_END = date(2025, 7, 14)         # first day after it
MEASURES = ["views", "cart_adds", "purchases", "orders", "gross_revenue_ghs", "net_revenue_ghs"]
MONEY = "decimal(14,2)"


def candidate_windows(promotions: DataFrame) -> DataFrame:
    """One row per promotion and offset: offset 0 is the promotion itself."""
    offsets = [7 * week for week in range(-WEEKS_EACH_SIDE, WEEKS_EACH_SIDE + 1)]
    days = F.make_dt_interval(F.col("offset_days"))
    return (promotions
            .select("promo_code", "category", "starts_at", "ends_at",
                    F.explode(F.array(*[F.lit(o) for o in offsets])).alias("offset_days"))
            .select("promo_code", "category", "offset_days",
                    (F.col("starts_at") + days).alias("window_start"),
                    (F.col("ends_at") + days).alias("window_end"))
            .withColumn("first_day", F.to_date("window_start"))
            .withColumn("end_day", F.date_add(F.to_date(F.col("window_end")
                                                         - F.expr("INTERVAL 1 MICROSECOND")), 1)))


def usable_windows(promotions: DataFrame) -> DataFrame:
    """The promotion windows plus the baseline windows that pass ADR-0001's rules."""
    windows = candidate_windows(promotions)
    any_promotion = promotions.select(F.col("starts_at").alias("p_start"),
                                      F.col("ends_at").alias("p_end"))
    # Days touched by a window: [first_day, end_day). Skip if a promotion overlaps them.
    touched = (windows.filter("offset_days != 0")
               .join(F.broadcast(any_promotion),
                     (F.col("p_start") < F.col("end_day").cast("timestamp"))
                     & (F.col("p_end") > F.col("first_day").cast("timestamp")), "left_semi"))
    baseline = (windows.filter("offset_days != 0")
                .join(touched, ["promo_code", "offset_days"], "left_anti")
                .filter(~((F.col("first_day") < F.lit(CUTOVER_END))
                          & (F.col("end_day") > F.lit(CUTOVER_FIRST_DAY))))
                .filter((F.col("first_day") >= F.lit(clean.HISTORY_START))
                        & (F.col("end_day") <= F.date_add(F.lit(clean.HISTORY_END), 1))))
    return windows.filter("offset_days = 0").unionByName(baseline)


def _window_days(windows: DataFrame) -> DataFrame:
    """Each window once per calendar day it touches: the equi-join key."""
    return windows.select(
        "promo_code", "offset_days", "category", "window_start", "window_end",
        F.explode(F.sequence("first_day", F.date_sub("end_day", 1))).alias("day"))


def _in_window(time_column: str) -> Column:
    category_matches = (F.col("w_category") == "ALL") | (F.col("w_category") == F.col("category"))
    return ((F.col(time_column) >= F.col("window_start"))
            & (F.col(time_column) < F.col("window_end")) & category_matches)


def _join_to_windows(frame: DataFrame, windows: DataFrame, date_column: str,
                     time_column: str) -> DataFrame:
    days = F.broadcast(_window_days(windows).withColumnRenamed("category", "w_category"))
    return (frame.join(days, frame[date_column] == days["day"])
            .filter(_in_window(time_column)))


def measure_events(events: DataFrame, windows: DataFrame) -> DataFrame:
    """views, cart_adds and purchases per window."""
    joined = _join_to_windows(events.select("event_date", "event_ts", "category", "event_type"),
                              windows, "event_date", "event_ts")
    return joined.groupBy("promo_code", "offset_days").agg(
        F.count_if(F.col("event_type") == "view").alias("views"),
        F.count_if(F.col("event_type") == "cart_add").alias("cart_adds"),
        F.count_if(F.col("event_type") == "purchase").alias("purchases"))


def measure_orders(order_lines: DataFrame, windows: DataFrame, discount_column: str) -> DataFrame:
    """orders, revenue, discount given and pending revenue per window.

    discount_column is 'discount_ghs' (after Finance's corrections) or
    'discount_as_exported' (before them).
    """
    lines = order_lines.select("order_id", "order_date", "order_ts", "category", "status",
                               (F.col("quantity") * F.col("unit_price_ghs")
                                - F.col(discount_column)).cast(MONEY).alias("line_value"),
                               F.col(discount_column).alias("discount"))
    joined = _join_to_windows(lines, windows, "order_date", "order_ts")
    kept = F.col("status") != "cancelled"
    zero = F.lit(0).cast(MONEY)

    def money_sum(condition: Column, value: str = "line_value") -> Column:
        return F.coalesce(F.sum(F.when(condition, F.col(value))), zero).cast(MONEY)

    return joined.groupBy("promo_code", "offset_days").agg(
        F.count_distinct(F.when(kept, F.col("order_id"))).alias("orders"),
        money_sum(kept).alias("gross_revenue_ghs"),
        money_sum(kept & (F.col("status") != "returned")).alias("net_revenue_ghs"),
        money_sum(F.col("status") == "pending").alias("pending_revenue_ghs"),
        money_sum(kept, "discount").alias("discount_given_ghs"))


def _exact_median(column: str) -> Column:
    """Median of a money column in exact decimals, rounded half up to the cent.

    Spark's median() works in floating point, so a median that falls exactly on
    half a cent (9,346.905) can round down. Taking the middle value, or the
    mean of the two middle values, of the sorted list keeps it exact.
    """
    values = F.sort_array(F.collect_list(column))
    n = F.size(values)
    middle = F.element_at(values, (F.floor(n / 2) + 1).cast("int"))
    lower = F.element_at(values, F.floor(n / 2).cast("int"))
    exact = F.when(n % 2 == 1, middle).otherwise((lower + middle) / 2)
    return F.round(exact, 2).cast(MONEY)


def _lift_columns(measure: str, money: bool) -> list[Column]:
    window, baseline = F.col(measure), F.col(f"{measure}_baseline")
    difference = window - baseline
    return [
        (difference.cast(MONEY) if money else difference).alias(f"{measure}_lift"),
        F.when(baseline > 0, F.round(window.cast("double") / baseline, 4))
        .alias(f"{measure}_lift_ratio"),
    ]


def build(promotions: DataFrame, windows: DataFrame, event_measures: DataFrame,
          order_measures: DataFrame, corrections_applied: bool, run_id: str) -> DataFrame:
    """One row per promotion: window, baseline median, lift, and the evidence.

    corrections_applied and run_id are stored on every row, so a row read by
    time travel says which figures it holds and which run produced it.
    """
    measured = (windows.select("promo_code", "offset_days", "first_day")
                .join(event_measures, ["promo_code", "offset_days"], "left")
                .join(order_measures, ["promo_code", "offset_days"], "left")
                .fillna(0, subset=["views", "cart_adds", "purchases", "orders"]))
    zero = F.lit(0).cast(MONEY)
    for column in ["gross_revenue_ghs", "net_revenue_ghs", "pending_revenue_ghs",
                   "discount_given_ghs"]:
        measured = measured.withColumn(column, F.coalesce(column, zero))

    window_rows = measured.filter("offset_days = 0").drop("offset_days", "first_day")
    baseline_rows = measured.filter("offset_days != 0")
    money = {"gross_revenue_ghs", "net_revenue_ghs"}
    baseline = baseline_rows.groupBy("promo_code").agg(
        F.count("*").cast("int").alias("baseline_days"),
        F.sort_array(F.collect_list("first_day")).alias("baseline_dates"),
        *[(_exact_median(m) if m in money else F.median(m)).alias(f"{m}_baseline")
          for m in MEASURES])

    result = (promotions
              .select("promo_code", "promo_name", "category", "discount_pct",
                      "starts_at", "ends_at",
                      F.round((F.unix_timestamp("ends_at") - F.unix_timestamp("starts_at"))
                              / 3600, 2).alias("window_hours"))
              .join(window_rows, "promo_code", "left")
              .join(baseline, "promo_code", "left")
              .withColumn("baseline_days", F.coalesce("baseline_days", F.lit(0))))
    columns = ["promo_code", "promo_name", "category", "discount_pct", "starts_at", "ends_at",
               "window_hours"]
    for measure in MEASURES:
        columns += [F.col(measure), F.col(f"{measure}_baseline"),
                    *_lift_columns(measure, measure in money)]
    columns += [
        "discount_given_ghs",
        F.when(F.col("gross_revenue_ghs") > 0,
               F.round(F.col("pending_revenue_ghs").cast("double")
                       / F.col("gross_revenue_ghs"), 4))
        .alias("pending_revenue_share"),
        F.when(F.col("views") > 0, F.round(F.col("purchases") / F.col("views"), 4))
        .alias("view_to_buy"),
        F.when(F.col("views_baseline") > 0,
               F.round(F.col("purchases_baseline") / F.col("views_baseline"), 4))
        .alias("view_to_buy_baseline"),
        "baseline_days", "baseline_dates",
        F.lit(corrections_applied).alias("finance_corrections_applied"),
        F.lit(run_id).alias("built_by_run"),
    ]
    return result.select(*columns).orderBy("starts_at")
