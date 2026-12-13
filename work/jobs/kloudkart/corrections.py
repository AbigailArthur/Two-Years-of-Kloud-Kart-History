"""Finance's correction list: decide what applies, then merge it between two tags.

The rules are recorded in decisions/0003-duplicates-and-corrections.md:

1. lines that do not fit the CSV schema       -> quarantine malformed_correction
2. exact duplicate rows                       -> quarantine duplicate_correction
3. one order line listed with two amounts     -> quarantine conflicting_correction
4. order line not in the curated table        -> quarantine order_line_not_found
5. amount below zero or above the line value  -> quarantine invalid_correction_amount
6. one line listed twice with the same amount -> the latest raised is kept, the other
   but different reasons                         quarantined superseded_correction
7. the rest: tag the table, MERGE, tag again

Every corrected line carries Finance's reason in correction_reason (added to
the table later, without rewriting it: ADR-0006). A reason that is missing or
different is filled in without moving the before tag, so the auditor's
before/after figures stay exactly the ones Finance's amounts produced.

The MERGE sets each line to the corrected amount; it never adds to it, so it
can be applied again after every rebuild with the same result. Only lines
whose stored values differ from the correction are merged, so a run that
did not reload the corrected month rewrites nothing.
"""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from kloudkart import schemas, tables

TAG_BEFORE = "finance-corrections-before"
TAG_AFTER = "finance-corrections-after"
SOURCE = "finance_corrections"
KEY = ["order_id", "line_no"]
VALUE_COLUMNS = ["order_id", "line_no", "correct_discount_ghs", "reason", "raised_on"]


def _quarantine(frame: DataFrame, reason: str, detail: F.Column) -> DataFrame:
    return frame.select(
        F.lit(SOURCE).alias("source"), F.lit(reason).alias("reason"),
        F.concat_ws("#", "order_id", F.col("line_no").cast("string")).alias("record_key"),
        F.lit(None).cast("date").alias("month"),
        F.lit(None).cast("string").alias("source_file"),
        detail.alias("detail"))


def classify(raw: DataFrame, order_lines: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Raw correction rows -> (corrections to apply, quarantine records).

    `raw` is sources.read_corrections(); `order_lines` the curated table.
    """
    corrupt = F.col(schemas.CORRUPT_RECORD_COLUMN)
    malformed = (raw.filter(corrupt.isNotNull())
                 .select(F.lit(SOURCE).alias("source"),
                         F.lit("malformed_correction").alias("reason"),
                         corrupt.alias("record_key"),
                         F.lit(None).cast("date").alias("month"),
                         F.lit(None).cast("string").alias("source_file"),
                         F.lit("line does not fit the correction file's schema").alias("detail")))
    rows = raw.filter(corrupt.isNull()).select(VALUE_COLUMNS)

    copy_rank = F.row_number().over(Window.partitionBy(*VALUE_COLUMNS).orderBy(*VALUE_COLUMNS))
    ranked = rows.withColumn("copy_rank", copy_rank)
    duplicates = _quarantine(ranked.filter("copy_rank > 1"), "duplicate_correction",
                             F.lit("exact copy of another row in the list"))
    distinct = ranked.filter("copy_rank = 1").drop("copy_rank")

    amounts = F.size(F.collect_set("correct_discount_ghs").over(Window.partitionBy(*KEY)))
    with_amounts = distinct.withColumn("amounts_listed", amounts)
    conflicting = _quarantine(with_amounts.filter("amounts_listed > 1"), "conflicting_correction",
                              F.lit("the same order line is listed with different amounts"))
    agreed = with_amounts.filter("amounts_listed = 1").drop("amounts_listed")
    # One amount, but the line listed more than once with different reasons:
    # one row must win, or the MERGE would match two source rows to one line.
    latest_first = Window.partitionBy(*KEY).orderBy(F.desc("raised_on"), "reason")
    by_recency = agreed.withColumn("recency", F.row_number().over(latest_first))
    superseded = _quarantine(by_recency.filter("recency > 1"), "superseded_correction",
                             F.lit("same line and amount listed again; the latest raised is kept"))
    single = by_recency.filter("recency = 1").drop("recency")

    lines = order_lines.select(*KEY, "quantity", "unit_price_ghs", "discount_ghs",
                               "corrected_by_finance", "correction_reason", "order_ts")
    joined = single.join(lines, KEY, "left")
    not_found = _quarantine(joined.filter(F.col("quantity").isNull()), "order_line_not_found",
                            F.concat(F.lit("reason given: "), F.col("reason")))
    found = joined.filter(F.col("quantity").isNotNull())
    line_value = F.col("quantity") * F.col("unit_price_ghs")
    bad_amount = (F.col("correct_discount_ghs") < 0) | (F.col("correct_discount_ghs") > line_value)
    invalid = _quarantine(found.filter(bad_amount), "invalid_correction_amount",
                          F.concat(F.lit("corrected discount "),
                                   F.col("correct_discount_ghs").cast("string"),
                                   F.lit(" outside 0 to line value "),
                                   line_value.cast("string")))
    applicable = found.filter(~bad_amount)

    quarantine = (malformed.unionByName(duplicates).unionByName(conflicting)
                  .unionByName(superseded).unionByName(not_found).unionByName(invalid))
    return applicable, quarantine


def needing_change(applicable: DataFrame) -> DataFrame:
    """Corrections whose order line does not already hold the corrected amount."""
    return applicable.filter((F.col("discount_ghs") != F.col("correct_discount_ghs"))
                             | ~F.col("corrected_by_finance"))


def needing_reason(applicable: DataFrame) -> DataFrame:
    """Corrected lines whose correction_reason is missing or not Finance's reason."""
    return applicable.filter(~F.col("correction_reason").eqNullSafe(F.col("reason")))


def _plain_copy(spark: SparkSession, frame: DataFrame) -> DataFrame:
    # The MERGE source must not carry the plan that read order_lines: Spark 4.1
    # cannot plan the MERGE when its source still points at the target table.
    # The list is Finance's (under 2,000 rows), so copy it into a plain table.
    return spark.createDataFrame(frame.collect(), frame.schema)


def _merge(spark: SparkSession, source: DataFrame, assignments: str) -> None:
    source.createOrReplaceTempView("finance_corrections_to_apply")
    spark.sql(f"""
        MERGE INTO {tables.ORDER_LINES} AS target
        USING finance_corrections_to_apply AS correction
        ON target.order_id = correction.order_id AND target.line_no = correction.line_no
        WHEN MATCHED THEN UPDATE SET {assignments}""")


def apply(spark: SparkSession, applicable: DataFrame) -> dict:
    """Tag, MERGE the corrections that change an amount, tag again; then fill in reasons.

    Returns the snapshot ids, the number of amounts changed and the number of
    reasons filled in. When nothing needs changing (the corrected month was
    not reloaded), nothing is written and the tags stay where they are.
    """
    outcome = {"lines_changed": 0, "reasons_filled": 0, "before": None, "after": None}
    amounts = _plain_copy(spark, needing_change(applicable)
                          .select(*KEY, "correct_discount_ghs", "reason"))
    outcome["lines_changed"] = amounts.count()
    if outcome["lines_changed"]:
        outcome["before"] = tables.latest_snapshot(spark, tables.ORDER_LINES)["snapshot_id"]
        tables.create_tag(spark, tables.ORDER_LINES, TAG_BEFORE, outcome["before"])
        _merge(spark, amounts, "target.discount_ghs = correction.correct_discount_ghs, "
                               "target.corrected_by_finance = true, "
                               "target.correction_reason = correction.reason")
    # Lines whose amount is already right but whose reason is missing (lines
    # corrected before the column existed) or changed: only the reason is
    # written, and only the after tag moves, so 'before' keeps its meaning.
    reasons = _plain_copy(spark, needing_reason(applicable)
                          .join(amounts.select(*KEY), KEY, "left_anti")
                          .select(*KEY, "reason"))
    outcome["reasons_filled"] = reasons.count()
    if outcome["reasons_filled"]:
        _merge(spark, reasons, "target.correction_reason = correction.reason")
    if outcome["lines_changed"] or outcome["reasons_filled"]:
        outcome["after"] = tables.latest_snapshot(spark, tables.ORDER_LINES)["snapshot_id"]
        tables.create_tag(spark, tables.ORDER_LINES, TAG_AFTER, outcome["after"])
    return outcome
