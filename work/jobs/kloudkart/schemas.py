"""Explicit schemas for every source export, one per column layout.

The layouts were found by the source-exports audit
(evidence/source_exports_audit/history_column_layouts.csv); each schema below
lists exactly those columns and types. Nothing is ever inferred or merged.

Each layout also names the folders it may appear in. A file is read only if
its footer matches exactly one layout allowed in its folder (see sources.py).
"""

from __future__ import annotations

from dataclasses import dataclass

from pyspark.sql.types import (
    DataType, DateType, DecimalType, DoubleType, IntegerType, LongType,
    StringType, StructField, StructType, TimestampNTZType, TimestampType,
)

MONEY = DecimalType(12, 2)


def _schema(*columns: tuple[str, DataType]) -> StructType:
    return StructType([StructField(name, dtype, nullable=True) for name, dtype in columns])


@dataclass(frozen=True)
class Layout:
    """One known column layout of a source export."""
    name: str               # e.g. "clickstream_legacy"
    source: str             # top-level folder under the dataset, e.g. "clickstream"
    folder_pattern: str     # regex the file's partition path must match
    schema: StructType
    description: str


# Old storefront, up to the cut-over on 12 July 2025: one folder per calendar
# month of arrival. Timestamps carry no time zone; prices are cedis as floats;
# anonymous shoppers have a null customer_id.
CLICKSTREAM_LEGACY = Layout(
    name="clickstream_legacy",
    source="clickstream",
    folder_pattern=r"^year=\d{4}/month=\d{2}$",
    schema=_schema(
        ("event_id", StringType()),
        ("session_id", StringType()),
        ("customer_id", LongType()),
        ("product_id", IntegerType()),
        ("event_type", StringType()),
        ("event_ts", TimestampNTZType()),
        ("price_ghs", DoubleType()),
        ("device", StringType()),
        ("city", StringType()),
        ("referrer", StringType()),
        ("order_id", StringType()),
    ),
    description="old storefront events, monthly arrival folders",
)

# New platform, from 14 July 2025: one folder per day of arrival. Timestamps
# are UTC; prices are integer pesewas (1/100 cedi); app_version is new.
CLICKSTREAM_PLATFORM = Layout(
    name="clickstream_platform",
    source="clickstream",
    folder_pattern=r"^ingest_date=\d{4}-\d{2}-\d{2}$",
    schema=_schema(
        ("event_id", StringType()),
        ("session_id", StringType()),
        ("customer_id", LongType()),
        ("product_id", IntegerType()),
        ("event_type", StringType()),
        ("event_ts", TimestampType()),
        ("price_pesewas", LongType()),
        ("device", StringType()),
        ("city", StringType()),
        ("referrer", StringType()),
        ("order_id", StringType()),
        ("app_version", StringType()),
    ),
    description="new platform events, daily arrival folders",
)

_ORDER_COLUMNS_BEFORE_CUSTOMER = (
    ("order_id", StringType()),
    ("line_no", IntegerType()),
)
_ORDER_COLUMNS_AFTER_CUSTOMER = (
    ("product_id", IntegerType()),
    ("quantity", IntegerType()),
    ("unit_price_ghs", MONEY),
    ("discount_ghs", MONEY),
    ("promo_code", StringType()),
    ("order_ts", TimestampNTZType()),
    ("channel", StringType()),
    ("city", StringType()),
    ("status", StringType()),
    ("exported_at", TimestampNTZType()),
)

# Monthly order exports. The only difference between the two layouts is the
# type of customer_id (number, then text such as "C0012345"). Both live in
# export_date= folders, so the footer, not the folder, tells them apart.
ORDERS_LEGACY = Layout(
    name="orders_legacy",
    source="orders",
    folder_pattern=r"^export_date=\d{4}-\d{2}-\d{2}$",
    schema=_schema(*_ORDER_COLUMNS_BEFORE_CUSTOMER, ("customer_id", LongType()),
                   *_ORDER_COLUMNS_AFTER_CUSTOMER),
    description="order lines with numeric customer_id (exports before Aug 2025)",
)
ORDERS_PLATFORM = Layout(
    name="orders_platform",
    source="orders",
    folder_pattern=r"^export_date=\d{4}-\d{2}-\d{2}$",
    schema=_schema(*_ORDER_COLUMNS_BEFORE_CUSTOMER, ("customer_id", StringType()),
                   *_ORDER_COLUMNS_AFTER_CUSTOMER),
    description="order lines with text customer_id (exports from Aug 2025)",
)

PRODUCTS = Layout(
    name="products",
    source="reference",
    folder_pattern=r"^$",
    schema=_schema(
        ("product_id", IntegerType()),
        ("product_name", StringType()),
        ("category", StringType()),
        ("subcategory", StringType()),
        ("brand", StringType()),
        ("list_price_ghs", MONEY),
        ("launched_on", DateType()),
    ),
    description="product catalogue",
)

PARTITIONED_LAYOUTS = (CLICKSTREAM_LEGACY, CLICKSTREAM_PLATFORM, ORDERS_LEGACY, ORDERS_PLATFORM)

# CSV sources. Spark checks the header names against these schemas
# (enforceSchema=false); values are parsed with the formats given here.
PROMOTIONS_SCHEMA = _schema(
    ("promo_code", StringType()),
    ("promo_name", StringType()),
    ("category", StringType()),
    ("hero_product_id", IntegerType()),
    ("discount_pct", IntegerType()),
    ("starts_at_local", TimestampNTZType()),
    ("ends_at_local", TimestampNTZType()),
)
PROMOTIONS_TIMESTAMP_FORMAT = "yyyy-MM-dd HH:mm"

CORRECTIONS_SCHEMA = _schema(
    ("order_id", StringType()),
    ("line_no", IntegerType()),
    ("correct_discount_ghs", MONEY),
    ("reason", StringType()),
    ("raised_on", DateType()),
)
CORRECTIONS_DATE_FORMAT = "yyyy-MM-dd"

# Name of the column that keeps any CSV line that does not fit its schema, so
# a malformed line is counted and quarantined instead of silently dropped.
CORRUPT_RECORD_COLUMN = "_corrupt_record"


def arrow_type_name(dtype: DataType) -> str:
    """The type name pyarrow reports in a Parquet footer for a Spark type.

    Used by the contract check to compare a file's footer with a layout,
    without ever asking Spark to infer a schema.
    """
    if isinstance(dtype, StringType):
        return "string"
    if isinstance(dtype, IntegerType):
        return "int32"
    if isinstance(dtype, LongType):
        return "int64"
    if isinstance(dtype, DoubleType):
        return "double"
    if isinstance(dtype, DecimalType):
        return f"decimal128({dtype.precision}, {dtype.scale})"
    if isinstance(dtype, TimestampNTZType):
        return "timestamp[us]"
    if isinstance(dtype, TimestampType):
        return "timestamp[us, tz=UTC]"
    if isinstance(dtype, DateType):
        return "date32[day]"
    raise TypeError(f"no Parquet type mapping for {dtype}")


def expected_columns(layout: Layout) -> dict[str, str]:
    """Column name -> Parquet footer type name, for the contract check."""
    return {field.name: arrow_type_name(field.dataType) for field in layout.schema.fields}
