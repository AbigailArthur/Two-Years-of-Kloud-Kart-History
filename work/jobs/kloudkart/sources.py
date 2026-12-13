"""Read the source exports with explicit schemas, behind a schema contract.

Spark reading Parquet with an explicit schema does not fail when a column is
renamed or retyped: it quietly returns nulls. So before anything is read, the
contract check opens every file's footer (metadata only, never the data) and
requires it to match exactly one known layout from schemas.py that is allowed
in the file's folder. Any other file - a changed column, an unknown layout, a
file that is not Parquet - stops the run with a message naming the file and
the difference. A run either reads correctly or does not run.
"""

from __future__ import annotations

import re
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import date
from pathlib import Path

import pyarrow.parquet as pq
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from kloudkart import schemas
from kloudkart.schemas import Layout

PARTITIONED_SOURCES = ("clickstream", "orders")
PRODUCTS_FILE = "reference/products.parquet"
PROMOTIONS_FILE = "reference/promotions.csv"
CORRECTIONS_FILE = "corrections/finance_corrections.csv"
MAX_FILES_SHOWN = 5


class SchemaContractError(RuntimeError):
    """A source file does not match any layout the pipeline knows how to read."""


@dataclass(frozen=True)
class SourceFile:
    path: Path
    source: str
    partition: str          # folder path below the source, e.g. "ingest_date=2025-07-14"


@dataclass
class ContractResult:
    files_by_layout: dict[str, list[SourceFile]] = field(default_factory=lambda: defaultdict(list))
    rows_by_layout: dict[str, int] = field(default_factory=lambda: defaultdict(int))
    violations: list[str] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        return not self.violations


def read_footer(path: Path) -> tuple[dict[str, str], int]:
    """(column name -> type name, row count), read from the Parquet footer only."""
    with pq.ParquetFile(path) as parquet_file:
        columns = {f.name: str(f.type) for f in parquet_file.schema_arrow}
        return columns, parquet_file.metadata.num_rows


def footer_columns(path: Path) -> dict[str, str]:
    """Column name -> type name, read from the Parquet footer only."""
    return read_footer(path)[0]


def describe_difference(expected: dict[str, str], found: dict[str, str]) -> str:
    missing = sorted(set(expected) - set(found))
    extra = sorted(set(found) - set(expected))
    retyped = sorted(name for name in set(expected) & set(found)
                     if expected[name] != found[name])
    parts = []
    if missing:
        parts.append("missing " + ", ".join(missing))
    if extra:
        parts.append("unexpected " + ", ".join(f"{n} ({found[n]})" for n in extra))
    if retyped:
        parts.append("changed type " + ", ".join(
            f"{n} {expected[n]} -> {found[n]}" for n in retyped))
    return "; ".join(parts) or "no difference"


def discover_files(dataset_dir: Path) -> list[SourceFile]:
    """Every file under the partitioned sources, Parquet or not."""
    found = []
    for source in PARTITIONED_SOURCES:
        root = dataset_dir / source
        if not root.is_dir():
            raise SchemaContractError(f"source folder missing: {root}")
        for path in sorted(p for p in root.rglob("*") if p.is_file()):
            found.append(SourceFile(path, source, path.parent.relative_to(root).as_posix()))
    return found


def check_contract(dataset_dir: Path) -> ContractResult:
    """Match every source file to exactly one known layout allowed in its folder."""
    result = ContractResult()
    problems: dict[str, list[str]] = defaultdict(list)
    for item in discover_files(dataset_dir):
        if item.path.suffix != ".parquet":
            problems["not a Parquet file"].append(str(item.path))
            continue
        allowed = [layout for layout in schemas.PARTITIONED_LAYOUTS
                   if layout.source == item.source
                   and re.match(layout.folder_pattern, item.partition)]
        if not allowed:
            problems[f"folder '{item.partition}' matches no known layout"].append(str(item.path))
            continue
        found, rows = read_footer(item.path)
        matches = [layout for layout in allowed if schemas.expected_columns(layout) == found]
        if len(matches) == 1:
            result.files_by_layout[matches[0].name].append(item)
            result.rows_by_layout[matches[0].name] += rows
            continue
        if len(matches) > 1:  # would mean two declared layouts are identical
            problems["matches more than one layout: " + ", ".join(m.name for m in matches)
                     ].append(str(item.path))
            continue
        nearest = min(allowed, key=lambda layout: len(
            set(schemas.expected_columns(layout).items()) ^ set(found.items())))
        diff = describe_difference(schemas.expected_columns(nearest), found)
        problems[f"columns differ from {nearest.name}: {diff}"].append(str(item.path))

    for reason, paths in problems.items():
        shown = "\n      ".join(paths[:MAX_FILES_SHOWN])
        more = f"\n      ... and {len(paths) - MAX_FILES_SHOWN} more" if len(paths) > MAX_FILES_SHOWN else ""
        result.violations.append(f"{len(paths)} file(s): {reason}\n      {shown}{more}")
    return result


def require_contract(dataset_dir: Path) -> ContractResult:
    """Run the contract check and stop loudly if any file breaks it."""
    result = check_contract(dataset_dir)
    if not result.ok:
        raise SchemaContractError(
            "SCHEMA CONTRACT FAILED - nothing was read. Each file must match a layout "
            "in kloudkart/schemas.py.\n  " + "\n  ".join(result.violations))
    return result


def read_layout(spark: SparkSession, layout: Layout, files: list[SourceFile]) -> DataFrame:
    """Read the files of one layout with its explicit schema, keeping lineage.

    Files are passed one by one, so Spark does no partition discovery (which
    would infer column types from folder names).
    """
    if not files:
        raise ValueError(f"no files to read for layout {layout.name}")
    return (spark.read.schema(layout.schema)
            .parquet(*[str(item.path) for item in files])
            .withColumn("source_file", F.col("_metadata.file_path"))
            .withColumn("source_layout", F.lit(layout.name)))


def read_products(spark: SparkSession, dataset_dir: Path) -> DataFrame:
    path = dataset_dir / PRODUCTS_FILE
    found = footer_columns(path)
    expected = schemas.expected_columns(schemas.PRODUCTS)
    if found != expected:
        raise SchemaContractError(
            f"SCHEMA CONTRACT FAILED for {path}: {describe_difference(expected, found)}")
    return spark.read.schema(schemas.PRODUCTS.schema).parquet(str(path))


def _read_csv(spark: SparkSession, path: Path, schema, **formats) -> DataFrame:
    """Read a CSV with an explicit schema; malformed lines are kept, not dropped."""
    if not path.is_file():
        raise SchemaContractError(f"source file missing: {path}")
    # A new StructType: StructType.add() would change the shared schema in place.
    full_schema = StructType(list(schema.fields)
                             + [StructField(schemas.CORRUPT_RECORD_COLUMN, StringType(), True)])
    reader = (spark.read.schema(full_schema)
              .option("header", "true")
              .option("enforceSchema", "false")   # header names must match the schema
              .option("mode", "PERMISSIVE")
              .option("columnNameOfCorruptRecord", schemas.CORRUPT_RECORD_COLUMN))
    for key, value in formats.items():
        reader = reader.option(key, value)
    return reader.csv(str(path))


def read_promotions(spark: SparkSession, dataset_dir: Path) -> DataFrame:
    return _read_csv(spark, dataset_dir / PROMOTIONS_FILE, schemas.PROMOTIONS_SCHEMA,
                     timestampNTZFormat=schemas.PROMOTIONS_TIMESTAMP_FORMAT)


def read_corrections(spark: SparkSession, dataset_dir: Path) -> DataFrame:
    return _read_csv(spark, dataset_dir / CORRECTIONS_FILE, schemas.CORRECTIONS_SCHEMA,
                     dateFormat=schemas.CORRECTIONS_DATE_FORMAT)


# ---------------------------------------------------------------------------
# All files of one source, aligned to one set of columns. Values are kept as
# exported: this is the raw view the profiling and cleaning steps start from.
# The only change is the type of the old storefront's event_ts: it has no time
# zone, and is read as UTC (Ghana keeps GMT all year, see settings.py).
# ---------------------------------------------------------------------------

def _arrival_partition() -> F.Column:
    """The folder a file arrived in, e.g. 'ingest_date=2025-07-14' or 'year=2025/month=07'."""
    return F.regexp_extract("source_file", r"/clickstream/(.+)/[^/]+$", 1)


EVENT_COLUMNS = ["event_id", "session_id", "customer_id", "product_id", "event_type",
                 "event_ts", "price_ghs", "price_pesewas", "device", "city", "referrer",
                 "order_id", "app_version", "source_file", "source_layout"]


def arrival_month(item: SourceFile) -> date:
    """First day of the month a clickstream file arrived in, from its folder name."""
    found = re.match(r"^year=(\d{4})/month=(\d{2})$", item.partition)
    if found:
        return date(int(found.group(1)), int(found.group(2)), 1)
    found = re.match(r"^ingest_date=(\d{4})-(\d{2})-\d{2}$", item.partition)
    if found:
        return date(int(found.group(1)), int(found.group(2)), 1)
    raise SchemaContractError(f"cannot tell the arrival month of {item.path}")


def read_events(spark: SparkSession, contract: ContractResult,
                arrival_months: set[date] | None = None) -> DataFrame:
    """Clickstream rows from both storefronts, with lineage columns.

    arrival_months limits the read to files that arrived in those months (each
    given as its first day); None reads every file.
    """
    frames = []
    for layout in (schemas.CLICKSTREAM_LEGACY, schemas.CLICKSTREAM_PLATFORM):
        files = [item for item in contract.files_by_layout[layout.name]
                 if arrival_months is None or arrival_month(item) in arrival_months]
        if not files:
            continue
        frame = read_layout(spark, layout, files)
        if layout is schemas.CLICKSTREAM_LEGACY:
            frame = (frame
                     .withColumn("event_ts", F.col("event_ts").cast("timestamp"))
                     .withColumn("price_pesewas", F.lit(None).cast("long"))
                     .withColumn("app_version", F.lit(None).cast("string")))
        else:
            frame = frame.withColumn("price_ghs", F.lit(None).cast("double"))
        frames.append(frame.select(EVENT_COLUMNS))
    if not frames:
        raise ValueError(f"no clickstream files arrived in {sorted(arrival_months or [])}")
    events = frames[0]
    for frame in frames[1:]:
        events = events.unionByName(frame)
    return events.withColumn("arrival_partition", _arrival_partition())


def read_order_lines(spark: SparkSession, contract: ContractResult) -> DataFrame:
    """Every order line from every monthly export, with lineage columns.

    customer_id is kept as text, the wider of the two exported types
    (old exports: 12345; new exports: "C0012345").
    """
    frames = []
    for layout in (schemas.ORDERS_LEGACY, schemas.ORDERS_PLATFORM):
        files = contract.files_by_layout[layout.name]
        if files:
            frames.append(read_layout(spark, layout, files)
                          .withColumn("customer_id", F.col("customer_id").cast("string")))
    lines = frames[0]
    for frame in frames[1:]:
        lines = lines.unionByName(frame)
    return lines.withColumn(
        "export_date",
        F.to_date(F.regexp_extract("source_file", r"export_date=(\d{4}-\d{2}-\d{2})", 1)))
