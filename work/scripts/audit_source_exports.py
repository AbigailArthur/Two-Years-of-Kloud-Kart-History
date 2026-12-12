#!/usr/bin/env python3
"""Audit the source exports Kloud Kart supplied: files, bytes, rows and columns.

Reads only Parquet footers (metadata) and CSV lines. Nothing is opened for
writing, so the source exports stay untouched evidence. The counts written
here are the "source" side of the reconciliation: every curated or
quarantined row must trace back to a row counted here.

Outputs, in --out, all prefixed with --name (dev or history):
    <name>_rows_per_file.csv     one row per file: size, rows, column layout id
    <name>_column_layouts.csv    each distinct set of columns, where it is used
    <name>_totals_by_source.csv  totals per source and folder layout; the
                                 starting count for reconciliation

Usage, inside the spark container:
    python /home/jovyan/work/scripts/audit_source_exports.py \
        --data /home/jovyan/data/dev --name dev \
        --out /home/jovyan/work/evidence/source_exports_audit
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import sys
import time
from collections import defaultdict
from pathlib import Path

import pyarrow.parquet as pq

# Folders holding partitioned Parquet exports, relative to --data.
PARTITIONED_SOURCES = ("clickstream", "orders")
# Single-file reference exports, relative to --data.
SINGLE_PARQUET_SOURCES = {"products": "reference/products.parquet"}
CSV_SOURCES = {
    "promotions": "reference/promotions.csv",
    "finance_corrections": "corrections/finance_corrections.csv",
}


def describe_columns(schema) -> str:
    """Column names and types in file order, e.g. 'event_id:string; ...'."""
    return "; ".join(f"{field.name}:{field.type}" for field in schema)


def layout_id(columns: str) -> str:
    """Stable 8-character id for a column layout (names and types)."""
    return hashlib.sha1(columns.encode("utf-8")).hexdigest()[:8]


def folder_layout(partition: str) -> str:
    """Name of the first partition key, e.g. 'ingest_date' or 'year'."""
    return partition.split("=", 1)[0] if "=" in partition else "(none)"


def audit_parquet_file(path: Path, source: str, partition: str) -> dict:
    with pq.ParquetFile(path) as parquet_file:
        meta = parquet_file.metadata
        columns = describe_columns(parquet_file.schema_arrow)
    return {
        "source": source,
        "folder_layout": folder_layout(partition),
        "partition": partition,
        "file_name": path.name,
        "bytes": path.stat().st_size,
        "rows": meta.num_rows,
        "row_groups": meta.num_row_groups,
        "column_layout_id": layout_id(columns),
        "columns": columns,
    }


def audit_csv_file(path: Path, source: str) -> dict:
    with path.open("r", encoding="utf-8", newline="") as handle:
        reader = csv.reader(handle)
        header = next(reader)
        rows = sum(1 for _ in reader)
    columns = "; ".join(f"{name}:csv" for name in header)
    return {
        "source": source,
        "folder_layout": "(none)",
        "partition": "",
        "file_name": path.name,
        "bytes": path.stat().st_size,
        "rows": rows,
        "row_groups": "",
        "column_layout_id": layout_id(columns),
        "columns": columns,
    }


def collect(data_dir: Path) -> list[dict]:
    records = []
    for source in PARTITIONED_SOURCES:
        root = data_dir / source
        if not root.is_dir():
            raise FileNotFoundError(f"missing source folder: {root}")
        for path in sorted(root.rglob("*.parquet")):
            partition = path.parent.relative_to(root).as_posix()
            records.append(audit_parquet_file(path, source, partition))
    for source, relative in SINGLE_PARQUET_SOURCES.items():
        records.append(audit_parquet_file(data_dir / relative, source, ""))
    for source, relative in CSV_SOURCES.items():
        records.append(audit_csv_file(data_dir / relative, source))
    return records


def write_csv(path: Path, fieldnames: list[str], rows: list[dict]) -> None:
    # lineterminator="\n": LF endings, matching the repository's .gitattributes.
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fieldnames, lineterminator="\n",
                                extrasaction="ignore")
        writer.writeheader()
        writer.writerows(rows)


def summarise(records: list[dict]) -> tuple[list[dict], list[dict]]:
    layouts: dict[tuple, dict] = {}
    totals: dict[tuple, dict] = defaultdict(lambda: {
        "files": 0, "bytes": 0, "rows": 0, "partitions": set(), "layout_ids": set()})
    for rec in records:
        key = (rec["source"], rec["column_layout_id"])
        entry = layouts.setdefault(key, {
            "source": rec["source"], "column_layout_id": rec["column_layout_id"],
            "files": 0, "rows": 0, "first_partition": rec["partition"],
            "last_partition": rec["partition"], "columns": rec["columns"]})
        entry["files"] += 1
        entry["rows"] += rec["rows"]
        entry["first_partition"] = min(entry["first_partition"], rec["partition"])
        entry["last_partition"] = max(entry["last_partition"], rec["partition"])

        group = totals[(rec["source"], rec["folder_layout"])]
        group["files"] += 1
        group["bytes"] += rec["bytes"]
        group["rows"] += rec["rows"]
        group["partitions"].add(rec["partition"])
        group["layout_ids"].add(rec["column_layout_id"])

    totals_rows = []
    for (source, layout), group in sorted(totals.items()):
        parts = sorted(group["partitions"])
        totals_rows.append({
            "source": source, "folder_layout": layout, "partitions": len(parts),
            "first_partition": parts[0], "last_partition": parts[-1],
            "files": group["files"], "bytes": group["bytes"], "rows": group["rows"],
            "avg_file_kb": round(group["bytes"] / group["files"] / 1024, 1),
            "distinct_column_layouts": len(group["layout_ids"]),
        })
    layout_rows = sorted(layouts.values(),
                         key=lambda item: (item["source"], item["first_partition"]))
    return layout_rows, totals_rows


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--data", type=Path, required=True, help="generated export folder")
    parser.add_argument("--name", required=True, help="label for the outputs, e.g. dev or history")
    parser.add_argument("--out", type=Path, required=True, help="folder for the audit CSVs")
    args = parser.parse_args()

    if not args.data.is_dir():
        print(f"ERROR: data folder not found: {args.data}", file=sys.stderr)
        return 2
    started = time.time()
    records = collect(args.data)
    layouts, totals = summarise(records)

    args.out.mkdir(parents=True, exist_ok=True)
    write_csv(args.out / f"{args.name}_rows_per_file.csv",
              ["source", "folder_layout", "partition", "file_name", "bytes", "rows",
               "row_groups", "column_layout_id"], records)
    write_csv(args.out / f"{args.name}_column_layouts.csv",
              ["source", "column_layout_id", "files", "rows", "first_partition",
               "last_partition", "columns"], layouts)
    write_csv(args.out / f"{args.name}_totals_by_source.csv", list(totals[0].keys()), totals)

    print(f"{'source':<20}{'folder layout':<15}{'parts':>6}{'files':>8}{'rows':>14}"
          f"{'avg KB':>9}{'layouts':>9}")
    for row in totals:
        print(f"{row['source']:<20}{row['folder_layout']:<15}{row['partitions']:>6}"
              f"{row['files']:>8,}{row['rows']:>14,}{row['avg_file_kb']:>9}"
              f"{row['distinct_column_layouts']:>9}")
    print("\ncolumn layouts:")
    for item in layouts:
        print(f"  {item['source']:<20}{item['column_layout_id']}  files={item['files']:,}  "
              f"rows={item['rows']:,}  {item['first_partition']} .. {item['last_partition']}")
        print(f"      {item['columns']}")
    print(f"\n{len(records):,} files audited in {time.time() - started:.1f}s -> {args.out}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
