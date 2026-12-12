#!/usr/bin/env python3
"""Inventory the raw Kloud Kart exports: files, bytes, rows and schema.

Reads only Parquet footers (metadata) and CSV lines. Nothing is opened for
writing, so the raw exports stay untouched evidence. The counts written here
are the "source" side of the reconciliation: every curated or quarantined
row must trace back to a row counted here.

Outputs, in --out, all prefixed with --name:
    <name>_files.csv    one row per file
    <name>_schemas.csv  one row per distinct schema per source
    <name>_summary.csv  one row per source and folder layout

Usage, inside the spark container:
    python /home/jovyan/work/scripts/raw_inventory.py \
        --data /home/jovyan/data/dev --name dev \
        --out /home/jovyan/work/evidence/raw_inventory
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


def schema_signature(schema) -> str:
    """Column names and types in file order, e.g. 'event_id:string; ...'."""
    return "; ".join(f"{field.name}:{field.type}" for field in schema)


def short_hash(text: str) -> str:
    """Stable 8-character id for a schema signature."""
    return hashlib.sha1(text.encode("utf-8")).hexdigest()[:8]


def folder_layout(partition: str) -> str:
    """Name of the first partition key, e.g. 'ingest_date' or 'year'."""
    return partition.split("=", 1)[0] if "=" in partition else "(none)"


def inventory_parquet(path: Path, source: str, partition: str) -> dict:
    with pq.ParquetFile(path) as parquet_file:
        meta = parquet_file.metadata
        signature = schema_signature(parquet_file.schema_arrow)
    return {
        "source": source,
        "layout": folder_layout(partition),
        "partition": partition,
        "file_name": path.name,
        "bytes": path.stat().st_size,
        "rows": meta.num_rows,
        "row_groups": meta.num_row_groups,
        "schema_id": short_hash(signature),
        "signature": signature,
    }


def inventory_csv(path: Path, source: str) -> dict:
    with path.open("r", encoding="utf-8", newline="") as handle:
        reader = csv.reader(handle)
        header = next(reader)
        rows = sum(1 for _ in reader)
    signature = "; ".join(f"{name}:csv" for name in header)
    return {
        "source": source,
        "layout": "(none)",
        "partition": "",
        "file_name": path.name,
        "bytes": path.stat().st_size,
        "rows": rows,
        "row_groups": "",
        "schema_id": short_hash(signature),
        "signature": signature,
    }


def collect(data_dir: Path) -> list[dict]:
    records = []
    for source in PARTITIONED_SOURCES:
        root = data_dir / source
        if not root.is_dir():
            raise FileNotFoundError(f"missing source folder: {root}")
        for path in sorted(root.rglob("*.parquet")):
            partition = path.parent.relative_to(root).as_posix()
            records.append(inventory_parquet(path, source, partition))
    for source, relative in SINGLE_PARQUET_SOURCES.items():
        records.append(inventory_parquet(data_dir / relative, source, ""))
    for source, relative in CSV_SOURCES.items():
        records.append(inventory_csv(data_dir / relative, source))
    return records


def write_csv(path: Path, fieldnames: list[str], rows: list[dict]) -> None:
    # lineterminator="\n": LF endings, matching the repository's .gitattributes.
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fieldnames, lineterminator="\n",
                                extrasaction="ignore")
        writer.writeheader()
        writer.writerows(rows)


def summarise(records: list[dict]) -> tuple[list[dict], list[dict]]:
    schemas: dict[tuple, dict] = {}
    layouts: dict[tuple, dict] = defaultdict(lambda: {
        "files": 0, "bytes": 0, "rows": 0, "partitions": set(), "schema_ids": set()})
    for rec in records:
        key = (rec["source"], rec["schema_id"])
        entry = schemas.setdefault(key, {
            "source": rec["source"], "schema_id": rec["schema_id"], "files": 0,
            "rows": 0, "first_partition": rec["partition"],
            "last_partition": rec["partition"], "signature": rec["signature"]})
        entry["files"] += 1
        entry["rows"] += rec["rows"]
        entry["first_partition"] = min(entry["first_partition"], rec["partition"])
        entry["last_partition"] = max(entry["last_partition"], rec["partition"])

        group = layouts[(rec["source"], rec["layout"])]
        group["files"] += 1
        group["bytes"] += rec["bytes"]
        group["rows"] += rec["rows"]
        group["partitions"].add(rec["partition"])
        group["schema_ids"].add(rec["schema_id"])

    summary = []
    for (source, layout), group in sorted(layouts.items()):
        parts = sorted(group["partitions"])
        summary.append({
            "source": source, "layout": layout, "partitions": len(parts),
            "first_partition": parts[0], "last_partition": parts[-1],
            "files": group["files"], "bytes": group["bytes"], "rows": group["rows"],
            "avg_file_kb": round(group["bytes"] / group["files"] / 1024, 1),
            "distinct_schemas": len(group["schema_ids"]),
        })
    return sorted(schemas.values(), key=lambda s: (s["source"], s["first_partition"])), summary


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--data", type=Path, required=True, help="generated export folder")
    parser.add_argument("--name", required=True, help="label for the outputs, e.g. dev or history")
    parser.add_argument("--out", type=Path, required=True, help="folder for the inventory CSVs")
    args = parser.parse_args()

    if not args.data.is_dir():
        print(f"ERROR: data folder not found: {args.data}", file=sys.stderr)
        return 2
    started = time.time()
    records = collect(args.data)
    schemas, summary = summarise(records)

    args.out.mkdir(parents=True, exist_ok=True)
    write_csv(args.out / f"{args.name}_files.csv",
              ["source", "layout", "partition", "file_name", "bytes", "rows",
               "row_groups", "schema_id"], records)
    write_csv(args.out / f"{args.name}_schemas.csv",
              ["source", "schema_id", "files", "rows", "first_partition",
               "last_partition", "signature"], schemas)
    write_csv(args.out / f"{args.name}_summary.csv", list(summary[0].keys()), summary)

    print(f"{'source':<20}{'layout':<13}{'parts':>6}{'files':>8}{'rows':>14}"
          f"{'avg KB':>9}{'schemas':>9}")
    for row in summary:
        print(f"{row['source']:<20}{row['layout']:<13}{row['partitions']:>6}"
              f"{row['files']:>8,}{row['rows']:>14,}{row['avg_file_kb']:>9}"
              f"{row['distinct_schemas']:>9}")
    print("\nschemas:")
    for s in schemas:
        print(f"  {s['source']:<20}{s['schema_id']}  files={s['files']:,}  "
              f"rows={s['rows']:,}  {s['first_partition']} .. {s['last_partition']}")
        print(f"      {s['signature']}")
    print(f"\n{len(records):,} files inventoried in {time.time() - started:.1f}s "
          f"-> {args.out}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
