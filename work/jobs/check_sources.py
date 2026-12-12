#!/usr/bin/env python3
"""Check that every source export can be read correctly with its explicit schema.

1. Schema contract: every file's footer must match exactly one known layout
   allowed in its folder (kloudkart/schemas.py). Otherwise the job stops.
2. Reads every source with its explicit schema and counts the rows.
3. Compares Spark's counts with the independent source-exports audit
   (evidence/source_exports_audit/<dataset>_totals_by_source.csv).
4. Counts CSV lines that do not fit their schema.

Writes evidence/source_checks/<dataset>_source_check.csv. Exit codes:
0 passed, 1 counts differ or CSV lines are malformed, 3 schema contract failed.

    docker compose exec spark spark-submit /home/jovyan/work/jobs/check_sources.py --dataset history
"""

from __future__ import annotations

import argparse
import csv
import sys
import time
from collections import defaultdict

from pyspark.sql import functions as F

from kloudkart import schemas, settings, sources

# Source name in the audit -> how this job counts it.
AUDITED_SOURCES = ("clickstream", "orders", "products", "promotions", "finance_corrections")


def audit_totals(dataset: str) -> dict[str, int]:
    path = (settings.EVIDENCE_ROOT / "source_exports_audit"
            / f"{dataset}_totals_by_source.csv")
    if not path.is_file():
        raise FileNotFoundError(f"run audit_source_exports.py for '{dataset}' first: {path}")
    totals: dict[str, int] = defaultdict(int)
    with path.open(encoding="utf-8", newline="") as handle:
        for row in csv.DictReader(handle):
            totals[row["source"]] += int(row["rows"])
    return totals


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--dataset", default="history", help="folder under /home/jovyan/data")
    args = parser.parse_args()
    started = time.time()
    dataset_dir = settings.dataset_path(args.dataset)

    try:
        contract = sources.require_contract(dataset_dir)   # before Spark reads anything
    except sources.SchemaContractError as error:
        print(error, file=sys.stderr)
        return 3
    print(f"schema contract passed for {args.dataset}")

    spark = settings.build_session(f"check_sources_{args.dataset}")
    rows: list[dict] = []
    spark_totals: dict[str, int] = defaultdict(int)
    for layout in schemas.PARTITIONED_LAYOUTS:
        files = contract.files_by_layout.get(layout.name, [])
        count = sources.read_layout(spark, layout, files).count() if files else 0
        spark_totals[layout.source] += count
        rows.append({"check": "layout", "name": layout.name, "files": len(files),
                     "rows": count, "malformed_rows": 0})

    spark_totals["products"] = sources.read_products(spark, dataset_dir).count()
    rows.append({"check": "layout", "name": "products", "files": 1,
                 "rows": spark_totals["products"], "malformed_rows": 0})
    for name, reader in (("promotions", sources.read_promotions),
                         ("finance_corrections", sources.read_corrections)):
        frame = reader(spark, dataset_dir).cache()   # cache: Spark needs it to filter on the corrupt-record column
        total = frame.count()
        malformed = frame.filter(F.col(schemas.CORRUPT_RECORD_COLUMN).isNotNull()).count()
        spark_totals[name] = total
        rows.append({"check": "layout", "name": name, "files": 1, "rows": total,
                     "malformed_rows": malformed})

    audited = audit_totals(args.dataset)
    all_match = True
    for source in AUDITED_SOURCES:
        match = spark_totals[source] == audited[source]
        all_match &= match
        rows.append({"check": "reconcile_with_audit", "name": source, "files": "",
                     "rows": spark_totals[source], "malformed_rows": "",
                     "audit_rows": audited[source], "match": match})
    malformed_total = sum(r["malformed_rows"] for r in rows if r["check"] == "layout")

    out_dir = settings.EVIDENCE_ROOT / "source_checks"
    out_dir.mkdir(parents=True, exist_ok=True)
    out_path = out_dir / f"{args.dataset}_source_check.csv"
    with out_path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, lineterminator="\n", fieldnames=[
            "check", "name", "files", "rows", "malformed_rows", "audit_rows", "match"])
        writer.writeheader()
        writer.writerows(rows)

    print(f"\n{'check':<22}{'name':<22}{'files':>7}{'rows':>14}{'malformed':>11}{'audit':>14}  match")
    for r in rows:
        files = f"{r['files']:,}" if r["files"] != "" else ""
        audit = f"{r['audit_rows']:,}" if "audit_rows" in r else ""
        malformed = r["malformed_rows"] if r["malformed_rows"] != "" else ""
        print(f"{r['check']:<22}{r['name']:<22}{files:>7}{r['rows']:>14,}{malformed:>11}"
              f"{audit:>14}  {r.get('match', '')}")
    print(f"\nwrote {out_path} in {time.time() - started:.1f}s")
    spark.stop()

    if not all_match or malformed_total:
        print("FAILED: Spark counts differ from the audit or CSV lines are malformed", file=sys.stderr)
        return 1
    print("PASSED: every source read with its explicit schema; counts match the audit")
    return 0


if __name__ == "__main__":
    sys.exit(main())
