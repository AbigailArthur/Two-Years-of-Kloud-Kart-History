"""Rehearse the changed-export drill: drop a new order export with one column changed.

Writes only into a COPY of a dataset (never under /home/jovyan/data, where the
generator's exports are evidence). The new export re-exports the latest real
export's order lines one day later, with one change:

    rename   discount_ghs is renamed discount_amount_ghs
    retype   unit_price_ghs becomes a float instead of a decimal
    units    unit_price_ghs and discount_ghs are in pesewas (x100), same names and types

    python changed_export.py <dataset copy> units      # add the export
    python changed_export.py <dataset copy> remove     # take it away again
"""

from __future__ import annotations

import shutil
import sys
from datetime import date, timedelta
from decimal import Decimal
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

RAW_EXPORTS = Path("/home/jovyan/data").resolve()
MARK = "drill_"


def drill_folders(orders: Path) -> list[Path]:
    return [d for d in orders.iterdir() if any(d.glob(MARK + "*.parquet"))]


def main(dataset: Path, change: str) -> None:
    dataset = dataset.resolve()
    if dataset == RAW_EXPORTS or RAW_EXPORTS in dataset.parents:
        sys.exit(f"refused: {dataset} holds the generator's exports; use a copy")
    orders = dataset / "orders"
    for folder in drill_folders(orders):
        shutil.rmtree(folder)
        print(f"removed {folder}")
    if change == "remove":
        return
    latest = max(d for d in orders.iterdir() if d.name.startswith("export_date="))
    # File by file: reading the folder would add its name as an export_date column.
    table = pa.concat_tables(pq.ParquetFile(f).read() for f in sorted(latest.glob("*.parquet")))
    if change == "rename":
        table = table.rename_columns(["discount_amount_ghs" if n == "discount_ghs" else n
                                      for n in table.column_names])
    elif change == "retype":
        i = table.column_names.index("unit_price_ghs")
        table = table.set_column(i, "unit_price_ghs", pc.cast(table["unit_price_ghs"], pa.float64()))
    elif change == "units":
        hundred = pa.scalar(Decimal(100), pa.decimal128(5, 0))
        for name in ("unit_price_ghs", "discount_ghs"):
            i = table.column_names.index(name)
            column = table[name]
            table = table.set_column(i, name, pc.cast(pc.multiply(column, hundred), column.type))
    else:
        sys.exit(f"unknown change {change!r}: rename, retype, units or remove")
    i = table.column_names.index("exported_at")
    table = table.set_column(i, "exported_at", pc.add(table["exported_at"], pa.scalar(timedelta(days=1))))
    day = date.fromisoformat(latest.name.split("=")[1]) + timedelta(days=1)
    target = orders / f"export_date={day}"
    target.mkdir()
    pq.write_table(table, target / f"{MARK}{change}.parquet")
    print(f"wrote {table.num_rows} order lines ({change}) to {target}, re-exporting {latest.name}")


if __name__ == "__main__":
    if len(sys.argv) != 3:
        sys.exit(__doc__)
    main(Path(sys.argv[1]), sys.argv[2])
