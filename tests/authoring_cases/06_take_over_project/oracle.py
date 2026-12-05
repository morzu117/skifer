"""Pure oracle for the inherited project."""

import csv
from pathlib import Path


COLUMNS = ["order_id", "amount", "total_with_tax", "priority_band"]


def expected(data_dir: Path) -> dict:
    rows = []
    with (data_dir / "orders.csv").open(newline="", encoding="utf-8") as handle:
        for row in csv.DictReader(handle):
            amount = None if row["amount"] == "" else float(row["amount"])
            rows.append(
                {
                    "order_id": int(row["order_id"]),
                    "amount": amount,
                    "total_with_tax": None if amount is None else amount * 1.2,
                    "priority_band": "priority" if amount is not None and amount >= 500 else "standard",
                }
            )
    return {"columns": COLUMNS, "rows": rows, "observables": []}
