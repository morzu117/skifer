"""Pure oracle for output-level negative amount marking."""

import csv
from pathlib import Path


COLUMNS = ["order_id", "customer_id", "amount", "is_negative"]


def expected(data_dir: Path) -> dict:
    rows = []
    negative_count = 0
    with (data_dir / "orders.csv").open(newline="", encoding="utf-8") as handle:
        for row in csv.DictReader(handle):
            amount = None if row["amount"] == "" else float(row["amount"])
            is_negative = amount is not None and amount < 0
            negative_count += int(is_negative)
            rows.append(
                {
                    "order_id": int(row["order_id"]),
                    "customer_id": row["customer_id"],
                    "amount": amount,
                    "is_negative": is_negative,
                }
            )
    return {
        "columns": COLUMNS,
        "rows": rows,
        "observables": [f"negative_amounts={negative_count}"],
    }
