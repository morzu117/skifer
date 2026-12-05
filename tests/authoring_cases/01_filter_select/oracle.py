"""Pure oracle for case 01."""

import csv
from pathlib import Path


COLUMNS = ["order_id", "customer_id", "amount"]


def expected(data_dir: Path) -> dict:
    rows = []
    with (data_dir / "orders.csv").open(newline="", encoding="utf-8") as handle:
        for row in csv.DictReader(handle):
            amount = None if row["amount"] == "" else float(row["amount"])
            if row["status"] in {"ACTIVE", "PENDING"} and amount is not None and amount >= 100:
                rows.append(
                    {
                        "order_id": int(row["order_id"]),
                        "customer_id": row["customer_id"],
                        "amount": amount,
                    }
                )
    return {"columns": COLUMNS, "rows": rows, "observables": []}
