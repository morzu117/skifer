"""Pure previous-row oracle for case 04."""

import csv
from pathlib import Path


COLUMNS = ["order_id", "customer_id", "order_date", "amount", "previous_amount"]


def expected(data_dir: Path) -> dict:
    by_customer = {}
    with (data_dir / "orders.csv").open(newline="", encoding="utf-8") as handle:
        for row in csv.DictReader(handle):
            by_customer.setdefault(row["customer_id"], []).append(row)
    output = []
    for customer_id in sorted(by_customer):
        previous = None
        for row in sorted(by_customer[customer_id], key=lambda item: item["order_date"]):
            amount = None if row["amount"] == "" else float(row["amount"])
            output.append(
                {
                    "order_id": int(row["order_id"]),
                    "customer_id": customer_id,
                    "order_date": row["order_date"],
                    "amount": amount,
                    "previous_amount": previous,
                }
            )
            previous = amount
    return {"columns": COLUMNS, "rows": output, "observables": []}
