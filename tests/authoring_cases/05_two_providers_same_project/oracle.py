"""Pure provider-independent value oracle for case 05."""

import csv
from pathlib import Path


COLUMNS = ["order_id", "provider_code", "net_amount"]


def expected(data_dir: Path) -> dict:
    rows = []
    with (data_dir / "orders.csv").open(newline="", encoding="utf-8") as handle:
        for row in csv.DictReader(handle):
            amount = None if row["net_amount"] == "" else float(row["net_amount"])
            if amount is not None and amount >= 0:
                rows.append(
                    {
                        "order_id": int(row["order_id"]),
                        "provider_code": "${SKIFER_PROVIDER}",
                        "net_amount": amount,
                    }
                )
    return {"columns": COLUMNS, "rows": rows, "observables": []}
