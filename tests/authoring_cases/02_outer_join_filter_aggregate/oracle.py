"""Pure full-join/post-filter oracle for case 02."""

import csv
from pathlib import Path


COLUMNS = ["segment", "total_amount", "order_count"]


def _read(path: Path) -> list[dict]:
    with path.open(newline="", encoding="utf-8") as handle:
        return list(csv.DictReader(handle))


def expected(data_dir: Path) -> dict:
    customers = {row["customer_id"]: row for row in _read(data_dir / "customers.csv")}
    orders = _read(data_dir / "orders.csv")
    joined = []
    seen_customers = set()
    for order in orders:
        customer = customers.get(order["customer_id"])
        if customer is not None:
            seen_customers.add(order["customer_id"])
        joined.append((order, customer))
    for customer_id, customer in customers.items():
        if customer_id not in seen_customers:
            joined.append((None, customer))

    groups = {}
    for order, customer in joined:
        amount = None if order is None or order["amount"] == "" else float(order["amount"])
        if amount is None or amount < 100:
            continue
        segment = None if customer is None else customer["segment"]
        aggregate = groups.setdefault(segment, {"total_amount": 0.0, "order_count": 0})
        aggregate["total_amount"] += amount
        aggregate["order_count"] += 1
    rows = [
        {"segment": segment, **aggregate}
        for segment, aggregate in sorted(groups.items(), key=lambda item: (item[0] is not None, item[0] or ""))
    ]
    return {"columns": COLUMNS, "rows": rows, "observables": []}


def expected_if_filtered_early(data_dir: Path) -> dict:
    """Diagnostic oracle proving that input pushdown changes full-join semantics."""
    customers = {row["customer_id"]: row for row in _read(data_dir / "customers.csv")}
    orders = [
        row
        for row in _read(data_dir / "orders.csv")
        if row["amount"] != "" and float(row["amount"]) >= 100
    ]
    matched = {row["customer_id"] for row in orders if row["customer_id"] in customers}
    groups = {}
    for order in orders:
        customer = customers.get(order["customer_id"])
        segment = None if customer is None else customer["segment"]
        aggregate = groups.setdefault(segment, {"total_amount": 0.0, "order_count": 0})
        aggregate["total_amount"] += float(order["amount"])
        aggregate["order_count"] += 1
    for customer_id, customer in customers.items():
        if customer_id not in matched:
            groups.setdefault(customer["segment"], {"total_amount": None, "order_count": 0})
    return {
        "columns": COLUMNS,
        "rows": [{"segment": key, **value} for key, value in groups.items()],
        "observables": [],
    }
