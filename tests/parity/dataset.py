"""Canonical rows and paired runtime types, shared by all three execution paths."""

import csv
from pathlib import Path
from datetime import date
from decimal import Decimal

from pyspark.sql.types import BooleanType, DateType, DecimalType, DoubleType, IntegerType, StringType


ATLAS_LAST_VALUE = Path(__file__).parents[1] / "fixtures" / "atlas" / "last_value"
with (ATLAS_LAST_VALUE / "data/demo.scores.csv").open(newline="") as stream:
    atlas_scores = [
        (r["ticker"], r["scored_at"], float(r["score"]), i)
        for i, r in enumerate(csv.DictReader(stream), start=1)
    ]


TABLES = {
    "atlas_scores": (
        (("ticker", StringType(), "VARCHAR"), ("scored_at", StringType(), "VARCHAR"),
         ("score", DoubleType(), "DOUBLE"), ("cycle_id", IntegerType(), "INTEGER")),
        atlas_scores,
    ),
    "rank_events": (
        (("ticker", StringType(), "VARCHAR"), ("tick", IntegerType(), "INTEGER"),
         ("cycle", IntegerType(), "INTEGER")),
        [("A", 3, 9), ("A", 3, 1), ("A", 2, 4), ("A ", 3, 6), ("A", 4, 99)],
    ),
    "orders": (
        (
            ("order_id", IntegerType(), "INTEGER"),
            ("customer_id", IntegerType(), "INTEGER"),
            ("country", StringType(), "VARCHAR"),
            ("status", StringType(), "VARCHAR"),
            ("amount", DecimalType(12, 2), "DECIMAL(12,2)"),
            ("unit_price", DoubleType(), "DOUBLE"),
            ("order_date", DateType(), "DATE"),
            ("order_date_text", StringType(), "VARCHAR"),
            ("order_date_fr", StringType(), "VARCHAR"),
            ("sku", StringType(), "VARCHAR"),
            ("note", StringType(), "VARCHAR"),
        ),
        [
            (
                i,
                (None, 1, 2, 3, 4, 5, 6, 7, 8, 99)[(i - 1) % 10],
                ("FR", "DE", "IT", "ES", None)[(i - 1) % 5],
                ("DONE", "PENDING", "CANCELLED")[(i - 1) % 3],
                (None, Decimal("0.00"), Decimal("-2.50"), Decimal("2.50"),
                 Decimal("10.25"), Decimal("100.00"))[(i - 1) % 6],
                (2.675, 0.5, 1.5, 2.5, -2.5, 2.7)[(i - 1) % 6],
                date(2026, 1, i) if i % 7 else None,
                f"2026-01-{i:02d}" if i % 7 else None,
                f"{i:02d}/01/2026" if i % 7 else None,
                ("AB-123-X", "CD-456-Y", "EF-789-Z")[(i - 1) % 3],
                ("  Mixed Case  ", "Zoë", None, "abc", " ABC ")[(i - 1) % 5],
            )
            for i in range(1, 31)
        ],
    ),
    "customers": (
        (
            ("customer_id", IntegerType(), "INTEGER"),
            ("name", StringType(), "VARCHAR"),
            ("cust_country", StringType(), "VARCHAR"),
            ("segment", StringType(), "VARCHAR"),
        ),
        [(i, f"Customer {i}", ("FR", "DE", "IT", "ES")[i % 4],
          ("RETAIL", "BUSINESS")[i % 2]) for i in range(1, 13)],
    ),
    "countries": (
        (
            ("country", StringType(), "VARCHAR"),
            ("country_name", StringType(), "VARCHAR"),
            ("region", StringType(), "VARCHAR"),
        ),
        [("FR", "France", "EU"), ("DE", "Germany", "EU"),
         ("IT", "Italy", "EU"), ("ES", "Spain", "EU"),
         ("GB", "United Kingdom", "EUROPE"), ("US", "United States", "AMERICA")],
    ),
    "filter_values": (
        (
            ("id", IntegerType(), "INTEGER"),
            ("text_value", StringType(), "VARCHAR"),
            ("numeric_value", IntegerType(), "INTEGER"),
            ("bool_value", BooleanType(), "BOOLEAN"),
        ),
        [
            (1, "9", -1, True),
            (2, "10", 0, False),
            (3, "-1", None, None),
            (4, "+1", 10, True),
            (5, None, 9, False),
        ],
    ),
}
