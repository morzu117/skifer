"""Compile guarded Fabric T-SQL and show two named offline refusals.

    python examples/27_fabric_tsql/run.py
"""

from collections import Counter
from pathlib import Path

from skifer.core.ir import parse_to_ir
from skifer.core.schema_loader import load_schema
from skifer.core.sql_compiler import (
    SqlCompilationError,
    capability_report,
    compile_select,
)


EXAMPLE_DIR = Path(__file__).resolve().parent


def load(name: str):
    return parse_to_ir(load_schema(str(EXAMPLE_DIR / name)))


pipeline = load("pipeline.yaml")
sql = compile_select(pipeline, dialect="fabric")
assert "[Sales].[Orders]" in sql, sql
assert "COUNT_BIG([order_id])" in sql, sql
assert "ROUND([amount], 2)" in sql, sql
print("Fabric T-SQL (compiled offline, not executed):")
print(sql)

print("\nFabric capabilities:")
report = capability_report(pipeline, "fabric")
assert report, report
assert all(status.kind == "conditional" for status in report.values()), report
assert report["agg:sum"].reason == (
    "T-SQL SUM over an INT expression returns INT and raises on overflow; "
    "Spark returns BIGINT"
)
assert report["op:round"].reason == (
    "Spark rounds a DOUBLE half-up on its decimal representation; T-SQL ROUND "
    "over FLOAT operates on the binary floating-point value"
)
for key, status in report.items():
    print(f"  {key}: {status.kind} — {status.reason}")
counts = Counter(status.kind for status in report.values())
print("  Totals: " + ", ".join(
    f"{kind}={counts[kind]}" for kind in ("supported", "conditional", "refused")
))

split = load("refused_split.yaml")
try:
    compile_select(split, dialect="fabric")
except SqlCompilationError as exc:
    message = str(exc)
    assert "op:split" in message, message
    assert "T-SQL has no indexable SPLIT scalar function" in message, message
    print(f"\nMatrix refusal (op:split): {exc}")
else:
    raise SystemExit("fabric should have refused op:split")

like = load("refused_like.yaml")
try:
    compile_select(like, dialect="fabric")
except SqlCompilationError as exc:
    message = str(exc)
    assert "Construction 'LIKE pattern'" in message, message
    print(f"\nRender-guard refusal (contains:[x]): {exc}")
else:
    raise SystemExit("fabric should have refused contains:[x]")

print("\nNo Fabric Warehouse connection was opened.")
