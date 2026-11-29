from __future__ import annotations

import ast
import inspect
from pathlib import Path

from skifer.core.spark_backend import SparkBackend
from skifer.observability.store_backend import (
    CandidateStoreBackend,
    CertificationStoreBackend,
    IncidentStoreBackend,
    KnowledgeStoreBackend,
    UsageEventStoreBackend,
)


ROOT = Path(__file__).parents[1]
PORTS = (
    CertificationStoreBackend,
    IncidentStoreBackend,
    UsageEventStoreBackend,
    CandidateStoreBackend,
    KnowledgeStoreBackend,
)
DELTA_STORE_FILES = {
    "DeltaCertificationStore": ROOT / "src/skifer/observability/certification_store.py",
    "DeltaCandidateStore": ROOT / "src/skifer/candidates/store.py",
    "DeltaKnowledgeStore": ROOT / "src/skifer/knowledge/store.py",
    "DeltaUsageEventStore": ROOT / "src/skifer/adaptive/store.py",
}
SPARK_BACKEND_EXCEPTIONS = {"DeltaMetadataStore", "DeltaHistoryStore"}


def _port_methods() -> dict[str, object]:
    return {
        name: value
        for port in PORTS
        for name, value in port.__dict__.items()
        if not name.startswith("_") and inspect.isfunction(value)
    }


def _class_node(path: Path, class_name: str) -> ast.ClassDef:
    tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    return next(
        node
        for node in tree.body
        if isinstance(node, ast.ClassDef) and node.name == class_name
    )


def test_spark_backend_matches_all_store_port_parameter_names():
    methods = _port_methods()

    assert len(methods) == 24
    for name, port_method in methods.items():
        assert hasattr(SparkBackend, name)
        assert tuple(inspect.signature(getattr(SparkBackend, name)).parameters) == tuple(
            inspect.signature(port_method).parameters
        )


def test_delta_stores_only_call_methods_declared_by_the_port():
    port_methods = set(_port_methods())

    for class_name, path in DELTA_STORE_FILES.items():
        called = {
            node.func.attr
            for node in ast.walk(_class_node(path, class_name))
            if isinstance(node, ast.Call)
            and isinstance(node.func, ast.Attribute)
            and isinstance(node.func.value, ast.Attribute)
            and isinstance(node.func.value.value, ast.Name)
            and node.func.value.value.id == "self"
            and node.func.value.attr in {"backend", "_backend"}
        }
        assert called
        assert called <= port_methods


def test_only_named_delta_store_exceptions_access_backend_spark():
    exceptions = set()
    for path in (ROOT / "src/skifer").rglob("*.py"):
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        for node in ast.walk(tree):
            if not (
                isinstance(node, ast.ClassDef)
                and node.name.startswith("Delta")
                and node.name.endswith("Store")
            ):
                continue
            accesses_spark = any(
                (
                    isinstance(child, ast.Attribute)
                    and child.attr == "spark"
                    and isinstance(child.value, ast.Attribute)
                    and child.value.attr in {"backend", "_backend"}
                )
                or (
                    isinstance(child, ast.Call)
                    and isinstance(child.func, ast.Name)
                    and child.func.id == "getattr"
                    and len(child.args) >= 2
                    and isinstance(child.args[1], ast.Constant)
                    and child.args[1].value == "spark"
                )
                for child in ast.walk(node)
            )
            if accesses_spark:
                exceptions.add(node.name)

    assert exceptions == SPARK_BACKEND_EXCEPTIONS
