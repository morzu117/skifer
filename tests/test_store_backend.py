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
    class_node = next(
        (
            node
            for node in tree.body
            if isinstance(node, ast.ClassDef) and node.name == class_name
        ),
        None,
    )
    assert class_node is not None, f"{class_name} not found in {path}"
    return class_node


def _parameter_contract(method: object) -> tuple[tuple[str, inspect._ParameterKind, object], ...]:
    return tuple(
        (parameter.name, parameter.kind, parameter.default)
        for parameter in inspect.signature(method).parameters.values()
    )


def _is_self_backend(node: ast.AST) -> bool:
    return (
        isinstance(node, ast.Attribute)
        and isinstance(node.value, ast.Name)
        and node.value.id == "self"
        and node.attr in {"backend", "_backend"}
    )


def _backend_member_accesses(class_node: ast.ClassDef) -> set[str]:
    accesses = {
        node.attr
        for node in ast.walk(class_node)
        if isinstance(node, ast.Attribute) and _is_self_backend(node.value)
    }
    accesses.update(
        node.args[1].value
        for node in ast.walk(class_node)
        if isinstance(node, ast.Call)
        and isinstance(node.func, ast.Name)
        and node.func.id == "getattr"
        and len(node.args) >= 2
        and _is_self_backend(node.args[0])
        and isinstance(node.args[1], ast.Constant)
        and isinstance(node.args[1].value, str)
    )
    return accesses


def _backend_aliases(class_node: ast.ClassDef) -> set[str]:
    aliases = set()
    for node in ast.walk(class_node):
        if isinstance(node, (ast.Assign, ast.AnnAssign, ast.NamedExpr)) and _is_self_backend(
            node.value
        ):
            targets = node.targets if isinstance(node, ast.Assign) else [node.target]
            aliases.update(target.id for target in targets if isinstance(target, ast.Name))
    return aliases


def _accesses_backend_spark(class_node: ast.ClassDef) -> bool:
    def is_backend(node: ast.AST) -> bool:
        return _is_self_backend(node) or (
            isinstance(node, ast.Name) and node.id == "backend"
        )

    return any(
        (
            isinstance(node, ast.Attribute)
            and node.attr in {"spark", "_spark"}
            and is_backend(node.value)
        )
        or (
            isinstance(node, ast.Call)
            and isinstance(node.func, ast.Name)
            and node.func.id == "getattr"
            and len(node.args) >= 2
            and is_backend(node.args[0])
            and isinstance(node.args[1], ast.Constant)
            and node.args[1].value in {"spark", "_spark"}
        )
        for node in ast.walk(class_node)
    )


def _class_from_source(source: str, class_name: str = "Store") -> ast.ClassDef:
    class_node = next(
        (
            node
            for node in ast.parse(source).body
            if isinstance(node, ast.ClassDef) and node.name == class_name
        ),
        None,
    )
    assert class_node is not None
    return class_node


def test_spark_backend_matches_all_store_port_parameter_contracts():
    methods = _port_methods()

    assert len(methods) == 24
    for name, port_method in methods.items():
        assert hasattr(SparkBackend, name)
        assert _parameter_contract(getattr(SparkBackend, name)) == _parameter_contract(
            port_method
        )


def test_delta_stores_only_access_methods_declared_by_the_port():
    port_methods = set(_port_methods())

    for class_name, path in DELTA_STORE_FILES.items():
        class_node = _class_node(path, class_name)
        accessed = _backend_member_accesses(class_node)
        assert accessed
        assert accessed <= port_methods
        assert not _backend_aliases(class_node)


def test_backend_access_scanner_catches_reference_getattr_and_alias():
    reference = _class_from_source("class Store:\n    leaked = self.backend.spark\n")
    dynamic = _class_from_source(
        "class Store:\n    def leak(self):\n        return getattr(self._backend, 'spark')\n"
    )
    alias = _class_from_source(
        "class Store:\n    def leak(self):\n        backend_alias = self._backend\n"
    )

    assert _backend_member_accesses(reference) == {"spark"}
    assert _backend_member_accesses(dynamic) == {"spark"}
    assert _backend_aliases(alias) == {"backend_alias"}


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
            if _accesses_backend_spark(node):
                exceptions.add(node.name)

    assert exceptions == SPARK_BACKEND_EXCEPTIONS


def test_backend_spark_scanner_catches_constructor_parameter_access():
    faulty_store = _class_from_source(
        "class DeltaThirdStore:\n"
        "    def __init__(self, backend):\n"
        "        self.spark = backend.spark\n",
        "DeltaThirdStore",
    )

    assert _accesses_backend_spark(faulty_store)
