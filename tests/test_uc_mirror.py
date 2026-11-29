"""Unity Catalog certification mirror tests."""
import subprocess
import sys

import pytest

from skifer.observability.certification_store import Certification
from skifer.observability.uc_mirror import mirror_certification


def _certification() -> Certification:
    return Certification(
        dataset="sales.orders",
        consumer_class="agent",
        status="CERTIFIED",
        contract_version="1.0.0",
        definition_hash="hash",
        certified_at=None,
    )


class _Backend:
    def __init__(self):
        self.sql: list[str] = []

    def execute_sql(self, sql: str) -> None:
        self.sql.append(sql)


def test_observability_import_does_not_load_uc_mirror_in_a_fresh_interpreter():
    code = (
        "import skifer.observability, sys; "
        "assert 'skifer.observability.uc_mirror' not in sys.modules; "
        "assert 'skifer.semantic.metric_views' not in sys.modules"
    )
    subprocess.run([sys.executable, "-I", "-c", code], check=True)


def test_lazy_uc_mirror_export_names_its_distribution_when_missing(monkeypatch):
    import skifer.observability as observability

    monkeypatch.delattr(observability, "UcSyncResult", raising=False)
    monkeypatch.setitem(sys.modules, "skifer.observability.uc_mirror", None)

    with pytest.raises(ModuleNotFoundError, match="`skifer-databricks` distribution") as excinfo:
        observability.UcSyncResult
    assert excinfo.value.name == "skifer.observability.uc_mirror"


def test_uc_mirror_emits_owner_and_domain_tags():
    backend = _Backend()

    result = mirror_certification(
        backend,
        "main.gold.orders",
        _certification(),
        owner="sales-data",
        domain="commerce",
    )

    assert result.status == "SYNCED"
    assert "'skifer_owner' = 'sales-data'" in backend.sql[0]
    assert "'skifer_domain' = 'commerce'" in backend.sql[0]


def test_uc_mirror_omits_domain_tag_when_absent():
    backend = _Backend()

    result = mirror_certification(
        backend,
        "main.gold.orders",
        _certification(),
        owner="sales-data",
    )

    assert result.status == "SYNCED"
    assert "'skifer_owner' = 'sales-data'" in backend.sql[0]
    assert "skifer_domain" not in backend.sql[0]
