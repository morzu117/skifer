from datetime import datetime, timezone

from skifer.lineage.tracker import LineageEdge, LineageGraph
from skifer.observability.metadata_store import DatasetRecord, SqliteMetadataStore
from skifer.services.container import build_services
from skifer.services.context import RequestContext, SCOPE_LINEAGE_READ
from skifer.observability.tracing import TraceContext


def test_build_services_does_not_scan_metadata_registry(monkeypatch, tmp_path):
    edge = LineageEdge("raw.orders", "id", "silver.orders", "id")
    graph = LineageGraph()
    graph.add_edge(edge)
    record = DatasetRecord(
        target_fqn="silver.orders",
        pipeline_path="schemas/orders.yaml",
        data_product_id="orders",
        contract_version="1.0.0",
        definition_hash="sha256:orders",
        owner=None,
        columns=(),
        indexed_at=datetime(2026, 9, 11, tzinfo=timezone.utc),
        lineage=graph.to_dict(),
    )
    scans = 0

    def counting_list_all(_self):
        nonlocal scans
        scans += 1
        return [record]

    monkeypatch.setattr(SqliteMetadataStore, "list_all", counting_list_all)

    services = build_services(str(tmp_path))

    assert scans == 0
    assert services.data_service.lineage_graph is services.governance._registry

    ctx = RequestContext(
        subject="local-user",
        scopes=frozenset({SCOPE_LINEAGE_READ}),
        consumer_class="local",
        trace_context=TraceContext(),
    )
    lineage = services.data_service.get_lineage(ctx, "silver.orders", "id")
    governance_upstream = services.governance.registry_upstream(
        ctx, "silver.orders", "id"
    )

    assert scans == 1
    assert [item.to_dict() for item in lineage.upstream] == governance_upstream


def test_invalid_provider_leaves_failed_session_without_execution(tmp_path):
    from unittest.mock import Mock, patch
    from skifer.services.identity import local_request_context

    (tmp_path / "config.yaml").write_text(
        "providers:\n  local:\n    factory: missing_provider:factory\n"
    )
    services = build_services(str(tmp_path), provider="local")
    importer = Mock(side_effect=ModuleNotFoundError)
    with patch("skifer.services.binding.import_module", importer):
        view = services.execution.connect(local_request_context())
    importer.assert_called_once_with("missing_provider")
    assert view.state == "failed"
    assert view.cause.startswith("BindingFactoryError:")
    assert services.execution.active_binding() is None
    assert services.data_service.list_models(local_request_context()).total == 0


def test_legacy_connect_uses_project_config_and_preserves_borrowed_spark(tmp_path, monkeypatch):
    from unittest.mock import Mock
    from skifer.services.identity import local_request_context

    (tmp_path / "config.yaml").write_text("environments: {}\n")
    monkeypatch.delenv("SKIFER_PROVIDER", raising=False)
    from types import SimpleNamespace
    engine = Mock(
        _spark_mode="provided", is_local=True, env="LOCAL", db=None,
        current_user="operator", schema_suffix="", context=SimpleNamespace(is_production=False),
    )
    factory = Mock(return_value=engine)
    monkeypatch.setattr("skifer.services.execution._default_engine_factory", factory)
    services = build_services(str(tmp_path))
    factory.assert_not_called()
    ctx = local_request_context()
    session = services.execution.connect(ctx)
    assert session.state == "ready"
    factory.assert_called_once_with(str(tmp_path / "config.yaml"), None)
    services.execution.close(ctx)
    engine.spark.stop.assert_not_called()
    engine.certification_store.close.assert_called_once_with()
    engine.monitor.history.close.assert_called_once_with()


def test_bound_store_materializes_lazy_rows_before_close(tmp_path, monkeypatch):
    from unittest.mock import Mock
    from skifer.services.binding import Binding
    from skifer.services.identity import local_request_context

    closed = []
    reads = []

    class Store:
        def read_quarantine(self, dataset):
            for i in range(100):
                assert not closed
                reads.append(i)
                yield {"row": i}

        def list_contract_versions(self, contract):
            assert not closed
            yield "1.0"

        def list_incidents(self, **kwargs):
            assert not closed
            yield "incident"

    connector = Mock(execute_sql_with_metadata=Mock(), fetch_rows=Mock())
    binding = Binding(connector, Store(), owned=[lambda: closed.append(True)])
    monkeypatch.setattr("skifer.services.execution.open_binding", Mock(return_value=binding))
    services = build_services(str(tmp_path))
    ctx = local_request_context()
    services.execution.connect(ctx)
    quarantine = services.governance.read_quarantine(ctx, "orders", limit=2)
    store = services.quality._incidents
    versions = store.list_contract_versions("orders")
    raw_rows = store.read_quarantine("orders", limit=1)
    incidents = store.list_incidents(limit=1)
    services.execution.close(ctx)
    assert closed == [True]
    assert tuple(versions) == ("1.0",)
    assert list(raw_rows) == [{"row": 0}]
    assert reads == [0, 1, 2, 0]
    assert quarantine.rows == ({"row": 0}, {"row": 1})
    assert quarantine.truncated
    assert tuple(incidents) == ("incident",)
