from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from skifer.core.ir import parse_to_ir
from skifer.core.pipeline import execute
from skifer.core.schema_loader import load_schema
from skifer.observability.certification import publication_definition


def parsed():
    return parse_to_ir({"tables": [{"name": "source", "depends_on": {
        "data_product": "upstream", "version": "2.9.0"
    }}], "data_product": {"id": "result", "version": "1.0.0"},
        "contract": {"output": {"a": {"logical_type": "string"}}}})


def promotion(**changes):
    values = dict(target_fqn="main.source", contract_id="upstream", contract_version="2.10.0",
                  state="PROMOTED", definition_hash="a" * 64)
    return SimpleNamespace(**(values | changes))


@pytest.mark.parametrize("event,error", [
    ("missing store", "no certification store"),
    (None, "missing promoted run"),
    (promotion(contract_id="other"), "different data_product"),
    (promotion(contract_version="3.0.0"), "different major"),
    (promotion(contract_version="2.8.99"), "lower version"),
])
def test_dependency_refuses_before_read(event, error):
    connector = Mock()
    connector.resolve_fqn.return_value = "main.source"
    store = None if event == "missing store" else Mock()
    if store:
        store.get_latest_promoted.return_value = event
    with pytest.raises(ValueError, match=error):
        execute(parsed(), connector, certification_store=store)
    connector.execute_sql_with_metadata.assert_not_called()
    connector.write_table.assert_not_called()


def test_upstream_definition_participates_only_when_present():
    import json
    from pathlib import Path
    from skifer.observability.certification import canonicalize_contract

    legacy = parse_to_ir(load_schema(Path(__file__).parent / "fixtures/atlas/bridge.yaml"))
    assert canonicalize_contract(legacy).definition_hash == "b75f623cef46b0d0fdfc753c8d720ed497fa549c0f0b8fb748987c8904efb4a3"
    assert "dependencies" not in json.loads(canonicalize_contract(legacy).canonical_json)
    connector = Mock()
    connector.resolve_fqn.return_value = "main.source"
    store = Mock()
    store.get_latest_promoted.side_effect = [promotion(), promotion(definition_hash="b" * 64)]
    before, after = [publication_definition(parsed(), connector, store=store) for _ in range(2)]
    assert before.definition_hash != after.definition_hash
    assert json.loads(before.canonical_json)["dependencies"] == [{
        "data_product": "upstream", "version": "2.10.0", "required_version": "2.9.0",
        "definition_hash": "a" * 64, "table": "main.source",
    }]


def test_promoted_prerelease_is_below_the_same_release():
    value = parsed()
    value.raw["tables"].clear()
    store = Mock()
    store.get_latest_promoted.return_value = promotion(contract_version="2.9.0-beta.1")
    connector = Mock()
    connector.resolve_fqn.return_value = "main.source"
    with pytest.raises(ValueError, match="lower version"):
        execute(value, connector, certification_store=store)
    connector.execute_sql_with_metadata.assert_not_called()


def test_spark_refusal_precedes_every_source_read_and_sandbox_clone():
    from skifer.core.context import ExecutionContext
    from skifer.core.interpreter import SchemaInterpreter

    context = ExecutionContext()
    context.schema_suffix = "_sandbox"
    backend = Mock()
    runner = SchemaInterpreter(backend, context)
    table = {"name": "gold.source", "depends_on": {"data_product": "upstream", "version": "2.9.0"}}
    registry = Mock()
    registry.get_latest_promoted.return_value = None
    runner.certification_store = registry
    with pytest.raises(ValueError, match="missing promoted run for gold_sandbox.source"):
        runner.process_schema({"tables": [{"name": "gold.unrelated"}, table]})
    registry.get_latest_promoted.assert_called_once_with("gold_sandbox.source")
    backend.read_table.assert_not_called()
    backend.clone_table.assert_not_called()


def test_publisher_requires_its_own_reader_for_dependencies():
    from skifer.observability.certified_publisher import publish_certified

    publisher = SimpleNamespace(stage=Mock())
    monitor, store = Mock(), Mock()
    with pytest.raises(ValueError, match=r"\[depends_on\] no source table resolver for source"):
        publish_certified(parsed(), target_fqn="main.result", run_id="downstream",
                          publisher=publisher, monitor=monitor, store=store)
    assert not monitor.mock_calls and not store.mock_calls
    publisher.stage.assert_not_called()


@pytest.mark.parametrize("job, expected", [
    (True, "demo.gold.source"),
    (False, "`demo`.`gold_sandbox`.`source`"),
])
def test_certificate_uses_the_read_target_without_provisioning(job, expected):
    from skifer.core.context import ExecutionContext
    from skifer.core.interpreter import SchemaInterpreter

    backend = Mock()
    runner = SchemaInterpreter(backend, ExecutionContext(schema_suffix="_sandbox", is_job_execution=job))
    name = "demo.gold.source"
    assert runner.certificate_source(name) == expected
    assert not backend.mock_calls
    assert runner.resolve_source_table(name) == expected
    if not job:
        backend.table_exists.assert_called_once_with("demo", "gold_sandbox", "source")
