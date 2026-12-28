"""Spark-free tests for the transport-neutral project service."""

from pathlib import Path

import pytest

from skifer.observability.tracing import TraceContext
from skifer.services import (
    InvalidRequest,
    ProjectService,
    RequestContext,
    SCOPE_PIPELINES_WRITE,
    SCOPE_PROJECT_READ,
    ScopeDenied,
)


VALID_PIPELINE = """\
tables:
  - name: bronze.orders
    alias: ord
select_final:
  - [amount, amount]
"""


def _context(*scopes: str) -> RequestContext:
    return RequestContext(
        subject="local-user",
        scopes=frozenset(scopes),
        consumer_class="local",
        trace_context=TraceContext(),
    )


def _project(tmp_path: Path) -> ProjectService:
    (tmp_path / "config.yaml").write_text(
        "environments:\n  DEV:\n    catalog: dev\napi_token: hidden\n",
        encoding="utf-8",
    )
    return ProjectService(str(tmp_path))


def _write_pipeline(tmp_path: Path, text: str, name: str = "f.yaml") -> str:
    path = tmp_path / "schemas" / "gold" / name
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")
    return path.relative_to(tmp_path).as_posix()


def test_open_lists_project_assets(tmp_path):
    service = _project(tmp_path)
    _write_pipeline(tmp_path, VALID_PIPELINE)
    rules = tmp_path / "rules" / "r.py"
    rules.parent.mkdir()
    rules.write_text("def r(df):\n    return df\n", encoding="utf-8")
    calendars = tmp_path / "calendars" / "fy.yaml"
    calendars.parent.mkdir()
    calendars.write_text("key: fiscal\nversion: '1'\nperiods: []\n", encoding="utf-8")
    (tmp_path / "semantic_catalog.yaml").write_text(
        "models:\n  - key: orders\n    file: orders.yaml\n", encoding="utf-8"
    )

    view = service.open(_context(SCOPE_PROJECT_READ))

    assert view.environments == ("DEV",)
    assert view.pipelines == ("schemas/gold/f.yaml",)
    assert view.rules == ("rules/r.py",)
    assert view.models == ("orders",)
    assert view.calendars == ("fiscal",)
    assert view.to_dict()["pipelines"] == ["schemas/gold/f.yaml"]
    assert "api_token" not in view.config


def test_open_requires_project_scope(tmp_path):
    service = _project(tmp_path)
    with pytest.raises(ScopeDenied):
        service.open(_context())


def test_get_pipeline_localized_filter_error(tmp_path):
    service = _project(tmp_path)
    path = _write_pipeline(
        tmp_path,
        """\
tables:
  - name: bronze.orders
    alias: ord
    filter:
      - region:equals:EMEA
      - region:eqals:EMEA
keep_all_columns: true
""",
    )

    view = service.get_pipeline(_context(SCOPE_PROJECT_READ), path)

    assert view.normalized is None
    assert any(
        error.code == "filter.unknown_operator"
        and error.path == "tables[0].filter[1]"
        for error in view.errors
    )


def test_get_pipeline_localized_join_error(tmp_path):
    service = _project(tmp_path)
    path = _write_pipeline(
        tmp_path,
        """\
tables:
  - name: bronze.orders
    alias: ord
  - name: bronze.customers
    alias: cust
join:
  - table_from: [ord, customer_id]
    table_to: [missing, id]
    type: left
keep_all_columns: true
""",
    )

    view = service.get_pipeline(_context(SCOPE_PROJECT_READ), path)

    assert view.normalized is None
    assert any(
        error.code == "join.unknown_alias"
        and error.path == "join[0].table_to"
        for error in view.errors
    )


def test_get_pipeline_localized_contract_error(tmp_path):
    service = _project(tmp_path)
    path = _write_pipeline(
        tmp_path,
        """\
tables:
  - name: bronze.orders
    alias: ord
select_final:
  - [amount, amount]
contract:
  output:
    missing: {}
""",
    )

    view = service.get_pipeline(_context(SCOPE_PROJECT_READ), path)

    assert view.normalized is None
    assert any(
        error.code == "contract.output.unknown_column"
        and error.path == "contract.output.missing"
        for error in view.errors
    )


def test_get_pipeline_valid_returns_normalized(tmp_path):
    service = _project(tmp_path)
    path = _write_pipeline(tmp_path, VALID_PIPELINE)

    view = service.get_pipeline(_context(SCOPE_PROJECT_READ), path)

    assert view.errors == ()
    assert view.normalized is not None
    assert view.raw_yaml == VALID_PIPELINE


def test_path_outside_project_refused(tmp_path):
    service = _project(tmp_path)
    with pytest.raises(InvalidRequest, match="path escapes the project root"):
        service.get_pipeline(_context(SCOPE_PROJECT_READ), "../../etc/passwd")


def test_write_pipeline_atomic(tmp_path):
    service = _project(tmp_path)
    context = _context(SCOPE_PIPELINES_WRITE)
    path = "schemas/gold/f.yaml"

    written = service.write_pipeline(context, path, VALID_PIPELINE)
    assert Path(written).read_text(encoding="utf-8") == VALID_PIPELINE

    with pytest.raises(InvalidRequest):
        service.write_pipeline(
            context,
            path,
            """\
tables:
  - name: bronze.orders
    alias: ord
    filter:
      - region:eqals:EMEA
keep_all_columns: true
""",
        )
    assert Path(written).read_text(encoding="utf-8") == VALID_PIPELINE


def test_write_pipeline_strict_policy_refuses_before_write(tmp_path):
    (tmp_path / "config.yaml").write_text(
        "default_env: dev\nenvironments:\n  DEV:\n    allow_raw_sql: false\n",
        encoding="utf-8",
    )
    service = ProjectService(str(tmp_path))
    context = _context(SCOPE_PIPELINES_WRITE)
    target = tmp_path / "schemas" / "gold" / "strict.yaml"
    target.parent.mkdir(parents=True)
    target.write_text(VALID_PIPELINE, encoding="utf-8")
    original_mtime = target.stat().st_mtime_ns
    raw_pipeline = VALID_PIPELINE.replace(
        "  - [amount, amount]", '  - [amount, doubled, ["expr:amount * 2"]]'
    )

    with pytest.raises(
        InvalidRequest,
        match=r"Pipeline 'schemas/gold/strict.yaml'.*select_final\[0\]\.ops\[0\]",
    ):
        service.write_pipeline(context, "schemas/gold/strict.yaml", raw_pipeline)

    assert target.read_text(encoding="utf-8") == VALID_PIPELINE
    assert target.stat().st_mtime_ns == original_mtime
    assert list(target.parent.glob(".strict.*.tmp")) == []


def test_write_pipeline_with_legacy_policy_preserves_historical_write(tmp_path):
    (tmp_path / "config.yaml").write_text(
        "default_env: DEV\nenvironments:\n  DEV:\n    allow_raw_sql: true\n",
        encoding="utf-8",
    )
    service = ProjectService(str(tmp_path))
    raw_pipeline = VALID_PIPELINE.replace(
        "  - [amount, amount]", '  - [amount, doubled, ["expr:amount * 2"]]'
    )

    written = service.write_pipeline(
        _context(SCOPE_PIPELINES_WRITE), "schemas/gold/legacy.yaml", raw_pipeline
    )

    assert Path(written).read_text(encoding="utf-8") == raw_pipeline


def test_write_pipeline_requires_scope(tmp_path):
    service = _project(tmp_path)
    with pytest.raises(ScopeDenied):
        service.write_pipeline(_context(), "schemas/f.yaml", VALID_PIPELINE)


def test_explain_rules_returns_structure_without_stdout(tmp_path, capsys):
    service = _project(tmp_path)
    path = _write_pipeline(
        tmp_path,
        VALID_PIPELINE + "business_rules:\n  - unknown_rule\n",
    )

    report = service.explain_rules(_context(SCOPE_PROJECT_READ), path)

    assert set(report) == {"profiles", "warnings"}
    assert report["profiles"][0]["name"] == "unknown_rule"
    assert capsys.readouterr().out == ""


def test_project_service_audit_requires_scope(tmp_path):
    service = _project(tmp_path)

    with pytest.raises(ScopeDenied):
        service.audit(_context())


def test_project_service_audit_lists_pipelines(tmp_path):
    service = _project(tmp_path)
    _write_pipeline(tmp_path, VALID_PIPELINE)

    report = service.audit(_context(SCOPE_PROJECT_READ), min_coverage=100.0)

    assert report.total == 1
    assert report.parsed == 1
    assert report.errored == 0


def test_op_catalog_lists_operators(tmp_path):
    service = _project(tmp_path)
    catalog = service.op_catalog(_context(SCOPE_PROJECT_READ))
    assert catalog["filters"]
    assert catalog["column_ops"]
    assert catalog["aggregate_functions"]


def test_static_inspection_methods_are_json_native(tmp_path):
    service = _project(tmp_path)
    path = _write_pipeline(tmp_path, VALID_PIPELINE)
    context = _context(SCOPE_PROJECT_READ)

    assert service.json_schema(context)["type"] == "object"
    assert service.describe(context, path)["tables"][0]["alias"] == "ord"
    assert service.project_output(context, path)["fields"][0]["name"] == "amount"
    assert isinstance(service.lineage(context, path)["edges"], list)


@pytest.mark.parametrize(("path", "protected"), [
    ("CONFIG.YAML", "config.yaml"), ("Config.Yaml", "config.yaml"),
    (".ENV", ".env"), (".env.local", ".env.local"),
    ("sub/../config.yaml", "config.yaml"), ("link.yaml", "config.yaml"),
    ("hard.yaml", ".env.local"),
])
def test_startup_file_refusal_has_no_effect(tmp_path, path, protected):
    import os

    service = _project(tmp_path)
    startup = tmp_path / protected
    if protected != "config.yaml":
        startup.write_text("provider=local\n")
    (tmp_path / "sub").mkdir()
    target = tmp_path / path
    if path == "link.yaml":
        target.symlink_to(startup)
    if path == "hard.yaml":
        os.link(startup, target)
    before = startup.read_bytes(), startup.stat().st_mtime_ns
    existed = target.exists()
    with pytest.raises(InvalidRequest, match="startup configuration"):
        service.write_pipeline(_context(SCOPE_PIPELINES_WRITE), path, VALID_PIPELINE)
    assert (startup.read_bytes(), startup.stat().st_mtime_ns) == before
    assert target.exists() == existed
    if existed:
        assert target.samefile(startup)


def test_missing_dotenv_variant_cannot_be_created(tmp_path):
    service = _project(tmp_path)
    target = tmp_path / ".ENV.Local"
    with pytest.raises(InvalidRequest, match="startup configuration"):
        service.write_pipeline(_context(SCOPE_PIPELINES_WRITE), target.name, VALID_PIPELINE)
    assert not target.exists()


@pytest.fixture
def marker_pipeline(tmp_path):
    from skifer.core.schema_loader import parse_schema_localized

    marker = tmp_path / "imported"
    text = (
        'tables: [{"name": "bronze.orders", "alias": "ord"}]\n'
        'select_final: [["amount", "amount"]]\n'
        f"description: __import__('pathlib').Path({str(marker)!r}).touch()\n"
    )
    normalized, issues = parse_schema_localized(text, base_dir=str(tmp_path))
    assert normalized is not None and not issues
    compile(text, "myrules.py", "exec")
    return text


@pytest.mark.parametrize("path", [
    "myrules.py", "rules/x.py", "pkg/__init__.py", "MYRULES.PY", "x.pyi", "x.so", "x",
    "pipeline.yaml",
])
def test_pipeline_refuses_module_target(tmp_path, marker_pipeline, path):
    service = _project(tmp_path)
    module = tmp_path / ("myrules.py" if path == "pipeline.yaml" else path)
    module.parent.mkdir(exist_ok=True)
    module.write_text("# original\n")
    if path == "pipeline.yaml":
        (tmp_path / path).symlink_to(module)
    before = set(tmp_path.rglob("*"))
    with pytest.raises(InvalidRequest, match="Python modules"):
        service.write_pipeline(_context(SCOPE_PIPELINES_WRITE), path, marker_pipeline)
    assert module.read_text() == "# original\n"
    assert set(tmp_path.rglob("*")) == before


@pytest.mark.parametrize("existing", [True, False])
def test_pipeline_refuses_module_symlink(tmp_path, marker_pipeline, existing):
    service = _project(tmp_path)
    target = tmp_path / "notes.yaml"
    if existing:
        target.write_text("# original\n")
    module = tmp_path / "rules" / "x.py"
    module.parent.mkdir()
    module.symlink_to("../notes.yaml")
    before = set(tmp_path.rglob("*"))
    with pytest.raises(InvalidRequest, match="Python modules"):
        service.write_pipeline(_context(SCOPE_PIPELINES_WRITE), target.name, marker_pipeline)
    assert set(tmp_path.rglob("*")) == before
    if existing:
        assert target.read_text() == "# original\n"


def test_pipeline_refuses_dangling_module_symlink_in_another_case(tmp_path, marker_pipeline):
    service = _project(tmp_path)
    (tmp_path / "x.py").symlink_to("Notes.yaml")
    with pytest.raises(InvalidRequest, match="Python modules"):
        service.write_pipeline(_context(SCOPE_PIPELINES_WRITE), "notes.yaml", marker_pipeline)
    assert not (tmp_path / "notes.yaml").exists()


def test_pipeline_write_ignores_module_link_loop(tmp_path):
    service = _project(tmp_path)
    (tmp_path / "loop.py").symlink_to("loop.py")
    service.write_pipeline(_context(SCOPE_PIPELINES_WRITE), "orders.yaml", VALID_PIPELINE)
    assert (tmp_path / "orders.yaml").read_text() == VALID_PIPELINE


def test_pipeline_module_hard_link_preserves_module(tmp_path, marker_pipeline):
    service = _project(tmp_path)
    module = tmp_path / "myrules.py"
    module.write_text("# original\n")
    target = tmp_path / "notes.yaml"
    target.hardlink_to(module)
    service.write_pipeline(_context(SCOPE_PIPELINES_WRITE), target.name, marker_pipeline)
    assert module.read_text() == "# original\n"
    assert target.read_text() == marker_pipeline


@pytest.mark.parametrize("path", ["orders.yaml", "orders.yml", "schemas/x.yaml", "schemas/x.yml"])
def test_pipeline_yaml_paths(tmp_path, path):
    service = _project(tmp_path)
    service.write_pipeline(_context(SCOPE_PIPELINES_WRITE), path, VALID_PIPELINE)
    assert (tmp_path / path).read_text() == VALID_PIPELINE


def test_pipeline_http_refuses_module(tmp_path, marker_pipeline):
    pytest.importorskip("fastapi")
    from fastapi.testclient import TestClient

    from skifer.api.app import create_app

    module = tmp_path / "myrules.py"
    module.write_text("# original\n")
    ctx = _context(SCOPE_PIPELINES_WRITE)
    with TestClient(create_app(str(tmp_path), context_provider=lambda _request: ctx)) as client:
        response = client.put("/pipelines/myrules.py", json={"text": marker_pipeline})
    assert response.status_code == 400
    assert module.read_text() == "# original\n"
