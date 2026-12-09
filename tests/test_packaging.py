"""Guards for the 46.7 two-wheel split (packaging/skifer-core + packaging/skifer).

The skifer-core wheel must ship exactly the 14 Spark-free language-core modules named
by the import-linter "Language core stays free of ..." contract — no more, no less.
A core module added to the contract but missing from the wheel force-include (or the
reverse) would publish a broken or incomplete skifer-core, and no other test notices.
"""
from __future__ import annotations

import pathlib
import subprocess
import sys

import pytest

try:
    import tomllib
except ModuleNotFoundError:  # Python 3.10 has no tomllib
    tomllib = None

ROOT = pathlib.Path(__file__).parents[1]


def _load(rel_path: str) -> dict:
    with open(ROOT / rel_path, "rb") as handle:
        return tomllib.load(handle)


def _contract_core_modules() -> set[str]:
    """The language-core module basenames from the import-linter contract."""
    contracts = _load("pyproject.toml")["tool"]["importlinter"]["contracts"]
    core = next(
        c for c in contracts
        if c.get("source_modules")
        and all(
            m.startswith("skifer.core.") or m == "skifer.testing"
            for m in c["source_modules"]
        )
        and "pyspark" in c.get("forbidden_modules", [])
    )
    return {
        module.rsplit(".", 1)[-1]
        for module in core["source_modules"]
        if module.startswith("skifer.core.")
    }


def _wheel_core_modules() -> set[str]:
    """The skifer.core.* module basenames shipped by the skifer-core wheel."""
    force_include = _load("packaging/skifer-core/pyproject.toml")[
        "tool"]["hatch"]["build"]["targets"]["wheel"]["force-include"]
    return {
        pathlib.Path(dest).stem
        for dest in force_include.values()
        if dest.startswith("skifer/core/") and not dest.endswith("__init__.py")
    }


@pytest.mark.skipif(tomllib is None, reason="tomllib requires Python 3.11+")
def test_skifer_core_wheel_ships_exactly_the_contract_core_modules():
    contract = _contract_core_modules()
    wheel = _wheel_core_modules()
    assert len(contract) == 14
    assert "pipeline" in contract
    assert wheel == contract, (
        "skifer-core wheel diverges from the import-linter language-core contract: "
        f"only in wheel={sorted(wheel - contract)}, only in contract={sorted(contract - wheel)}"
    )


@pytest.mark.skipif(tomllib is None, reason="tomllib requires Python 3.11+")
def test_skifer_core_wheel_ships_the_testing_kit_guarded_by_the_core_contract():
    contracts = _load("pyproject.toml")["tool"]["importlinter"]["contracts"]
    language_contract = next(
        contract for contract in contracts
        if "skifer.core.pipeline" in contract.get("source_modules", [])
    )
    force_include = _force_include("packaging/skifer-core/pyproject.toml")

    assert "skifer.testing" in language_contract["source_modules"]
    assert force_include["../../src/skifer/testing"] == "skifer/testing"


def test_importing_core_engine_does_not_eagerly_load_spark_modules():
    # Loading the engine boundary itself must not eagerly load the Spark-specific
    # modules. Run in a subprocess because this process may already have imported
    # them; SkiferEngine() pulls them lazily when it is instantiated.
    code = (
        "import skifer.core.core, sys; "
        "runtime = {'skifer.core.interpreter', 'skifer.core.loaders'}; "
        "leaked = sorted(runtime & set(sys.modules)); "
        "print(leaked); "
        "sys.exit(1 if leaked else 0)"
    )
    result = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True)
    assert result.returncode == 0, (
        f"import skifer.core.core eagerly loaded runtime modules: {result.stdout.strip()}\n"
        f"{result.stderr.strip()}"
    )


def test_engine_imports_stay_behind_package_boundaries():
    forbidden_imports = (
        "from skifer.core.core import SkiferEngine",
        "import skifer.core.core",
    )
    source_root = ROOT / "src" / "skifer"
    violations = []

    for path in sorted(source_root.rglob("*.py")):
        relative = path.relative_to(source_root)
        if relative.parts[0] == "core" or relative == pathlib.Path("__init__.py"):
            continue
        source = path.read_text(encoding="utf-8")
        if any(forbidden in source for forbidden in forbidden_imports):
            violations.append(str(path.relative_to(ROOT)))

    assert not violations, (
        "SkiferEngine must be resolved through the package boundary outside skifer.core: "
        f"{violations}"
    )


RUNTIME_MODULES = {
    "skifer/spark_factory.py",
    "skifer/core/core.py",
    "skifer/core/patterns.py",
    "skifer/core/context.py",
    "skifer/core/sandbox.py",
    "skifer/core/rule_planner.py",
    "skifer/core/spark_backend.py",
    "skifer/core/spark_connector.py",
    "skifer/core/writer.py",
    "skifer/core/loaders.py",
    "skifer/core/interpreter.py",
    "skifer/core/rule_executor.py",
}


def _force_include(pyproject_rel: str) -> dict:
    wheel = _load(pyproject_rel)["tool"]["hatch"]["build"]["targets"]["wheel"]
    return wheel.get("force-include", {})


def test_skifer_engine_missing_gives_a_clear_install_hint(monkeypatch):
    # Without skifer-engine the runtime modules are absent; instantiating
    # SkiferEngine must point the user at the right distribution rather than
    # surfacing a raw ImportError. Simulate the absence by blocking the import.
    import skifer

    monkeypatch.setitem(sys.modules, "skifer.spark_factory", None)
    with pytest.raises(RuntimeError, match="skifer-engine"):
        skifer.SkiferEngine()


def test_deferred_governed_engine_import_names_missing_distribution():
    code = """
import sys

import skifer

sys.modules["skifer.core.core"] = None
from skifer.services.execution import _default_engine_factory

_default_engine_factory(None, None)
"""
    result = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True)

    assert result.returncode != 0
    assert "skifer-engine" in result.stderr


@pytest.mark.skipif(tomllib is None, reason="tomllib requires Python 3.11+")
def test_skifer_engine_wheel_ships_exactly_the_runtime_modules():
    dests = set(_force_include("packaging/skifer-engine/pyproject.toml").values())
    assert dests == RUNTIME_MODULES


@pytest.mark.skipif(tomllib is None, reason="tomllib requires Python 3.11+")
def test_skifer_wheel_keeps_only_the_load_time_governed_core_modules():
    dests = set(_force_include("packaging/skifer/pyproject.toml").values())
    governed_core = {
        dest for dest in dests
        if dest.startswith("skifer/core/")
    }
    assert governed_core == {
        "skifer/core/config.py",
        "skifer/core/environment.py",
        "skifer/core/catalog_inspector.py",
    }


@pytest.mark.skipif(tomllib is None, reason="tomllib requires Python 3.11+")
def test_packaging_wheels_are_disjoint():
    # No source file may be shipped by two distributions — co-installing them would
    # be a path collision, and which one wins is install-order-dependent.
    seen: dict[str, str] = {}
    duplicates = []
    for pyproject in sorted((ROOT / "packaging").glob("*/pyproject.toml")):
        name = pyproject.parent.name
        for dest in _force_include(str(pyproject.relative_to(ROOT))).values():
            if dest in seen:
                duplicates.append((dest, seen[dest], name))
            seen[dest] = name
    assert not duplicates, f"files shipped by two wheels: {duplicates}"


@pytest.mark.skipif(tomllib is None, reason="tomllib requires Python 3.11+")
def test_all_packaging_distributions_share_one_version():
    from packaging.requirements import Requirement

    # The distributions pin each other by exact version; a drifting pair would be
    # unco-installable. Keep every [project] version aligned.
    versions = {}
    for pyproject in sorted((ROOT / "packaging").glob("*/pyproject.toml")):
        project = _load(str(pyproject.relative_to(ROOT)))["project"]
        versions[project["name"]] = project["version"]
        groups = [project.get("dependencies", []), *project.get("optional-dependencies", {}).values()]
        for requirements in groups:
            for requirement in map(Requirement, requirements):
                if requirement.name.lower().startswith("skifer"):
                    assert str(requirement.specifier) == f"=={project['version']}", requirement
    assert len(set(versions.values())) == 1, versions
    shared = next(iter(versions.values()))
    # The dev root pyproject is the single source of truth release.py bumps from;
    # the four distributions must track it or a release would ship mismatched wheels.
    assert shared == _load("pyproject.toml")["project"]["version"], (
        f"packaging versions {shared} drift from root pyproject"
    )
    governed = _load("packaging/skifer/pyproject.toml")["project"]
    assert f"skifer-core=={shared}" in governed["dependencies"]
    engine = _load("packaging/skifer-engine/pyproject.toml")["project"]
    assert f"skifer=={shared}" in engine["dependencies"]
    databricks = _load("packaging/skifer-databricks/pyproject.toml")["project"]
    assert databricks["dependencies"] == [
        f"skifer-core[dialects]=={shared}", "databricks-sql-connector>=4.1.2,<5"
    ]
    assert databricks["optional-dependencies"]["services"] == [
        f"skifer=={shared}", "databricks-sdk>=0.20.0"
    ]


# ---------------------------------------------------------------------------
# Plan 47.0 — every source file ships in exactly one wheel
# ---------------------------------------------------------------------------
# The prediction lives once, in scripts/check_wheels.py, which also compares it
# to the RECORD of the wheels it really builds (that part needs the network and
# runs in the CI `wheels` job). Here only the prediction is checked: no build.

def _check_wheels_module(root: pathlib.Path = ROOT):
    import importlib.util

    spec = importlib.util.spec_from_file_location(
        "_skifer_check_wheels", root / "scripts" / "check_wheels.py"
    )
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.mark.skipif(tomllib is None, reason="tomllib requires Python 3.11+")
def test_every_source_file_ships_in_exactly_one_wheel():
    check_wheels = _check_wheels_module()
    owners, orphans = check_wheels.ownership()
    duplicates = {path: wheels for path, wheels in owners.items() if len(wheels) > 1}
    assert not orphans, (
        "src/skifer files shipped by no wheel — add a force-include line to the "
        f"packaging/<wheel>/pyproject.toml that should own them: {orphans}"
    )
    assert not duplicates, f"src/skifer files shipped by several wheels: {duplicates}"


@pytest.mark.skipif(tomllib is None, reason="tomllib requires Python 3.11+")
def test_a_source_file_without_a_force_include_line_is_reported_as_an_orphan(
    tmp_path, monkeypatch
):
    # Same manifests, same src/ tree, plus one stray module under skifer/core/ —
    # which no wheel ships, because skifer/core/ is listed file by file.
    import shutil

    shutil.copytree(ROOT / "packaging", tmp_path / "packaging")
    shutil.copytree(
        ROOT / "src" / "skifer", tmp_path / "src" / "skifer",
        ignore=shutil.ignore_patterns("__pycache__", "*.pyc"),
    )
    (tmp_path / "src" / "skifer" / "core" / "stray_module.py").write_text("X = 1\n")
    check_wheels = _check_wheels_module()
    monkeypatch.setattr(check_wheels, "ROOT", tmp_path)
    monkeypatch.setattr(check_wheels, "SRC", tmp_path / "src")

    owners, orphans = check_wheels.ownership()

    assert orphans == ["skifer/core/stray_module.py"]
    assert all(len(wheels) == 1 for path, wheels in owners.items() if path not in orphans)


@pytest.mark.skipif(tomllib is None, reason="tomllib requires Python 3.11+")
def test_exclude_globs_drop_bytecode_from_directory_force_includes():
    check_wheels = _check_wheels_module()
    patterns = ["**/__pycache__", "**/*.pyc"]
    assert check_wheels._excluded("skifer/semantic/__pycache__/x.cpython-312.pyc", patterns)
    assert check_wheels._excluded("skifer/semantic/x.pyc", patterns)
    assert not check_wheels._excluded("skifer/semantic/semantic.py", patterns)
    shipped = check_wheels.predicted_files("skifer")
    assert "skifer/semantic/semantic.py" in shipped
    assert not any("__pycache__" in path or path.endswith(".pyc") for path in shipped)


@pytest.mark.skipif(tomllib is None, reason="tomllib requires Python 3.11+")
def test_optional_import_names_cover_declared_third_party_extras_only():
    # The governed-without-engine probe tolerates a ModuleNotFoundError only for these
    # names; a sibling Skifer wheel (skifer-engine, skifer-databricks) is never one.
    names = _check_wheels_module().optional_import_names("skifer-core", "skifer")
    assert {"sqlglot", "mcp", "fastapi", "jsonschema"} <= names
    assert not {"skifer_engine", "skifer_databricks", "pyspark", "delta"} & names


# --- Plan 47.7: an honest public surface per wheel --------------------------------------

def _module_owners() -> dict[str, str]:
    """Dotted skifer module name -> the one distribution that ships it."""
    check_wheels = _check_wheels_module()
    owners, _ = check_wheels.ownership()
    return {check_wheels._module_name(path): wheels[0] for path, wheels in owners.items()}


def _carrier(package, name: str) -> str:
    import importlib.util

    target = package._EXPORTS[name]
    return importlib.util.resolve_name("." + target, package.__name__)


@pytest.mark.skipif(tomllib is None, reason="tomllib requires Python 3.11+")
def test_distribution_table_matches_the_packaging_manifests():
    import skifer

    owners = _module_owners()
    lies = {
        module: (skifer._distribution_of(module), owner)
        for module, owner in owners.items()
        if owner != "skifer-core" and skifer._distribution_of(module) != owner
    }
    assert not lies, f"module: (table says, packaging says) {lies}"
    core_keys = {key for key in skifer._DISTRIBUTIONS if owners.get(key) == "skifer-core"}
    assert not core_keys, f"skifer-core modules are never the missing ones: {core_keys}"
    assert set(skifer._INSTALL_HINTS) == set(owners.values()) - {"skifer-core"}


def _export_cases():
    import skifer
    import skifer.core

    return [
        (package, name)
        for package in (skifer, skifer.core)
        for name in package.__all__
        if name != "__version__"
    ]


@pytest.mark.skipif(tomllib is None, reason="tomllib requires Python 3.11+")
@pytest.mark.parametrize(
    ("package", "name"), _export_cases(), ids=lambda v: getattr(v, "__name__", v)
)
def test_each_export_gives_the_object_or_names_its_distribution(monkeypatch, package, name):
    import skifer

    carrier = _carrier(package, name)
    owner = _module_owners()[carrier]
    monkeypatch.delattr(package, name, raising=False)
    if owner == "skifer-core":
        assert getattr(package, name) is getattr(sys.modules[carrier], name)
        return
    monkeypatch.setitem(sys.modules, carrier, None)
    with pytest.raises(ModuleNotFoundError) as excinfo:
        getattr(package, name)
    message = str(excinfo.value)
    assert f"`{name}` ships in the `{owner}` distribution" in message
    assert skifer._INSTALL_HINTS[owner] in message
    assert excinfo.value.name == carrier


def _failing_importlib(error):
    import types

    def import_module(_name):
        raise error

    return types.SimpleNamespace(import_module=import_module)


def test_a_skifer_module_the_carrier_imports_names_its_own_distribution(monkeypatch):
    import skifer

    monkeypatch.delattr(skifer, "SkiferEngine", raising=False)
    monkeypatch.setattr(skifer, "importlib", _failing_importlib(
        ModuleNotFoundError("No module named 'skifer.core.spark_backend'",
                            name="skifer.core.spark_backend")
    ))
    with pytest.raises(ModuleNotFoundError, match="`skifer-engine` distribution") as excinfo:
        skifer.SkiferEngine
    assert "pip install 'skifer[spark]'" in str(excinfo.value)
    assert excinfo.value.name == "skifer.core.spark_backend"


@pytest.mark.parametrize("package_name", ["skifer", "skifer.core"])
def test_a_missing_third_party_dependency_propagates_unchanged(monkeypatch, package_name):
    import importlib

    package = importlib.import_module(package_name)
    error = ModuleNotFoundError("No module named 'pyspark'", name="pyspark")
    name = next(iter(package._EXPORTS))
    monkeypatch.delattr(package, name, raising=False)
    monkeypatch.setattr(package, "importlib", _failing_importlib(error))
    with pytest.raises(ModuleNotFoundError) as excinfo:
        getattr(package, name)
    assert excinfo.value is error


@pytest.mark.skipif(tomllib is None, reason="tomllib requires Python 3.11+")
def test_exports_probe_verdict_flags_a_silent_or_unnamed_export(monkeypatch):
    check_wheels = _check_wheels_module()
    probe = {
        "results": {
            "skifer.load_schema": {"carrier": "skifer.core.schema_loader", "error": None},
            "skifer.SparkBackend": {"carrier": "skifer.core.spark_backend", "error": {
                "type": "ModuleNotFoundError",
                "message": "`SparkBackend` ships in the `skifer-engine` distribution: ..."}},
            "skifer.SkiferEngine": {"carrier": "skifer.core.core", "error": {
                "type": "ModuleNotFoundError", "message": "No module named 'skifer.core.core'"}},
            "skifer.LineageGraph": {"carrier": "skifer.lineage", "error": None},
        },
        "list_loaders": "ModuleNotFoundError: No module named 'skifer.core.loaders'",
    }
    monkeypatch.setattr(check_wheels, "_run_probe", lambda python, code: probe)
    problems = check_wheels.check_exports_alone(pathlib.Path("python"))
    assert [p.split(" | ")[0] for p in problems] == [
        "skifer.LineageGraph", "skifer.SkiferEngine", "RuleRegistry.list_loaders",
    ]


# --- Plan 47.8: wheel metadata ------------------------------------------------------------

# The root pyproject is the dev manifest: platform extras install third-party runtime
# dependencies directly there, while packaging/skifer points at sibling distributions;
# `engine` exists only on the published wheel. Any other difference is drift.
EXTRAS_ALLOWED_TO_DIFFER = {"spark", "databricks", "serving", "engine"}


def _extras(rel_path: str) -> dict:
    return _load(rel_path)["project"].get("optional-dependencies", {})


@pytest.mark.skipif(tomllib is None, reason="tomllib requires Python 3.11+")
def test_root_and_skifer_wheel_extras_only_differ_where_intended():
    root, wheel = _extras("pyproject.toml"), _extras("packaging/skifer/pyproject.toml")
    assert set(root) ^ set(wheel) <= EXTRAS_ALLOWED_TO_DIFFER, sorted(set(root) ^ set(wheel))
    drift = {
        name: (root[name], wheel[name])
        for name in sorted(set(root) & set(wheel) - EXTRAS_ALLOWED_TO_DIFFER)
        if root[name] != wheel[name]
    }
    assert not drift, drift
    assert wheel["engine"] == wheel["spark"], "`engine` is an alias of `spark`"


@pytest.mark.skipif(tomllib is None, reason="tomllib requires Python 3.11+")
def test_every_sqlglot_requirement_has_the_d8_upper_bound():
    manifests = ["pyproject.toml"] + [
        str(path.relative_to(ROOT)) for path in sorted((ROOT / "packaging").glob("*/pyproject.toml"))
    ]
    found = {}
    for manifest in manifests:
        project = _load(manifest)["project"]
        requirements = list(project.get("dependencies", []))
        for extra in project.get("optional-dependencies", {}).values():
            requirements += extra
        for requirement in requirements:
            if requirement.split("[")[0].split(">")[0].split("=")[0].strip() == "sqlglot":
                found.setdefault(manifest, []).append(requirement)
    assert found, "no sqlglot requirement found"
    wrong = {m: reqs for m, reqs in found.items() if set(reqs) != {"sqlglot>=25,<31"}}
    assert not wrong, wrong


@pytest.mark.skipif(tomllib is None, reason="tomllib requires Python 3.11+")
def test_skifer_wheel_describes_the_governed_layer_not_the_spark_runtime():
    project = _load("packaging/skifer/pyproject.toml")["project"]
    assert "for Spark and Databricks" not in project["description"]
    assert not {"pyspark", "delta-lake"} & set(project["keywords"])


@pytest.mark.skipif(tomllib is None, reason="tomllib requires Python 3.11+")
def test_databricks_platform_and_engine_extras_have_connect_safe_dependencies():
    version = _load("pyproject.toml")["project"]["version"]
    governed = _load("packaging/skifer/pyproject.toml")["project"]
    engine = _load("packaging/skifer-engine/pyproject.toml")["project"]
    databricks = _load("packaging/skifer-databricks/pyproject.toml")["project"]

    assert _check_wheels_module().IMPORT_NAMES["databricks-sql-connector"] == "databricks"
    assert governed["optional-dependencies"]["spark"] == [
        f"skifer-engine[spark]=={version}"
    ]
    assert governed["optional-dependencies"]["engine"] == [
        f"skifer-engine[spark]=={version}"
    ]
    assert governed["optional-dependencies"]["databricks"] == [
        f"skifer-databricks[services]=={version}"
    ]
    assert governed["optional-dependencies"]["serving"] == [
        f"skifer-databricks[serving]=={version}"
    ]
    assert engine["dependencies"] == [f"skifer=={version}"]
    assert engine["optional-dependencies"]["spark"] == [
        "pyspark>=3.3.0", "delta-spark>=2.0.0"
    ]
    # The DB-API base excludes the governed layer, SDK, Spark, Connect and MLflow.
    assert databricks["dependencies"] == [
        f"skifer-core[dialects]=={version}", "databricks-sql-connector>=4.1.2,<5"
    ]
    assert databricks["optional-dependencies"]["services"] == [
        f"skifer=={version}", "databricks-sdk>=0.20.0"
    ]
    # Connect supplies its own PySpark. Serving must use the bare engine.
    assert databricks["optional-dependencies"]["serving"] == [
        f"skifer=={version}", "databricks-sdk>=0.20.0",
        "mlflow>=3.0,<4",
        "openai>=1.0.0",
        "databricks-connect>=16.1",
        f"skifer-engine=={version}",
    ]


@pytest.mark.skipif(tomllib is None, reason="tomllib requires Python 3.11+")
def test_databricks_serving_includes_every_services_requirement_verbatim():
    extras = _load("packaging/skifer-databricks/pyproject.toml")["project"]["optional-dependencies"]
    assert set(extras["services"]) <= set(extras["serving"])


@pytest.mark.skipif(tomllib is None, reason="tomllib requires Python 3.11+")
def test_databricks_platform_wheel_owns_the_three_platform_carriers():
    owners, _ = _check_wheels_module().ownership()
    assert owners["skifer/analyzer/history.py"] == ["skifer-databricks"]
    assert owners["skifer/observability/uc_mirror.py"] == ["skifer-databricks"]
    assert owners["skifer/semantic/metric_views.py"] == ["skifer-databricks"]


@pytest.mark.skipif(tomllib is None, reason="tomllib requires Python 3.11+")
def test_warehouse_package_belongs_to_databricks_wheel():
    owners, _ = _check_wheels_module().ownership()
    assert owners["skifer/databricks/__init__.py"] == ["skifer-databricks"]
    assert owners["skifer/databricks/warehouse.py"] == ["skifer-databricks"]


def _release_module():
    import importlib.util

    spec = importlib.util.spec_from_file_location(
        "_skifer_release", ROOT / "scripts" / "release.py"
    )
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_release_pin_rewrites_distribution_extras():
    release = _release_module()
    manifest = "\n".join([
        "skifer==4.2.0",
        "skifer-core==4.2.0",
        "skifer-engine[spark]==4.2.0",
        "skifer-databricks[serving]==4.2.0",
    ])
    assert release.SKIFER_PIN.sub(r"\g<1>4.3.0", manifest).splitlines() == [
        "skifer==4.3.0",
        "skifer-core==4.3.0",
        "skifer-engine[spark]==4.3.0",
        "skifer-databricks[serving]==4.3.0",
    ]


def test_databricks_install_hint_is_shared_by_lazy_platform_sites():
    import skifer

    assert skifer._DATABRICKS_INSTALL_HINT == "pip install 'skifer[databricks]'"
    for rel_path in (
        "src/skifer/observability/__init__.py",
        "src/skifer/observability/publication.py",
        "src/skifer/candidates/promotion.py",
    ):
        source = (ROOT / rel_path).read_text(encoding="utf-8")
        assert "_DATABRICKS_INSTALL_HINT" in source
        assert "pip install 'skifer[serving]'" not in source


@pytest.mark.parametrize(
    ("module", "expected_hint"),
    [
        ("skifer.serving.responses_agent", "pip install 'skifer[serving]'"),
        ("skifer.semantic.metric_views", "pip install 'skifer[databricks]'"),
    ],
)
def test_databricks_distribution_install_hint_matches_the_missing_module(
    module, expected_hint
):
    import skifer

    error = ModuleNotFoundError(f"No module named '{module}'", name=module)
    with pytest.raises(ModuleNotFoundError) as excinfo:
        skifer._raise_if_distribution_missing("optional feature", error)
    assert expected_hint in str(excinfo.value)


def test_metric_views_missing_module_install_hint_is_written_to_stderr(monkeypatch, capsys):
    from skifer import cli

    def missing_module(_module_name, feature):
        import skifer

        error = ModuleNotFoundError(
            "No module named 'skifer.semantic.metric_views'",
            name="skifer.semantic.metric_views",
        )
        skifer._raise_if_distribution_missing(feature, error)

    monkeypatch.setattr(cli, "_import_optional_skifer_module", missing_module)
    assert cli.run_semantic_metric_views("unused", "catalog", "schema") == 1
    captured = capsys.readouterr()
    assert captured.out == ""
    assert "pip install 'skifer[databricks]'" in captured.err


def test_databricks_boundary_probe_requires_absent_modules_and_install_messages(monkeypatch):
    check_wheels = _check_wheels_module()
    probe = {
        "present": [],
        "commands": {
            "skifer analyze history": {
                "code": 1,
                "output": "skifer-databricks: pip install 'skifer[databricks]'",
            },
            "skifer semantic metric-views": {
                "code": 1,
                "output": "skifer-databricks: pip install 'skifer[databricks]'",
            },
        },
    }
    monkeypatch.setattr(check_wheels, "_run_probe", lambda *args: probe)
    assert check_wheels.check_databricks_boundary(pathlib.Path("python")) == []


@pytest.mark.skipif(tomllib is None, reason="tomllib requires Python 3.11+")
@pytest.mark.parametrize("wheel", ["skifer-core", "skifer", "skifer-engine", "skifer-databricks"])
def test_each_wheel_readme_opens_with_its_role_and_installs_by_platform(wheel):
    import re

    readme = ROOT / "packaging" / wheel / "README.md"
    assert readme.is_file() and not readme.is_symlink(), "one README per wheel, not a link"
    lines = [line for line in readme.read_text(encoding="utf-8").splitlines() if line.strip()]
    assert lines[0] == f"# {wheel}"
    assert lines[1].startswith(f"`{wheel}` is "), "the README opens with the wheel's role"
    text = "\n".join(lines)
    assert "## Install by platform" in text
    commands = re.findall(r"`pip install '?([a-z-]+)(?:\[([a-z-]+)\])?'?`", text)
    assert ("skifer", "spark") in commands and ("skifer", "serving") in commands
    for distribution, extra in commands:
        if not extra:
            continue
        manifest = "packaging/skifer/pyproject.toml" if distribution == "skifer" else (
            f"packaging/{distribution}/pyproject.toml"
        )
        assert extra in _extras(manifest), f"{distribution}[{extra}] is not a declared extra"


@pytest.fixture
def installed_recipe(monkeypatch):
    monkeypatch.syspath_prepend(str(ROOT / "scripts"))
    import installed_duckdb

    return installed_duckdb


@pytest.mark.parametrize("refusal", [None, "skifer", "fingerprint", "RowsContract",
                                     "skifer.core.pipeline"])
def test_installed_duckdb_pipeline_without_governed_wheel(installed_recipe, monkeypatch,
                                                         tmp_path, refusal):
    from types import SimpleNamespace
    from unittest.mock import MagicMock

    from skifer.core import connector, pipeline

    recipe = installed_recipe
    expected = {"skifer-core": "candidate", "skifer-duckdb": recipe.CONNECTOR_SHA}
    actual = expected.copy()
    db = MagicMock()
    backend = db.return_value.__enter__.return_value
    backend.fetch_rows = MagicMock()
    monkeypatch.setitem(sys.modules, "skifer_duckdb", SimpleNamespace(DuckDBConnector=db))
    monkeypatch.setattr(recipe, "installed_artifacts", lambda: actual)
    monkeypatch.setattr(recipe.metadata, "version", lambda _: "1")
    monkeypatch.chdir(tmp_path)

    if refusal:
        if refusal == "skifer":
            actual["skifer"] = "unexpected"
            message = "Unexpected installed distribution: skifer"
        elif refusal == "fingerprint":
            actual["skifer-core"] = "other archive, same version"
            message = "Candidate fingerprint mismatch: skifer-core"
        else:
            if refusal == "RowsContract":
                monkeypatch.delattr(connector, refusal)
            else:
                monkeypatch.setitem(sys.modules, refusal, None)
            message = f"Connector contract v1 unavailable: {refusal}"
        with pytest.raises(RuntimeError) as error:
            recipe.probe("pipeline", expected)
        assert str(error.value) == message
        db.assert_not_called()
        assert list(tmp_path.iterdir()) == []
        return

    calls = []
    def compile_schema(parsed, db):
        assert parsed.raw["tables"][0]["name"] == "main.recipe_input"
        calls.append("compile")
        return "compiled"

    monkeypatch.setattr(pipeline, "compile", compile_schema)
    backend.execute_sql_with_metadata.side_effect = lambda sql: (
        calls.append(sql) or SimpleNamespace(dataframe="relation")
    )
    backend.fetch_rows.side_effect = lambda relation, limit: (
        calls.append((relation, limit)) or [{"amount": 7}]
    )
    monkeypatch.setattr(pipeline, "publish", lambda parsed, db, fqn, mode: calls.append((fqn, mode)))
    recipe.probe("pipeline", expected)
    assert calls == ["compile", "compiled", ("relation", 1), ("main.recipe_output", "overwrite")]


@pytest.mark.parametrize("refusal", [None, "engine", "evidence"])
def test_installed_duckdb_semantic_without_engine(installed_recipe, monkeypatch, tmp_path, refusal):
    from types import SimpleNamespace
    from unittest.mock import MagicMock

    from skifer.semantic.evidence import hash_sql

    recipe = installed_recipe
    expected = {"skifer": "governed", "skifer-core": "candidate",
                "skifer-duckdb": recipe.CONNECTOR_SHA}
    actual = expected.copy()
    db = MagicMock()
    backend = db.return_value.__enter__.return_value
    backend.fetch_rows = MagicMock(return_value=[{"total": 14}])
    sql = "SELECT SUM(amount) AS total FROM main.recipe_output"

    def query(query, evidence_policy):
        assert query.model_name == "orders" and query.metrics == ["total"]
        backend.execute_sql_with_metadata(sql)
        return SimpleNamespace(dataframe="relation", evidence=SimpleNamespace(
            sql_hash=hash_sql("another query" if refusal == "evidence" else sql)))

    def engine(directory, connector):
        assert connector is backend and pathlib.Path(directory) == tmp_path
        assert "main.recipe_output" in (tmp_path / "orders.yaml").read_text()
        return SimpleNamespace(query_with_evidence=query)

    monkeypatch.setitem(sys.modules, "skifer_duckdb",
                        SimpleNamespace(DuckDBConnector=db, semantic_engine=engine))
    monkeypatch.setattr(recipe, "installed_artifacts", lambda: actual)
    monkeypatch.setattr(recipe.metadata, "version", lambda _: "1")
    monkeypatch.chdir(tmp_path)
    for name in recipe.PLATFORMS:
        monkeypatch.delitem(sys.modules, name, raising=False)

    if refusal == "engine":
        actual["skifer-engine"] = "unexpected"
        with pytest.raises(RuntimeError, match="Unexpected installed distribution: skifer-engine"):
            recipe.probe("semantic", expected)
        db.assert_not_called()
        assert list(tmp_path.iterdir()) == []
    elif refusal == "evidence":
        with pytest.raises(RuntimeError, match="Evidence hash differs from executed SQL"):
            recipe.probe("semantic", expected)
        backend.fetch_rows.assert_not_called()
    else:
        recipe.probe("semantic", expected)
        db.assert_called_once_with("recipe.duckdb", read_only=True)
        backend.fetch_rows.assert_called_once_with("relation", 2)


def test_installed_recipe_manifest_has_no_user_paths(installed_recipe, monkeypatch, tmp_path):
    import getpass
    import hashlib
    import json

    recipe = installed_recipe
    built = {name: tmp_path / (name + ".whl") for name in _check_wheels_module().WHEELS}
    for name, path in built.items():
        path.write_text(name)
    commands = []
    versions = {"python": "3.12.0", "duckdb": "2.0.0", "sqlglot": "30.0.0"}

    def install(cmd, *, cwd, check):
        assert cwd == tmp_path and check
        commands.append(cmd)

    def output(cmd, *, cwd, text):
        if cmd[0] == "git":
            return "a" * 40
        assert cwd == tmp_path
        stage, expected = cmd[-2:]
        expected = json.loads(expected)
        wheels = ["skifer-core"] if stage == "pipeline" else ["skifer-core", "skifer"]
        assert expected == {**{name: hashlib.sha256(name.encode()).hexdigest() for name in wheels},
                            "skifer-duckdb": recipe.CONNECTOR_SHA}
        return json.dumps(versions)

    monkeypatch.setattr(recipe.subprocess, "run", install)
    monkeypatch.setattr(recipe.subprocess, "check_output", output)
    manifest = tmp_path / "manifest.json"
    recipe.run_recipe(built, tmp_path, manifest, lambda path: path / "python")
    core = f"skifer-core[dialects] @ {built['skifer-core'].as_uri()}"
    governed = f"skifer[semantic-full] @ {built['skifer'].as_uri()}"
    pinned = recipe.CONNECTOR_URL + recipe.CONNECTOR_SHA
    assert commands == [
        [tmp_path / "pipeline/python", "-I", "-m", "pip", "install", core, f"skifer-duckdb @ {pinned}"],
        [tmp_path / "semantic/python", "-I", "-m", "pip", "install", core, governed,
         f"skifer-duckdb[semantic] @ {pinned}"],
    ]
    content = manifest.read_text()
    assert str(pathlib.Path.home()) not in content and getpass.getuser() not in content
    assert json.loads(content) == {
        "git_sha": "a" * 40, "connector_sha": recipe.CONNECTOR_SHA,
        "wheels_sha256": {name: hashlib.sha256(path.read_bytes()).hexdigest()
                          for name, path in built.items()},
        "versions": {"pipeline": versions, "semantic": versions},
    }


@pytest.mark.skipif(tomllib is None, reason="wheel ownership requires tomllib")
def test_governed_platform_imports_are_closed():
    import ast
    from collections import Counter

    wheels = _check_wheels_module()
    allowed = Counter([
        ("skifer.analyzer.parity", "from pyspark.sql import functions as F"),
        ("skifer.cli", "import mlflow"),
        ("skifer.core.environment", "import databricks.sdk"),
        ("skifer.core.environment", "from databricks.sdk import WorkspaceClient"),
        ("skifer.core.environment", "import pyspark.errors.utils as _pu"),
        ("skifer.observability.history", "from pyspark.sql import Row"),
        ("skifer.observability.tracing_exporters", "importlib.import_module('mlflow')"),
        ("skifer.observability.tracing_exporters", "importlib.import_module('mlflow.entities.trace_location')"),
        ("skifer.semantic.llm_provider", "from databricks.sdk.core import Config"),
    ])
    found = Counter()
    for path in sorted(wheels.predicted_files("skifer")):
        if not path.endswith(".py"):
            continue
        tree = ast.parse((wheels.SRC / path).read_text())
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                names = [entry.name for entry in node.names]
            elif isinstance(node, ast.ImportFrom) and not node.level:
                names = [node.module]
            elif (isinstance(node, ast.Call) and
                  ast.unparse(node.func).split(".")[-1] in {"import_module", "__import__"} and
                  node.args and isinstance(node.args[0], ast.Constant) and
                  isinstance(node.args[0].value, str)):
                names = [node.args[0].value]
            else:
                continue
            if any(name.split(".")[0] in wheels.FORBIDDEN_MODULES for name in names):
                found[(wheels._module_name(path), ast.unparse(node))] += 1
    added = found - allowed
    assert not added, f"Added platform imports in governed wheel: {dict(added)}"


@pytest.mark.parametrize(("archive_info", "fingerprint"), [
    pytest.param({"hashes": {"sha256": "a" * 64}}, "a" * 64, id="hashes"),
    pytest.param({"hash": "sha256=" + "a" * 64}, "a" * 64, id="legacy"),
    pytest.param({"hashes": {"sha256": "a" * 64}, "hash": "sha256=" + "b" * 64},
                 "a" * 64, id="hashes-first"),
    pytest.param({"hash": "md5=" + "b" * 32}, None, id="md5"),
    pytest.param({}, None, id="missing"),
])
def test_installed_archive_fingerprint(installed_recipe, monkeypatch, tmp_path,
                                       archive_info, fingerprint):
    import json
    from importlib.metadata import PathDistribution

    dist_info = tmp_path / "skifer_core-1.dist-info"
    dist_info.mkdir()
    (dist_info / "METADATA").write_text("Name: skifer-core\nVersion: 1\n")
    (dist_info / "direct_url.json").write_text(json.dumps({"archive_info": archive_info}))
    monkeypatch.setattr(installed_recipe.metadata, "distributions",
                        lambda: [PathDistribution(dist_info)])

    assert installed_recipe.installed_artifacts() == {"skifer-core": fingerprint}
    expected = {"skifer-core": "a" * 64}
    if fingerprint is None:
        with pytest.raises(RuntimeError, match="^Candidate fingerprint mismatch: skifer-core$"):
            installed_recipe.check_install(expected)
    else:
        installed_recipe.check_install(expected)


@pytest.mark.skipif(tomllib is None, reason="wheel ownership requires tomllib")
def test_project_session_belongs_to_governed_wheel():
    owners, _ = _check_wheels_module().ownership()
    assert owners["skifer/project_session.py"] == ["skifer"]


@pytest.mark.skipif(tomllib is None, reason="wheel ownership requires tomllib")
def test_resource_ownership_reports_orphan(tmp_path, monkeypatch):
    check_wheels = _check_wheels_module()
    owners, orphans = check_wheels.ownership(suffix=None)
    assert not orphans
    for name in ("GUIDE.md", "agent-block.md", "skifer-pipeline.schema.json"):
        assert owners[f"skifer/authoring/{name}"] == ["skifer"]

    src = tmp_path / "src"
    orphan = src / "skifer" / "unclaimed.txt"
    orphan.parent.mkdir(parents=True)
    orphan.write_text("data")
    monkeypatch.setattr(check_wheels, "SRC", src)
    assert check_wheels.ownership(suffix=None)[1] == ["skifer/unclaimed.txt"]
