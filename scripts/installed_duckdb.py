"""Install and exercise the candidate wheels against the pinned DuckDB connector."""

import contextlib
import hashlib
import importlib
import json
import os
import platform
import re
import subprocess
import sys
from importlib import metadata
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

CONNECTOR_SHA = "c86de9efc73ab17c3f3c83099c426efb6c846f5d"
CONNECTOR_URL = "git+https://github.com/morzu117/skifer-duckdb@"
PLATFORMS = ("pyspark", "delta", "mlflow", "databricks")

PIPELINE_YAML = """
tables:
  - name: main.recipe_input
    alias: src
    filter: ["amount:greater_than:0"]
select_final:
  - [amount, amount]
"""


def installed_artifacts():
    artifacts = {}
    for dist in metadata.distributions():
        name = re.sub(r"[-_.]+", "-", dist.metadata["Name"]).lower()
        if name != "skifer" and not name.startswith("skifer-"):
            continue
        origin = json.loads(dist.read_text("direct_url.json") or "{}")
        if name in artifacts:
            raise RuntimeError(f"Duplicate installed distribution: {name}")
        if name == "skifer-duckdb":
            artifacts[name] = origin.get("vcs_info", {}).get("commit_id")
        else:
            archive = origin.get("archive_info", {})
            fingerprint = archive.get("hashes", {}).get("sha256")
            if fingerprint is None:
                legacy = archive.get("hash")
                if isinstance(legacy, str) and legacy.startswith("sha256="):
                    fingerprint = legacy.removeprefix("sha256=")
            artifacts[name] = fingerprint
    return artifacts


def check_install(expected):
    actual = installed_artifacts()
    for name in sorted(set(actual) - set(expected)):
        raise RuntimeError(f"Unexpected installed distribution: {name}")
    for name, fingerprint in expected.items():
        if actual.get(name) != fingerprint:
            raise RuntimeError(f"Candidate fingerprint mismatch: {name}")


def contracts():
    try:
        from skifer.core.connector import RowsContract
    except ImportError as exc:
        raise RuntimeError("Connector contract v1 unavailable: RowsContract") from exc
    try:
        pipeline = importlib.import_module("skifer.core.pipeline")
    except ModuleNotFoundError as exc:
        if exc.name != "skifer.core.pipeline":
            raise
        raise RuntimeError("Connector contract v1 unavailable: skifer.core.pipeline") from exc
    return RowsContract, pipeline


def pipeline_recipe(connector, pipeline):
    from skifer import parse_schema
    from skifer.core.ir import parse_to_ir

    connector.execute_sql("CREATE TABLE recipe_input AS SELECT * FROM (VALUES (-1),(7),(7)) t(amount)")
    parsed = parse_to_ir(parse_schema(PIPELINE_YAML))
    sql = pipeline.compile(parsed, connector)
    result = connector.execute_sql_with_metadata(sql)
    if connector.fetch_rows(result.dataframe, 1) != [{"amount": 7}]:
        raise RuntimeError("Incorrect bounded DuckDB result")
    pipeline.publish(parsed, connector, "main.recipe_output", "overwrite")


def semantic_recipe(connector):
    from skifer.semantic.evidence import EvidencePolicy, hash_sql
    from skifer.semantic.resolver import SemanticQuery
    from skifer_duckdb import semantic_engine

    Path("orders.yaml").write_text(
        "models:\n  - key: orders\n    name: orders\n    table: main.recipe_output\n"
        "    dimensions: []\n    metrics: [{name: total, sql: amount, type: sum}]\n"
    )
    Path("semantic_catalog.yaml").write_text(
        "models: [{key: orders, file: orders.yaml, dimensions: [], metrics: [total]}]\n"
    )
    engine = semantic_engine(str(Path.cwd()), connector)
    with patch.object(connector, "execute_sql_with_metadata",
                      wraps=connector.execute_sql_with_metadata) as executed:
        result = engine.query_with_evidence(SemanticQuery("orders", metrics=["total"]),
                                            evidence_policy=EvidencePolicy(include_sql=True))
    executed.assert_called_once()
    if result.evidence.sql_hash != hash_sql(executed.call_args.args[0]):
        raise RuntimeError("Evidence hash differs from executed SQL")
    if connector.fetch_rows(result.dataframe, 2) != [{"total": 14}]:
        raise RuntimeError("Incorrect semantic result from published table")
    loaded = sorted(set(PLATFORMS).intersection(sys.modules))
    if loaded:
        raise RuntimeError(f"Platform modules loaded: {', '.join(loaded)}")


def notebook_binding():
    from skifer.services.binding import Binding
    from skifer_duckdb import DuckDBConnector

    connector = DuckDBConnector("recipe.duckdb")
    return Binding(connector, object(), owned=[connector.close])


def notebook_recipe():
    from skifer.services.binding import BindingClosedError

    Path("config.yaml").write_text("providers: {duckdb: {factory: '__main__:notebook_binding'}}\n")
    Path(".env").write_text("SKIFER_PROVIDER=duckdb\n")
    source = Path("schemas/silver/orders.yaml")
    source.parent.mkdir(parents=True, exist_ok=True)
    source.write_text(PIPELINE_YAML)
    from skifer_duckdb import DuckDBConnector
    with DuckDBConnector("recipe.duckdb") as setup:
        setup.execute_sql("CREATE SCHEMA silver")
    with patch("builtins.print", wraps=print) as output:
        scope = {}
        exec(Path("notebook.py").read_text(), scope)
        output.assert_called_with([{"amount": 7}, {"amount": 7}])
    assert scope["run"].target_fqn == "silver.orders"
    try:
        scope["project"].preview("silver", "orders")
    except BindingClosedError:
        pass
    else:
        raise AssertionError("Notebook session remained open")
    assert not set(PLATFORMS).intersection(sys.modules)
    print("DuckDB notebook: session closed, skifer-engine absent")


def test_guide_from_empty_directory_installed_wheel():
    """Exercise the installed console script after the candidate fingerprint check."""
    import duckdb
    import shutil
    import sysconfig
    from importlib.resources import files

    script = shutil.which("skifer", path=sysconfig.get_path("scripts"))
    if script is None:
        raise RuntimeError("Missing installed skifer entry point")
    with TemporaryDirectory() as cwd, TemporaryDirectory() as guard:
        Path(guard, "sitecustomize.py").write_text(
            "import sys\n"
            "def audit(event, args):\n"
            "    if event.startswith('socket.') or (event == 'import' and args[0] == 'pyspark'):\n"
            "        raise RuntimeError('Unexpected dependency during skifer guide')\n"
            "sys.addaudithook(audit)\n"
        )
        output = subprocess.check_output(
            [script, "guide"], cwd=cwd, text=True,
            env={**os.environ, "PYTHONPATH": guard, "PYTHONNOUSERSITE": "1"},
        )
        # Keep the same network/Spark guard for the entire installed starter.
        env = {**os.environ, "PYTHONPATH": guard, "PYTHONNOUSERSITE": "1",
               "SKIFER_PROVIDER": "duckdb"}
        module_output = subprocess.check_output(
            [sys.executable, "-m", "skifer", "guide"], cwd=cwd, text=True, env=env,
        )
        if module_output != output:
            raise RuntimeError("python -m skifer guide differs from skifer guide")
        commands = ([script, "init"], [script, "lint"])
        for command in commands:
            result = subprocess.check_output(command, cwd=cwd, text=True, env=env)
            print(result, end="", file=sys.stderr)
        shutil.rmtree(Path(cwd, ".skifer"))
        execute_cells = (
            "import json; from pathlib import Path\n"
            "for cell in json.loads(Path('orders.ipynb').read_bytes())['cells']:\n"
            "    if cell['cell_type'] == 'code': exec(''.join(cell['source']))"
        )
        preview = subprocess.check_output([sys.executable, "-c", execute_cells],
                                          cwd=cwd, text=True, env=env)
        if preview.splitlines()[1:] != ["[{'order_id': 1, 'amount': 12}]"]:
            raise RuntimeError(f"Incorrect starter notebook preview: {preview}")
        print(preview, end="", file=sys.stderr)
        with duckdb.connect(str(Path(cwd, ".skifer/silver.duckdb")), read_only=True) as db:
            if db.table("main.orders_input").order("order_id").fetchall() != [
                (1, "ACTIVE", 12), (2, "CANCELLED", 20),
            ]:
                raise RuntimeError("Starter source differs from the packaged orders")
        # Outside the home directory, open_project() climbs only within a Git repository.
        subprocess.run(["git", "init", "-q"], cwd=cwd, check=True)
        nested = Path(cwd, "notebooks")
        nested.mkdir()
        # Load the generated notebook by path while leaving the kernel in notebooks/.
        notebook = json.loads(Path(cwd, "orders.ipynb").read_bytes())
        code = "\n".join("".join(cell["source"]) for cell in notebook["cells"]
                         if cell["cell_type"] == "code")
        nested_preview = subprocess.check_output([sys.executable, "-c", code],
                                                 cwd=nested, text=True, env=env)
        if nested_preview.splitlines()[1:] != ["[{'order_id': 1, 'amount': 12}]"]:
            raise RuntimeError(f"Incorrect nested starter notebook preview: {nested_preview}")
        subprocess.run([sys.executable, Path(cwd, "starter_duckdb.py")],
                       cwd=nested, env=env, check=True)
        if (nested / ".skifer").exists():
            raise RuntimeError("Starter wrote .skifer inside the notebook directory")
    guide = files("skifer.authoring").joinpath("GUIDE.md").read_text(encoding="utf-8")
    if output != f"skifer {metadata.version('skifer')}\n{guide}":
        raise RuntimeError("skifer guide differs from the installed candidate version or guide")
    print("Installed skifer guide: version and content verified offline", file=sys.stderr)


def probe(stage, expected):
    check_install(expected)
    rows_contract, pipeline = contracts()
    from skifer_duckdb import DuckDBConnector

    with DuckDBConnector("recipe.duckdb", read_only=stage == "semantic") as connector:
        if not isinstance(connector, rows_contract):
            raise RuntimeError("Connector contract v1 unavailable: RowsContract")
        if stage == "pipeline":
            pipeline_recipe(connector, pipeline)
        else:
            semantic_recipe(connector)
    return {"python": platform.python_version(), "duckdb": metadata.version("duckdb"),
            "sqlglot": metadata.version("sqlglot")}


def run_recipe(built, work, manifest, make_venv):
    hashes = {name: hashlib.sha256(path.read_bytes()).hexdigest() for name, path in built.items()}
    versions = {}
    worker = work / "installed_duckdb.py"
    guide = (Path(__file__).resolve().parents[1] / "docs/getting_started.md").read_text()
    notebook = next(block for block in re.findall(r"```python\n(.*?)```", guide, re.S)
                    if "with open_project()" in block)
    (work / "notebook.py").write_text(notebook)
    worker.write_bytes(Path(__file__).read_bytes())
    for stage in ("pipeline", "semantic"):
        python = make_venv(work / stage)
        selected = {"skifer-core": "dialects"}
        connector = "skifer-duckdb"
        if stage == "semantic":
            selected["skifer"] = "semantic-full"
            connector += "[semantic]"
        requirements = [f"{name}[{extra}] @ {built[name].resolve().as_uri()}"
                        for name, extra in selected.items()]
        requirements.append(f"{connector} @ {CONNECTOR_URL}{CONNECTOR_SHA}")
        subprocess.run([python, "-I", "-m", "pip", "install", *requirements], cwd=work, check=True)
        expected = {name: hashes[name] for name in selected}
        expected["skifer-duckdb"] = CONNECTOR_SHA
        output = subprocess.check_output(
            [python, "-I", worker, stage, json.dumps(expected)], cwd=work, text=True,
        )
        versions[stage] = json.loads(output)
    git_sha = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=Path(__file__).parent,
                                      text=True).strip()
    manifest.parent.mkdir(parents=True, exist_ok=True)
    manifest.write_text(json.dumps({"git_sha": git_sha, "connector_sha": CONNECTOR_SHA,
                                    "wheels_sha256": hashes, "versions": versions},
                                   indent=2, sort_keys=True) + "\n")


if __name__ == "__main__":
    with contextlib.redirect_stdout(sys.stderr):
        versions = probe(sys.argv[1], json.loads(sys.argv[2]))
        if sys.argv[1] == "semantic":
            test_guide_from_empty_directory_installed_wheel()
            notebook_recipe()
    print(json.dumps(versions))
