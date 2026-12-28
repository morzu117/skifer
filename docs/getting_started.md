# Getting Started

## Quick start with the authoring kit

DuckDB runs locally without Spark, Java or credentials. Start at the root of a
Skifer clone with a fresh Python virtual environment active.
The development install supplies DuckDB and the core code. The `dialects` extra
supplies SQLGlot. Install the pinned connector with `--no-deps` because its
declared dependency on the separate `skifer-core` wheel is still unpublished.

```bash
python -m pip install -e ".[dev,dialects]"
python -m pip install --no-deps "skifer-duckdb @ git+https://github.com/morzu117/skifer-duckdb@c86de9efc73ab17c3f3c83099c426efb6c846f5d"
```

Once the split Skifer wheels and the DuckDB connector are published on PyPI,
`pip install skifer skifer-duckdb` will be the short form.

With the same environment active, switch to an empty working directory. Generate a
project there. The notebook runs from a clean copy of this project, including one
without `.skifer/`. On open, DuckDB creates `main.orders_input` from
`starter_data/orders.csv` through its Python relation API if the table is missing.

```bash
skifer init demo
cd demo
```

For local Spark, install the Spark runtime and set `SKIFER_PROVIDER=spark` before
starting a notebook kernel with an active local Delta-enabled Spark session.
Opening the project publishes the same CSV through `schemas/bronze/orders.yaml`
if the Spark source table is missing. The silver YAML takes its source table
from the selected environment in `config.yaml`.

Edit `schemas/silver/orders.yaml` to select the cancelled order:

```diff
@@ -4,3 +4,3 @@
     filter:
-      status: {equals: ACTIVE}
+      status: {equals: CANCELLED}
 select_final:
```

Select the DuckDB provider in the same shell:

```bash
export SKIFER_PROVIDER=duckdb
```

Run the following cell in the generated `orders.ipynb`, or save it as `run_orders.py`
to use the same Python environment from the shell.

```python
from skifer import open_project

with open_project() as project:
    run = project.run_from_yaml("schemas/silver/orders.yaml", target_layer="silver")
    print(run.run_id, run.target_fqn)
    print(project.preview("silver", "orders", limit=20))
```

To execute the script from the project directory:

```bash
python run_orders.py
```

The first line prints the run UUID and `silver.orders`. The next line is the preview:

```text
[{'order_id': 2, 'amount': 20}]
```

Run `skifer guide` for the installed authoring reference. Run `skifer lint` to
check the project offline. Plain `skifer init` keeps existing managed files.
Use `skifer init --update` to refresh them. The manifest in `.skifer/init.json`
tracks local edits. Exit code 3 reports a conflict before writing, and 1 reports
an I/O failure. After an interrupted initialization, rerun `skifer init --update`.

## Continue with Spark and existing projects

- `examples/28_authoring_kit/` runs the generated starter on DuckDB and local Spark using the same two orders.
- For CSV ingestion, deduplication and rounding on Spark, run `python examples/01_first_pipeline/run.py` from a checkout with Java and the Spark runtime installed.
- Use [Spark business rules](rules.md) for calculations that require the DataFrame API. The [historical sandbox bootstrap](sandbox_project_bootstrap.md) documents the engine-based setup.
- To migrate a SQL check, a loader filter or a materialized-view schedule, follow the [strict authoring migration table](strict_authoring.md#migrate-each-author-sql-gate).

### Local Spark and Java

Example 01 starts a local Spark JVM. If it fails with
`JAVA_GATEWAY_EXITED: Java gateway process exited before sending its port number`,
run `java -version` in the same shell. Install a JDK 17 if needed. On macOS with
Homebrew, run `brew install openjdk@17` and set
`export JAVA_HOME="$(brew --prefix openjdk@17)/libexec/openjdk.jdk/Contents/Home"`
before rerunning the example.

## How the notebook finds the project

`open_project()` starts in the current directory and opens the nearest `config.yaml`
whose YAML mapping contains `environments` or `providers`. Discovery stops after checking
the nearest directory containing a `.git` file or directory. It excludes your home
directory and its ancestors. Outside your home directory, discovery checks only the
current directory unless it finds a Git repository. On Databricks it can also search
upward inside `/Workspace` without Git, excluding the mount and its direct children.

On Unix, discovery refuses a project if its directory, configuration, `.env` or declared
local provider and rule modules have unsafe ownership or write permissions. Databricks
workspace ACLs govern paths inside `/Workspace`. To select a directory you trust
directly and bypass discovery checks, use `open_project(root=...)`.

The binding resolves the physical table, including
any sandbox suffix. The result is a list of dictionaries. The default limit is 20 and the
accepted range is 1 through 1,000.

With a [configured provider factory](services_and_api.md), set `SKIFER_PROVIDER` in the
process environment or in an untracked `.env` at the project root. A Python caller can
override either with `provider=`. A project without a provider selection or a
`providers:` block uses its historical Spark configuration. To inspect the stage, read
`project.env`. For SQL bindings, stage detection uses the provider's declared environment
names in project priority order and the connector's catalog or catalog-access check.
The first preview or access to `project.env` detects the stage. A binding without stage
declarations can preview its destination directly.

The starter’s `starter_spark:open_binding` delegates to the historical
`skifer.services.binding._legacy_binding`. It takes no arguments and opens the
configuration next to its own file in the operator-controlled project.

For a configured `module:callable`, a Python module file or package in the trusted
project root takes precedence over an installed namesake, even one already imported.
Skifer caches local factories in a Python package private to that project. Use relative
imports for project siblings. This leaves `sys.path` unchanged. Targets without a
project module use normal Python import resolution.
For example, `from . import helper` loads a sibling of the local factory. An absolute
`import helper` follows the usual Python import resolution.

The run resolves its YAML relative to the project root and takes the target table name
from the filename unless you supply `target_table_name=`. On SQL bindings, the publication
mode defaults to `overwrite`. Pass `mode="append"` to append. A template parameter named
`write_mode` supplies only the value of `{{ write_mode }}`.
Preflight refuses modes the connector does not advertise. Pass conditional capability
names through `accepted_conditions=` to acknowledge their documented limits. The Spark
runtime uses its pipeline-defined write path and refuses an explicit `mode="append"`.

For Spark execution, declare importable Python module names at the root of `config.yaml`,
for example `rule_modules: [rules.orders]`. The engine validates the pipeline YAML before
importing those modules. Each module must resolve to a file in the project. Installed
packages and standard library modules are refused. Projects that already register rules by importing them manually
can omit the list. Only the inspection service (`RuleService.scan`, listings and dependency
graphs) walks the project's `rules/` directory. SQL execution refuses Python rules and
certified publication during preflight.

The Git tracking check applies to the project's `.env` file. Operators are responsible
for process-level `SKIFER_PROVIDER` values, including values supplied as job parameters.

## 4. Add a contract and certification

```bash
python examples/02_quality_and_contract/run.py
```

Example 02 adds `data_product` and `contract` blocks to the Spark orders example. That opt-in routes
the write through staged publication: checks run before promotion, a passing snapshot becomes the
consumer table, and a failing one is quarantined while the previous good table remains in place. The
run prints the resulting `CERTIFIED` record from a local SQLite certification store.

Certification is operational state, not a report to file away. With semantic certification policy
set to `enforce`, the semantic layer refuses data whose certification is missing, failed, or too old.
See `examples/02_quality_and_contract/` for the complete publication flow.

## 5. Query semantic names and inspect evidence

```bash
python examples/03_semantic_and_question/run.py
```

Example 03 republishes example 02's certified table so it works from a clean checkout, then executes
an explicit `SemanticQuery` for revenue and order count by region. It prints the DataFrame and the
evidence from that same execution: the SQL hash, datasets read, and frozen certification snapshot.
No LLM is called.

The **LLM never writes the SQL**. A `GenBIAgent` adds natural-language selection of names already
declared in the semantic model; `QueryResolver` validates those names and builds SQL
deterministically. If a proposed name does not exist, the request is refused with nearest-name
suggestions rather than compiling an invented column.

See `examples/03_semantic_and_question/` for the model YAML, exact result, evidence,
and the visible unknown-name refusal.

## 6. Govern an action

```bash
python examples/04_governed_capability/run.py
```

Reading governed data and changing an external system are different boundaries. Example 04 loads a
closed capability definition and registers a fake in-process executor, but default `SHADOW` autonomy
wins over the document's more permissive `guarded` ceiling. The result is `PROPOSED`, with zero
executor calls and no credential broker.

The script also submits an undeclared `priority` argument and prints the refusal before showing that
the executor call count is still zero. There is no rollback because nothing ran. See
`examples/04_governed_capability/` for the capability catalog and complete output.

## 7. Where to go next

| You want to… | Read | Run |
|---|---|---|
| Define rules, joins, aggregates, partials, source shaping, streaming tables, or materialized views | [Core Engine](core.md) and [YAML reference](yaml_spec.md) | `examples/05_rules_join_aggregate/` through `examples/09_streaming_table/` |
| Understand governance from pipeline contract through agent action | [Governance](governance.md) | `examples/10_monitor_and_quarantine/` and `examples/18_capability_execution/` continue the introductory path |
| Define checks, contracts, certified publication, or runtime tracing | [Data Observability](observability.md) | `examples/10_monitor_and_quarantine/` and `examples/12_tracing/` |
| Inspect static column provenance and its limits | [Lineage & Data Dictionary](lineage.md) | `examples/11_lineage_and_dictionary/` |
| Build, synchronize, and plan semantic models | [Semantic Layer](semantic.md) | `examples/13_semantic_projection/` and `examples/14_domain_graph/` |
| Ask natural-language questions while keeping SQL deterministic | [Agentic Layer](agentic.md#genbiagent) | `examples/15_genbi_agent/` |
| Expose governed reads to external agents through MCP | [Read-only MCP](mcp.md) | `examples/16_mcp_readonly/` |
| Turn usage patterns into human-reviewed optimization proposals | [Supervised adaptive Gold](adaptive.md) | `examples/17_adaptive_gold/` |
| Govern external write-back approvals, idempotency, and compensation | [Governed capabilities](capabilities.md) | `examples/18_capability_execution/` |
| Spot redundant or Photon-breaking rule work without running Spark | [Business Rules](rules.md) | `examples/19_rule_optimizer/` |
| Draft pipeline YAML offline and export it to Airflow or runner scripts | [Agentic Layer](agentic.md#builderagent-etl-pipeline-generation) | `examples/20_builder_and_orchestration/` |
| Route a natural-language question to a specialist agent | [Agentic Layer](agentic.md#agentichub-unified-conversational-router) | `examples/21_hub_routing/` |
| Run data-quality checks against a real table through an agent | [Agentic Layer](agentic.md#qualityagent-conversational-data-quality) | `examples/22_quality_agent/` |
| Emit lineage events to an external catalog without leaking data | [Data Observability](observability.md#openlineage) | `examples/23_openlineage/` |
| Turn existing SQL into a first-draft Skifer pipeline | [Project Analyzer](project_analyzer.md) | `examples/24_project_analyzer/` |
| Answer outside the semantic layer with a candidate metric, then certify it | [Metric candidates](metric_candidates.md) | `examples/25_metric_candidates/` |
| Compile portable SQL and execute it locally with DuckDB | [SQL portability](core.md#portabilite-sql-connecteurs-matrice-dialectes-plan-46) | `examples/26_portable_sql/` |
| Inspect guarded Microsoft Fabric T-SQL without a driver or account | [Fabric integration](integrations/fabric.md) | `examples/27_fabric_tsql/` |
| Check an Atlas delivery and run its governed queries on DuckDB | [Atlas acceptance runbook](integrations/atlas/recette.md) | `examples/29_atlas_liaison/` |
| Look up exact Python classes, methods, and return types | [API Reference](api_reference.md) | — |
| Install on Databricks instead of running locally | [Databricks installation](install_databricks.md) | — |
