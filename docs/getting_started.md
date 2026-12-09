# Getting Started

## Start a project with `skifer init`

With the `skifer` wheel installed, create and check a project offline:

```bash
skifer init my-project
cd my-project
skifer validate schemas/silver/orders.yaml
skifer lint
```

With `skifer-duckdb` installed, run `python starter_duckdb.py` to prepare the
sample table, then launch `orders.ipynb` with
`SKIFER_PROVIDER=duckdb` in the environment. The preview shows order 1 with
amount 12. The local provider needs no credentials.

Repeat `skifer init` in the project directory to keep the current kit. Run
`skifer init --update` to refresh it from the installed wheel. The hashes in
`.skifer/init.json` identify managed files and instruction blocks. Keep your
own instructions outside the markers. Exit code 0 means success, 3 names a
conflict before writing, and 1 reports an I/O failure.

If initialization is interrupted, rerun `skifer init --update` because the manifest
is written last. Once the manifest exists, plain `skifer init` skips managed
resources, and `--update` checks them for local edits.

This path starts with one local YAML pipeline and ends at governed agent actions. Every example is
executed by `tests/test_examples.py`, uses local files only, and needs no API key, network access,
Databricks account, or cluster.

## 1. Install

From a checkout, install the package with its local Spark runtime:

```bash
pip install -e ".[spark]"
```

The full extras matrix—including Databricks, LLM providers, serving, tracing, and MCP—is in the
installation section of the project `README.md`.

Run `skifer guide` from any directory to read the offline authoring guide for your installed version.

## 2. Configure local mode

Skifer discovers `config.yaml` by walking upward from the current directory. The minimum
local configuration has `default_env` set to `LOCAL`, a `priority_check` containing `LOCAL`, and one
`LOCAL` environment with `catalog: null` and `is_production: false`.

`catalog: null` is the switch that selects local PySpark, Delta Lake, and the embedded Derby
metastore. Interactive runs also receive a personal schema suffix, so the first two examples cannot
overwrite a shared table. The repository's existing `config.yaml` already contains this local
configuration.

## 3. Run the first pipeline

```bash
python examples/01_first_pipeline/run.py
```

The script reads seven CSV rows, removes a cancelled order and a missing amount, and deduplicates the
business key. It shapes the remaining four rows and writes a Delta table in your local sandbox
schema. The table is the pipeline product, and `run_from_yaml` returns the run's `run_id`; the script
reads the table back explicitly to print it.

See `examples/01_first_pipeline/` for the input rows, YAML, expected table, and an
explanation of each removed row.

### Preview a published table in a notebook

From the project directory or a subdirectory, read the orders table through the operator's binding:

```python
from skifer import open_project

with open_project() as project:
    run = project.run_from_yaml("schemas/silver/orders.yaml", target_layer="silver")
    print(run.run_id, run.target_fqn)
    print(project.preview("silver", "orders", limit=20))
```

Subject to the repository and home-directory boundaries below,
`open_project()` searches from the current directory up to the filesystem root and opens
the nearest directory containing a `config.yaml` file. If none exists, it uses the current
directory and reports the usual missing configuration error. An explicit `root=` opens
that directory directly. The binding resolves the physical table, including
any sandbox suffix. The result is a list of dictionaries. The default limit is 20 and the
accepted range is 1 through 1,000.

Discovery checks the first directory containing a `.git` file or directory, then stops.
It excludes the user's home directory and its ancestors. A `config.yaml` qualifies
only if it is a YAML mapping with a top-level `environments` or `providers` key.

With a [configured provider factory](services_and_api.md), set `SKIFER_PROVIDER` in the
process environment or in an untracked `.env` at the project root. A Python caller can
override either with `provider=`. A project without a provider selection or a
`providers:` block uses its historical Spark configuration. To inspect the stage, read
`project.env`. For SQL bindings, stage detection uses the provider's declared environment
names in project priority order and the connector's catalog or catalog-access check.
The first preview or access to `project.env` detects the stage. A binding without stage
declarations can preview its destination directly.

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

Example 02 adds `data_product` and `contract` blocks to the pipeline you just ran. That opt-in routes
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
| Look up exact Python classes, methods, and return types | [API Reference](api_reference.md) | — |
| Install on Databricks instead of running locally | [Databricks installation](install_databricks.md) | — |
