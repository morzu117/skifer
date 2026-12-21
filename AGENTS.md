# AGENTS.md — Skifer

## Architecture in one sentence
Declarative YAML schemas ("what") are strictly decoupled from Python business rules ("how"). The `SkiferEngine` bridges them at runtime: loads a YAML schema, resolves sandbox tables, applies `RuleRegistry` rules, and writes a Delta table.

## Package layout
```
src/skifer/
  core/         # 12 Spark-free language modules + SkiferEngine/runtime modules split by wheel
    connector.py       # Narrow execution/catalog/publication protocols + ExecutionResult (Plan 46.2)
    dialect.py         # Lazy SQL rendering: databricks / duckdb / snowflake / fabric (Plans 46.2, 48.1)
    capability_matrix.py # Explicit supported / conditional / refused operations per target (Plan 46.2)
    pipeline.py        # Stateless connector compile/report/execute/publish orchestration (Plan 47)
    spark_connector.py # Connector-contract adapter over SparkBackend (Plan 47; engine wheel)
  databricks/
    warehouse.py       # Databricks SQL warehouse connector over a borrowed DB-API connection
  semantic/     # SemanticEngine (catalog-first, lazy), SemanticBuilder (LLM), SemanticValidator
                # atlas_export.py — check_export validates atlas-export/v1 across files (R1–R15)
                # json_schema.py — generated semantic document JSON Schema, necessary not sufficient (Plan 46.5)
                # metric_views.py — pure translation to Unity Catalog metric views, for Genie (Plan 42)
                # llm_provider.py — LLMProvider ABC + DatabricksProvider / OpenAI / Anthropic / Google
                # access_policy.py (pure cert policy), dependencies.py, output_projection.py — Plan 29
                # draft_builder.py (managed drafts), sync.py (three-way merge),
                # persistence.py (shared atomic YAML write + catalog entry) — Plan 29
                # resolver.py — QueryResolver (moved from agentic/ in Plan 46.1; shim with DeprecationWarning)
                # rows.py — bounded native-result reads through RowsContract (Plan 47)
  agentic/      # GenBIAgent, SessionHistory
                # candidate_agent.py — MetricCandidateAgent, governed fallback outside the semantic layer (Plan 44)
  candidates/   # Metric candidates (Plan 44): models (closed states), store (append-only runs/history),
                # redaction, validator (coherence/frequency/stability), promotion (level 1 views, level 2
                # O_EXCL drafts), service (CandidateService, all arbitration logic), drift (observation only), reference
  knowledge/    # Knowledge graph for the fallback agent (Plan 44): models, store, sync, index (bm25|dense|hybrid),
                # embeddings (optional [knowledge-embeddings], local cache only), benchmark (D7)
                # core/spark_backend.py — SparkBackend, the single runtime backend (Plan 26)
  observability/ # checks, monitor, contracts, alerts, history, reporter
                # certification{,_store}.py, publication.py, quarantine.py, odcs.py, uc_mirror.py — Plan 29
                # metadata_store.py, metadata_index.py, incidents.py, audit.py — Plan 31
    certified_publisher.py   # CertifiedPublisher, publish_certified and the Spark adapter
    certified_conformance.py # Shared publisher conformance kit and profile tests
                # store_backend.py — narrow governed-store persistence protocols (Plan 47)
  lineage/      # tracker, dictionary, renderer, classification.py — Plan 31 propagation
  services/     # transport-neutral application layer (Plan 31):
                # context.py, serialization.py, project.py, rules.py, governance.py, quality.py,
                # semantic.py, agents.py, identity.py, execution.py, container.py
    binding.py         # Operator-selected connector, certification store and optional runtime
  api/          # optional local FastAPI: app.py, security.py, errors.py, routes/ — Plan 31
  mcp/          # Read-only MCP server: server/resources/tools/auth/config/runtime — Plan 29 feature 7
  adaptive/     # Usage events -> patterns -> explainable proposals -> human review — Plan 29 feature 8
  capabilities/ # Governed write-back: validator, registry, preconditions, autonomy,
                #   credentials, idempotent executor, append-only history, harness — Plan 29 feature 9
  serving/      # SkiferResponsesAgent (mlflow.pyfunc.ResponsesAgent), log_agent(), hub_response_to_text()
  analyzer/     # Deterministic SQL -> Skifer pipeline project analyzer (Plan 43), optional [analyzer]/[databricks]:
                # frontends.py (.sql/.py/.ipynb extraction), parser.py (lazy sqlglot), mapper.py (AST -> schema_dict),
                # roundtrip.py (compile_select oracle), dag.py/splitter.py (CTE/subquery split, 43.3),
                # patterns.py/fingerprint.py (recurring shared rules, 43.4), emitter.py (validated drafts + stubs),
                # parity.py (disposable-table vs. legacy, 43.5), llm_enrichment.py (naming only, never structure, 43.6),
                # history.py (system.query.history via the Databricks SDK, 43.7)
  testing/      # Runner-independent connector conformance kit + parity normalization (Plan 47)
  spark_factory.py   # get_spark_session(): Databricks notebook > Connect serverless > Connect cluster > local[*]
  utils.py           # safe_columns and helpers
```
Public API exported from `__init__.py`: `SkiferEngine`, `RuleRegistry`, `ConfigurationManager`, `load_schema`, `parse_schema`, `safe_columns`.

## Essential commands
```bash
pip install -e ".[dev]"            # dev install
pip install --no-deps "skifer-duckdb @ git+https://github.com/morzu117/skifer-duckdb@c86de9efc73ab17c3f3c83099c426efb6c846f5d"
pip install -e ".[api]"            # FastAPI + Uvicorn local API
skifer atlas check-export DIR [--json]  # DIR contains export.yaml; [schema], plus [dialects] for SQL views
pytest                             # full test suite (no live cluster or API key needed)
pytest tests/test_core.py          # single module
uv run --extra api --extra spark --extra dev pytest  # API + Spark + dev test environment
ruff check src/                    # lint
pip install -e ".[docs]"           # mkdocs + material theme
mkdocs build --strict              # build the site; must stay warning-free
```

## Mandatory workflow for every `src/` change
1. Modify source in `src/skifer/`
2. Add/update the corresponding test in `tests/test_<module>.py`
3. Add an entry to `CHANGELOG.md` under `## [Unreleased]`
> Never bump the version in `pyproject.toml`.

When implementing a development plan from `docs/roadmap/`: **one plan point = one separate commit**, message referencing the plan point (e.g. `feat(plan17-1.2): ...`). Run `pytest tests/ -x --tb=short` and `ruff check src/` before each commit.

## Release checklist (every version bump — done by the user)
1. No new feature without associated, passing tests
2. Existing tests green — or updated with a documented reason if broken
3. `CHANGELOG.md` up to date
4. `CLAUDE.md` / `AGENTS.md` updated
5. mkdocs documentation (`docs/`) updated

## Key conventions

### Local vs Databricks mode
- `catalog: null` in `config.yaml` → local PySpark `local[*]` + Delta + Derby metastore (no cluster needed).
- FQN is `schema.table` locally, `catalog.schema.table` on Databricks.
- Env vars `DATABRICKS_HOST`, `DATABRICKS_TOKEN`, `DATABRICKS_CLUSTER_ID` trigger Connect v2.

### YAML `{{ key }}` param injection
Parameters are injected with a simple `{{ key }}` syntax (no Jinja2 dependency) before YAML parse:
```yaml
tables:
  - name: "{{ catalog }}.silver.orders"
    alias: ord
    filter:
      - "region:equals:EMEA"
      - "status:in:ACTIVE,PENDING"
      - "customer_id:is_not_null"
```

### Filter operator canonical names
`equals`, `not_equals`, `greater_than`, `less_than`, `greater_than_equal`, `less_than_equal`, `in`, `between`, `not_between`, `not_in`, `contains`, `not_contains`, `starts_with`, `ends_with`, `is_null`, `is_not_null`, `like`, `not_like`, `sql`

### `select_final` operations
`cast:type`, `upper`, `lower`, `trim`, `round:N`, `abs`, `length`, `to_date:fmt`, `nvl:val`, `coalesce:val`, `lit:val`, `calc:arithmetic`, `bool:true|false`, `expr:sql`, `split:sep,idx`, `substring:start,len`, `when:op:val`, `then:...`, `else:...`
`ceil`,

### Join types

Plan 51.12 supports paired join keys with uniqueness checks, certified table dependencies, and aggregate-first derived metrics that inherit component service restrictions.

Plan 51.14 A: `skifer.semantic.compile_export` returns join prechecks and KPI SQL at graph output grain, with the installed Skifer and SQLGlot versions.
Canonical join types: `left`, `right`, `inner`, `full`, `cross`, `left_anti`, `left_semi`.
Accepted aliases include `full outer`/`full_outer`/`outer` → `full`, `anti`/`left anti` → `left_anti`,
and `semi`/`left semi` → `left_semi`. `left_anti` and `left_semi` are Spark DataFrame-only.

```yaml
join:
  - table_from: ord
    table_to: cust
    type: cross  # cross : no keys (refused at load); no USING deduplication, rename via fields:
```

### Post-join filters (Plan 43)
A top-level `where:` / `where_groups:` block filters the DataFrame **after** every join and
**before** `business_rules` — it is never pushed down into a table's `filter:`, because on an
outer join filtering the joined side beforehand is not equivalent (it also drops the unmatched
rows the outer join exists to keep). Same two forms as a table's `filter:` (string list or
column-mapping dict for `where:`, list-of-lists OR-of-ANDs for `where_groups:`, matching
`filter_groups:`). Columns are not alias-qualified — resolved by name on the joined row, so a
column present on both sides must be renamed upstream via a table's `fields:`. Requires at least
one table in `tables:`, enforced at load. Compiled into the `WHERE` clause of the joined `SELECT`
by `core/sql_compiler.py`, so it also applies to materialized views.

### YAML schema patterns — `keep_rank`

`keep_rank: {partition_by: [customer_id], order_by: [[order_date, desc]], tiebreak: [[order_id, asc]], k: 1}`
keeps the latest row per customer. Use `k: 2` for the penultimate row. Batch only,
after filters and added columns, before explicit projection or aggregation.

`calendar_period` binds a civil DATE to a pipeline-relative fiscal calendar after joins and before `where` (Plan 51.13 A).

### Nested partials (Plan 25)
A top-level `partials:` block (`{alias, path}` entries) runs nested YAML schemas as sub-transformations
and exposes each output under its `alias` (usable in `join`/`business_rules`) — a join can therefore depend
on a column produced by a business rule with no intermediate table. Child schemas inherit the parent's params,
resolve relative paths from the parent YAML dir, never write a final table, and are cycle-checked at load
(alias must be unique across `partials`/`tables`). Materialization is a **run-global** param, not YAML:
`run_from_yaml(..., params={..., "intermediate_mode": "inline|temp_view|table"})` (default `inline`).
`temp_view`/`table` name the artifact after the partial `alias` (sandbox-suffixed); the parent always keeps
using the DataFrame directly. `SparkBackend.register_temp_view` is the supported path.

### Streaming tables (Plan 27)
A table with `streaming: true` is read via `readStream`; the schema must declare a top-level
`materialization: streaming_table` block (strict bijection) — shorthand string or dict
`{type, trigger, checkpoint, write_mode, keys}`. Writes are incremental: `append` (default) or
CDC type 1 `upsert` (`foreachBatch` + `MERGE INTO` on `keys` — idempotent on replay). Load-time
guardrails reject every streaming incompatibility (one stream per schema, stream = join base,
`inner`/`left` only, sources `delta`/`text` only, no `dev_limit`/`qualify`/`drop_duplicates_on`/
loaders/JDBC sinks/partials children); `aggregation` rules are rejected at run start. Checkpoints:
`auto` → local `{warehouse}/_checkpoints/{schema+suffix}/{table}`, Databricks → requires the
`checkpoint_base` env param (fail-fast). `engine.full_refresh(layer, table)` purges checkpoint +
drops the table atomically. Compose flows with sub-layers (one streaming table + checkpoint per
stage), never with partials.

### Declarative aggregations (Plan 28)
A top-level `aggregate: {group_by, measures, having}` block replaces writing a Python `kind="aggregation"`
rule for an ordinary GROUP BY — usable in **any batch pipeline**, not only in materialized views. Measures
take `[source, target, func]` or `{source, target, func}`; functions live in `AGGREGATE_FUNCTIONS`
(`core/op_catalog.py`, single source of truth: `sum`, `avg`, `min`, `max`, `count`, `count_distinct`,
`sum_distinct`, `approx_count_distinct`, `stddev`, `variance`, `first`, `last` + aliases), and only `count`
accepts `source: "*"`. `having:` reuses the filter grammar and is validated at load against
`group_by ∪ measure targets`. Mutually exclusive with `select_final`/`keep_all_columns`, rejected on
streaming pipelines; `add_columns` runs **before** the aggregation so it can produce a group key.

### Materialized views (Plan 28)
`materialization: materialized_view` **short-circuits the DataFrame pipeline entirely** — no source is read.
The schema is compiled to SQL (`core/sql_compiler.py`) and issued as `CREATE [OR REPLACE] MATERIALIZED VIEW`
on a **Pro/Serverless SQL warehouse** via the Statement Execution API (`params.sql_warehouse_id`) — all-purpose
clusters and Databricks Connect refuse that DDL. No warehouse → fail-fast in job/prod **before compilation**,
otherwise the DDL is written to `{sql_output_dir}` (default `generated_sql/`) with a "NOT CREATED" warning and
the monitor is skipped. Local mode executes the compiled SELECT and writes a Delta table. Definition drift is
caught by a SHA-256 of the SELECT + definition options stored in `TBLPROPERTIES ('skifer.definition_hash')`:
absent → CREATE, same → REFRESH (skipped under `refresh: never`), different/unreadable → CREATE OR REPLACE.
Load-time refusals: Python `business_rules` (materialize upstream), `partials`, file sources, loaders,
`dev_limit`, JDBC sinks, `streaming: true`, `drop_duplicates_on`, `preprocess.qualify`, and `keep_all_columns`
with a join or >1 table. `run_process_and_split`/`run_union_sources_to_table` refuse MVs;
`engine.full_refresh(layer, table, materialization="materialized_view")` drops the view. SDK: `[databricks]` extra.

### Semantic projection from the pipeline (Plan 29, feature 0)
A pipeline declaring `data_product:` / `contract:` / `semantic:` is the deterministic source of its
semantic model — prepared in the same PR as the table, with no Spark and no LLM:
`OutputProjector` → `SemanticDraftBuilder` → `semantic_models/.drafts/<model>.yaml` →
`SemanticSynchronizer` → `--promote` → `semantic_models/<model>.yaml`.

**Drafts are pure functions of their input** (byte-for-byte reproducible), written atomically, and
marked `_generated_by` + `metadata` (source contract, version, `source_definition_hash`,
`generated_fields`, `grain`). The builder refuses to overwrite an unmarked file. It stays
conservative: dimensions only when declared or structurally safe; an unmappable type gets
`needs_curation` instead of being coerced to `string`; aggregates the pipeline supports but the
semantic layer does not (`stddev`, `variance`, `sum_distinct`, `approx_count_distinct`, `first`,
`last`) go to `metadata.unmapped_measures` rather than failing the draft.

`SemanticSynchronizer` is a **three-way merge against the last generation**, not a file diff.
**Any ambiguity produces a non-empty report and writes nothing** — a rename is suggested, never
auto-applied.

CLI exit codes are the CI contract — `0` current/valid/promoted, `1` technical or validation
failure, `2` drift, `3` conflict:
`skifer semantic sync PIPELINE --check|--write-draft|--promote` and
`skifer semantic validate PIPELINE MODEL`.
`skifer semantic validate --schema MODEL [MODEL ...]` runs JSON Schema per file then the full validator over all supplied models
(cross-file targets checked, duplicate keys refused, all warnings displayed; absent targets warn).
Do not supply `semantic_catalog.yaml`. Runs without a pipeline, Spark, LLM or network; install `[schema]`, exit `0` all valid / `1` otherwise.

`--check` never writes. `--promote` no-ops when the
curated model is current and refuses rather than writing when it would drop human-authored content.

`SemanticBuilder.build_from_projection()` treats LLM output as **untrusted input**: only
`description`/`synonyms` plus metrics bounded to `COUNT(*)` or a projected output are admitted;
everything else is dropped. Dimension and metric names must match `^[A-Za-z_][A-Za-z0-9_]*$` —
`QueryResolver` interpolates them straight into SQL as aliases, so a non-identifier name is an
injection vector. `SemanticValidator` enforces the same rule, covering the legacy `build()` path too.

Never make `SemanticEngine._load_catalog()` preload drafts — `.drafts/` stays invisible at startup.

### Certified publication & semantic certification gate (Plan 29)
**Opt-in via `data_product:`.** A schema declaring `data_product: {id, version}` routes `run_process_to_table()`
through `PublicationCoordinator` (`observability/publication.py`): stage into `_skifer_staging` → monitor
checks → persist check results → **promote** or **quarantine** (snapshot in `_skifer_quarantine`, offending
rows tagged `_violations`/`_run_id`/`_contract_version`). A schema **without** `data_product` keeps the legacy
write path byte-for-byte. The engine then requires both `certification_store=` and `monitor=` or it fails fast.
Explicit refusals: streaming, JDBC sinks, materialized views. Crash recovery: `coordinator.resume(run, definition)`.

**Registry.** `SqliteCertificationStore` (local) / `DeltaCertificationStore` (Databricks) in
`observability/certification_store.py`. Run events key on the **physical `target_fqn`**, not the logical
`data_product_id`. `Certification.checks_passed` derives from recorded critical check results. The persisted
`run_id` is the one minted by the pipeline (`run_process_to_table` / `run_from_yaml`) — **one end-to-end audit
identity**, minted on the business path and therefore identical whether or not tracing is on.

**Gate.** Configured per environment at the environment root (like `allow_raw_sql`):
`semantic_certification_policy: off|warn|enforce|supervised` (default `off`), plus optional
`semantic_certification_max_age: 24h` and `semantic_consumer_class`. `SemanticEngine.query()`/`create_view()`
and `GenBIAgent` run a **double gate** — preflight before compiling (no SQL generated on a known DENY) and a
recheck before executing. Decisions: `ALLOW`/`WARN`/`DENY`/`REQUIRE_HUMAN`; reasons: `MISSING`, `FAILED_CHECK`,
`EXPIRED`, `OVERRIDDEN`. The policy itself lives in `semantic/access_policy.py` as a **pure function** —
keep it dependency-free. **Fail-closed everywhere**: missing store, unresolved dependency, naive datetime →
refuse, never a silent ALLOW. Break-glass `CertificationOverride` requires the `certification_override` scope
in `ConsumerContext.scopes`, `actor == consumer_id`, and a tz-aware `expires_at` within 4h; serving never
populates `scopes` from client params.

### Semantic domain graph & joins (Plan 29, feature 6)
A model may declare `grain:`, `entities:` and `relationships:` (see `docs/yaml_spec.md`). A legacy
single-table model without them stays valid and produces **the same SQL as before**.

`SemanticPlanner` (`semantic/planner.py`) resolves **names** into a join path **before any SQL
exists** — the LLM never emits a join condition, an alias or a date bound. A name found in the root
model resolves there (strict backwards compatibility); a name found in several non-root models must be
qualified `model.name`. Aliases are positional, hence stable across runs and hash seeds. Explicit
refusals: no path; several minimal paths (both are named, never arbitrated); `many_to_many` and
`unknown` — **each with its own cause**, so a declared `many_to_many` is not reported as undeclared.

**Grain safety (fanout).** A relationship duplicates the rows of whichever side it is crossed *from*
when that side is the "one" side — this depends on the **direction of travel**, not on the declared
cardinality alone. The planner walks outward from the model owning the metric and refuses the first
edge that fans: a metric upstream of a `one_to_many` (mandated message `Unsafe fanout: metric grain
'order' crosses one_to_many relationship 'order_lines'.`), a metric reached **beyond** a fanout, and a
metric on the one-side of a `many_to_one`. Still allowed: a metric owned by the direct many-side
(computed at its own grain) and any query with no metric at all.

**Additivity.** `additive` (default, legacy behaviour) · `semi_additive` (requires
`non_additive_dimensions`, each pinned by `group_by` or an `eq` filter) · `non_additive` (refused as
soon as the plan contains a join).

**Versioned calendars.** A fiscal quarter resolves from a **declared definition**, never from Python
and never from the LLM, which only emits a period *name*. `calendars/<key>.yaml` carries
`key`/`version`/`periods` with ISO bounds; a model opts in with `calendar: <key>`. Loaded lazily and
cached — no calendar is opened at startup. `period` combined with `date_from`/`date_to` is refused as
ambiguous; unknown period, model without a calendar, and `period` without a planner are explicit
errors. Every date bound must parse as `YYYY-MM-DD` before reaching the SQL.

Filter values are literals, not SQL: strings are injection-checked, numbers and booleans render as-is,
and any other type — including a list or mapping smuggled in as a scalar — is refused by name.

### Certified control totals (Plan 51.16)

DuckDB and Spark quarantine a certified publication if an entity declared in
`contract.completeness` is absent. `skifer certification totals DATASET` requires
`control_totals:read`, granted to the local operator. `skifer certification verify
DATASET --observed FILE.json` requires `contracts:read` and compares observations
to the last promotion. It returns only the dataset, certification timestamp and
`complete` or `partial`. Exit codes are 0 (totals or complete), 3 (partial),
1 (error) and 2 (usage).

### Semantic evidence (Plan 29, feature 4)
`query()` still returns a DataFrame; `query_with_evidence()` returns `SemanticResult`
(DataFrame + `SemanticEvidence`). **One execution source**: `query()` delegates — two parallel paths
would drift, and this is the layer where a gap between what runs and what is attested is unacceptable.

Evidence is **standalone** (no DataFrame, no live Spark handle, readable after the session) and
serialized through a **field-by-field allowlist**, never `asdict`: a field added later stays out until
deliberately admitted. It carries a `sha256:v1:` hash of the SQL *actually executed*, metric definition
hashes, source columns from a lineage subgraph restricted to the selected members (with an explicit
`lineage_status`), a frozen per-dataset certification snapshot, the policy decision, and execution
status/duration (duration on a **monotonic** clock, never a wall-clock subtraction).

**SQL normalization before hashing** collapses whitespace **outside string literals only**. A blanket
`\s+` would give `x = 'a  b'` and `x = 'a b'` the same hash — two different queries attested as one.

**Fail-closed disclosure.** `EvidencePolicy` is a pure object governing `include_sql` /
`include_filter_values`, both off by default. Requesting withheld SQL raises `EvidenceRedactionError`
rather than returning `None`, which a consumer cannot tell apart from "there was no SQL". On failure,
`SemanticExecutionError` carries partial evidence marked `execution_status="failed"` holding only the
error's **class name** — never the backend message, which routinely quotes offending data values.

**Provenance line** (exactly one, serving included): every dataset named, weakest link winning on each
axis — one uncertified source flips it away from "certifié", the date shown is the oldest certification
and the freshness the stalest, a non-ALLOW decision is stated. The text channel is not an escape hatch
from redaction.

**Serving**: the answer text goes in the Responses `output`; the evidence goes in
`custom_outputs["skifer"]`, versioned. Verified through real MLflow by
`tests/test_serving_mlflow_roundtrip.py` (CI job `serving`).

**Multi-model certification coverage.** The preflight only sees the root model — the join path does not
exist yet — so the **recheck evaluates every dataset in the compiled plan**. Without it, a multi-model
query obtained an ALLOW decided on the root table alone and read the joined datasets uncertified.
`off` mode resolves no dependencies at all.

### Runtime tracing (Plan 29, feature 5)
Off by default, **no mandatory dependency**. The core never imports `mlflow` or `opentelemetry` at
module level; adapters import them lazily, and both `observability/tracing.py` and
`tracing_exporters.py` import cleanly where neither is installed (proven via `sys.modules`). Optional
extra: `pip install -e ".[tracing]"`. Config lives under `observability.tracing`
(`exporter: none|otlp|mlflow|dual`, `required`, `capture_prompts`, `capture_sql`, `user_identity`,
`trace_location`).

**The rule above all others: business behaviour never depends on tracing.** An exporter failing at
init, span open, attribute set or close changes no return value, no persisted data and no exception —
it logs once, rate-limited. `required: true` is the only exception and is not the default.
**Never duplicate a business flow on tracing state**: that is precisely what made slice 5.2 derive the
persisted `run_id` from the trace context and fail an otherwise valid publication.

`NoOpTracer` (default, allocation-free) and `InMemoryTracer` (tests) implement the `Tracer`/`Span`
Protocols. The active span lives in a `ContextVar`, never a global — isolation proven across threads
and async tasks. `trace_id` always comes from the parent; correlation ids take the innermost context
explicitly set. A span is never parented to one that has already ended.

**Redaction.** `TraceAttributePolicy` allowlists attribute keys and bounds count (32), value length
(256) and events (64) per span. Everything else is dropped — `question`, `prompt`, `sql_text`, filter
values — and a rejection records the key and type, never the value. The policy applies on **every**
path leaving the process, `set_attribute` and the OTLP/MLflow adapters included: redaction that held
only in tests would keep the canaries green while production leaked. Errors record the exception's
**class name** only.

Span names come from a fixed taxonomy, never built from a variable (cardinality). Durations use a
monotonic clock. No Spark `count()` is ever triggered to fill an attribute.

**Identity.** `omit` by default; `hmac` reads `SKIFER_TRACING_HMAC_SECRET`, never `config.yaml`.
**With `hmac` and no secret the identity is omitted, not hashed** — an unkeyed digest of an email or
employee id is reversible by anyone who can guess the input.

**Unity Catalog.** `trace_location` must pre-exist; the exporter never creates it, and fails with an
actionable message when it is missing. Under `dual`, one exporter failing does not stop the other.

## Read-only MCP exposure (Plan 29 — feature 7)

An external agent discovers and queries **only** the governed layer. Optional extra:
`pip install -e ".[mcp]"` (official `mcp>=2.1,<3` SDK); the core imports without it.

```text
MCP transport (stdio/http) -> auth.py -> RequestContext
        v thin handlers, no direct engine access
  AgentReadyDataService   <- THE security boundary
        v scopes, budgets, certification gate, evidence
  SemanticEngine.query_with_evidence / catalog / lineage
```

**`AgentReadyDataService` (`agentic/data_service.py`) is the boundary**, testable without a transport.
Fail-closed scopes through `require_scope`: `models:read`, `contracts:read`, `lineage:read`,
`query:execute`. DTOs are built by **field-by-field allowlist** — never a raw YAML dict, never
`asdict`. `ServiceLimits` carries **hard** ceilings (100/page, 1000 rows, 50 filters, 1024-character
values); exceeding one is an explicit error, **never a silent clamp**. The pagination cursor is
opaque and validated; a stale one is refused, never reinterpreted as "start over". `query()` never
returns a DataFrame, and **no client scope reaches `ConsumerContext`** (the allowlist is empty), so
`certification_override` cannot cross the MCP boundary.

**Resources** (`mcp/resources.py`): `skifer://semantic/catalog`, `.../semantic/models/{key}`,
`.../contracts/{id}/{version}`, `.../certification/{dataset}`, `.../lineage/{dataset}/{column}`.
**Discovery is scope-filtered** — advertising an endpoint and the scope that opens it is
reconnaissance. URIs are parsed strictly: percent-decoding happens **before** validation, and `..`,
`/` and `\` are refused in a decoded segment. A deterministic ETag rides in the metadata.

**Tool** (`mcp/tools.py`): `query_semantic_model` only, with a **closed** JSON Schema
(`additionalProperties: false` at every level, closed operator enum). `mode`/`view_name` are
**absent** from the schema, not merely rejected. Enforcement is **server-side**
(`set(arguments) - allowed`), never the read-only annotation, which a client may ignore. The
advertised schema derives from the instance's limits, so it never promises more than the service
grants.

**Auth** (`mcp/auth.py`): stdio uses **static** identity and scopes from local config, ignoring
whatever the request claims. HTTP validates a bearer through an **injected verifier** — no token is
minted or signed here, and this is not an Authorization Server. Audience, issuer, resource and expiry
are all checked; expiry has **no leeway** and is timezone-aware UTC. Credentials are **per request**,
never in a singleton: isolation is proven under concurrency. No verifier detail crosses the boundary.
Trace identity is `omit` by default; `hmac` **with no secret omits** rather than hashing unkeyed.

**CLI**: `skifer mcp serve --transport stdio|http --config <file>`. A **non-loopback bind is a
startup error**, not a warning, and HTTP demands a complete auth configuration. Health is a frozen
constant with no business data. No secret appears in startup logs or configuration errors, YAML
parser diagnostics included.

### RuleRegistry pattern
```python
@RuleRegistry.register_rule()
def flag_high_value(df):
    return {"is_high_value": F.when(F.col("amount") >= 1000, 1).otherwise(0)}
```
Rules must be imported before calling any `engine.run_*` method.

### Strict authoring governance
Authoring is strict by default: absent or boolean `allow_raw_sql: false` rejects `expr:`, the
`sql` filter operator, legacy custom SQL checks, loader `filter_expr`, and free-text MV schedules
before any namespace, sandbox clone, read, staging write, table write, or DDL. Only boolean
`allow_raw_sql: true` on the operator-controlled environment restores legacy syntax, with one
warning per affected run; it grants no connector capability. Inventory with `skifer lint [--json]`
and follow `docs/strict_authoring.md`.

### SemanticEngine: catalog-first, lazy loading
Only `semantic_catalog.yaml` loads at startup. Individual model YAMLs load on-demand and cache. **Never pre-load all models.**

On model access, `_get_model` checks the sibling `<stem>.extend.yaml` for project-owned
foreign entities and relationships. Validate the delivered Atlas document with `checked_entry`
before merging. Extension edits invalidate the model cache and domain graph. Certification
and source evidence use the published table contract. See [model extensions](docs/yaml_spec.md#project-owned-model-extensions).

### QueryResolver: zero LLM SQL
`QueryResolver` builds SQL exclusively from names defined in semantic YAML models. Unknown names raise `SemanticQueryError` with Levenshtein suggestions. Never generate raw SQL directly.

### Smart Sandbox
In interactive (non-prod, non-job) mode, source tables auto-resolve to `schema_XXXX.table`. Missing tables are cloned transparently. Cache file `.skifer_user` must be in `.gitignore`.

### Environment default params
An environment in `config.yaml` may declare an optional `params:` mapping; these merge into `engine.default_params`, so minimal notebooks resolve `{{ key }}` placeholders without hardcoding storage paths. Priority: explicit `run_from_yaml(params=…)` > config environment `params` > built-in `catalog`/`env` (built-ins win on collision). Non-mapping `params:` fails fast. Environment matching is case-insensitive via `ExecutionContext.env_config()`.

### Databricks Deployment (serving/)
`SkiferResponsesAgent` (`serving/responses_agent.py`) wraps `AgenticHub` as an `mlflow.pyfunc.ResponsesAgent` (Plan 41); the decisions live in the MLflow-free `serving/_agent_core.py`:
- **`load_context()`** — called once at pod startup: builds `SkiferEngine` (Spark through Databricks Connect serverless), the certification store for the environment, the LLM provider and `AgenticHub`. MLflow also calls it, then `predict()`, while logging, and pickles the instance afterwards: `__getstate__` drops the hub.
- **`predict(request)`** — takes the last `user` item of `input`, calls `hub.ask()`, returns the text in `output` and the evidence in `custom_outputs["skifer"]`. `custom_inputs` may declare `consumer_id`/`user_id`/`trace_id`; `scopes` are never read.
- **Deploy**: `log_agent(config, models_dir, llm_endpoint, registered_model_name=…)` (`serving/deploy.py`) logs artifacts, `model_config`, resources and pinned requirements; `scripts/deploy_to_databricks.py` wraps it. Runbook, Genie space and supervisor: `docs/databricks_supervisor.md`.
- **LLM provider**: `DatabricksProvider` in `llm_provider.py` — OpenAI-compatible client pointing at `{DATABRICKS_HOST}/serving-endpoints`. No default model: `model=` or `DATABRICKS_LLM_MODEL` is required.
- **Certification store**: `default_certification_store(engine)` — SQLite locally, Delta in `<catalog>._skifer_certification` on Databricks. `uc_certification_tags: true` tags each promoted table in Unity Catalog (best-effort).
- **Install**: `pip install skifer-databricks` installs the SQL DB-API driver and language core. Use `skifer-databricks[services]` for workspace and UC helpers. `pip install "skifer-databricks[serving]"` includes services and adds MLflow, OpenAI, Databricks Connect and bare `skifer-engine`; never combine it with `skifer-engine[spark]`.

### Metric views for Genie (Plan 42)

`semantic/metric_views.py` translates one semantic model into a Unity Catalog metric view
(`CREATE VIEW ... WITH METRICS LANGUAGE YAML`) — pure, no Spark. A measure's SQL comes from
`QueryResolver.aggregate_expression()`, the same function a live query uses, so a metric view and a
`SemanticQuery` can never compute a different number under the same name. Rejected explicitly
(`MetricViewTranslationError`): models with `relationships` (mono-table only in v1), a
`semi_additive` metric (its meaning depends on pinned dimensions a metric view's `GROUP BY` doesn't
respect), and any unsafe identifier.

`SemanticEngine.publish_metric_views(model_keys=None, consumer_context=None, dry_run=False)`
publishes the catalog (or a subset) with the same per-model certification gate as `create_view()`:
a decertified model is not published and its existing view is dropped, rather than left serving a
stale definition. Target schema: `semantic_metric_views_schema` in `config.yaml` (default
`semantic`, sandbox-suffixed in interactive mode — same shape as `semantic_views_schema`).
`skifer semantic metric-views --catalog <c> [--schema] [--model KEY]` prints the DDL without Spark
or the gate, for review; exit `1` if any model is refused. Runbook: `docs/genie_metric_views.md`.

### Project analyzer (`skifer analyze`) — Plan 43

Turns existing SQL (scripts, Databricks/Jupyter notebooks, `system.query.history`) into first-draft
Skifer pipeline YAML, shared rule stubs and partials/intermediate-table splits — deterministic
first: every structural decision comes from `sqlglot`-parsing the statement against the closed
`op_catalog.py` vocabulary and is proven by a round-trip oracle (`compile_select` back to SQL,
compared to the source), never guessed. Optional extras: `[analyzer]` (`sqlglot`), `[databricks]`
(query history).

```bash
skifer analyze "legacy/*.sql" --inventory              # raw AST node-type counts
skifer analyze "legacy/*.sql" --dry-run [--split]       # map + round-trip-verify; writes nothing
skifer analyze "legacy/*.sql" --emit --out DIR [--enrich]  # write validated drafts + rule stubs
skifer analyze parity DRAFT.yaml --against FQN --target-layer LAYER   # disposable-table vs. legacy
skifer analyze history --warehouse-id ID --days N [--schema CAT.SCHEMA]  # system.query.history
```

Three front-ends feed the same pipeline: a `.sql` file, a Databricks `.py` export or `.ipynb`
notebook (`%sql`/`%%sql` magic cells and a literal `spark.sql(...)` call via the `ast` module — an
f-string or non-literal argument is a named, never-interpolated residue), and `system.query.history`
fetched via the Databricks SDK's Statement Execution API (never selecting an author/user column or
reading result data, deduplicated by content fingerprint). `--emit` finds recurring expressions
across the corpus and promotes them to shared `RuleRegistry` rule stubs; a file without the
`project_analyzer` managed-file marker is never overwritten. `--enrich` (needs a configured LLM
provider) adds human-readable names and descriptions only — never structure, the same
allowlist-rejection discipline as `SemanticBuilder.build_from_projection()`. `analyze parity` runs a
draft into a disposable table and compares it to the legacy table it is meant to replace. A
construct this package cannot safely translate is always a named residue in the report, never a
silent drop or a guess.

### Metric candidates (Plan 44)
A question no semantic model covers can get an answer flagged **non certifiée**
(`candidate_fallback: off|shadow|on` per environment; `off`, the default, leaves GenBI unchanged
byte for byte). `MetricCandidateAgent` has the LLM propose a `schema_dict` in the pipeline grammar
— **never executed SQL** —, validates it against the knowledge index and the domain graph,
compiles it with `compile_select`, bounds execution and keeps the metric as a **candidate**
(filter values parameterized in the fingerprint: same need, same candidate). A policy refusal
never triggers the fallback. `skifer candidates validate` judges coherence, frequency (requesters
counted by HMAC pseudonym; no secret, no count) and stability; level 1 = view + metric view in
`<schema>_candidates`, tag `certification = CANDIDATE`; level 2 = `O_EXCL` drafts under `.drafts/`
for a human PR, certified by `semantic sync --promote` (a `certified` event). All arbitration
logic is in `CandidateService`; the CLI and the notebook only call it. Drift is observation only.
D7: `knowledge_search_mode: null` → `hybrid` when `knowledge_embedding_model` is set, `bm25`
otherwise. See `docs/metric_candidates.md`.

### Tests
- `tests/parity/` executes 24 cases through Spark DataFrame, Spark SQL and DuckDB SQL, plus 8 divergence pins; every DuckDB promotion requires a passing case, with any condition matching the matrix reason verbatim.
- LLM calls are always mocked; no live cluster, API key or network is needed.
- Spark is **not** mocked everywhere: 246 tests run a real local Delta session (the `spark`
  fixture in `tests/conftest.py`, plus the examples), the rest use doubles. A test that
  builds a `F.col(...)` needs the fixture even when it only asserts a raised error.
- One test file per module: `tests/test_<module>.py`.
- Fakes live in `tests/fakes/`.
- `examples/` is a deliverable: `tests/test_examples.py` runs every `run.py` in a
  subprocess. Changing behaviour an example shows means updating the example.

## Supervised adaptive Gold (Plan 29 — feature 8)

Real usage feeds **proposals**; nothing is deployed. The engine never edits `schemas/`, never calls
`engine.run_*`, never creates a materialized view, and never runs Git.

```text
SemanticEvidence -> UsageEventStore -> PatternAggregator -> RecommendationEngine
                                                                  v
                                              OptimizationProposal (evidence + rule + version)
                                                                  v ProposalGenerator
                        .skifer_proposals/<id>/{pipeline.yaml, draft, proposal.json}
                                                                  v adaptive accept
                                          human-owned schema -> PR -> deployment
                                                                  v adaptive evaluate
                                          improved | regressed | inconclusive
```

**No sensitive data in events.** `usage_event_from_evidence()` never copies the evidence: it
serializes it only to validate the allowlist, then rebuilds field by field. Filter shapes are
`column:operator`, never with a value. Fingerprint versioned (`sha256:v1:`) and insensitive to
non-semantic ordering.

**Deterministic aggregation.** Strict partition by environment, consumer class and model definition
hash; `failed` counted apart from succeeded; clock injected and mandatory; iteration over sorted
keys, so results are stable under any `PYTHONHASHSEED`.

**Explainable rules, never a model.** Static versioned registry (`frequent_aggregate`,
`repeated_join_path`, `missing_dimension`, `unused_generated_asset`) — no arbitrary plugins, no ML in
v1. Every reason names the threshold, the observed value and the verdict; a rule that does not
conclude emits a `RecommendationRefusal` with its contraindications. Fanout safety is **shared** with
`SemanticPlanner` via `find_unsafe_fanout()`, not reimplemented.

**Artifacts validated before display.** `ProposalGenerator` stages, runs `load_schema` **and**
`SemanticValidator`, then publishes: a visible proposal is one that loads. `proposal_id` is
content-derived (`proposal:v1:<sha256>`); artifact paths are recorded **relative** to the proposals
root — an absolute path pins the artifact to one checkout and leaks the local username.

**Human decision.** `skifer adaptive list|show|diff|accept|reject|evaluate`. `accept` refuses to
overwrite an existing output at **syscall level** (`os.O_CREAT | os.O_EXCL`, no check-then-write
race), revalidates source hashes (drift -> `stale`, not acceptable), and records `delivery.json`.

**Outcome evaluation.** Before/after windows on the partition recovered from the proposal's own
evidence events, never guessed; half-open windows, so no event is counted twice. Below the minimum
thresholds -> `inconclusive` naming the window and threshold; evidence purged -> `inconclusive:
evidence_unavailable`, not an exception. A regression on **either** axis (duration percentile, failure
rate) outweighs an improvement on the other. A zero baseline is compared against zero directly — the
multiplicative formula called two identical 0 ms windows regressed, i.e. exactly the queries an
optimization made too fast to measure. **A regression yields a human review recommendation and
nothing else**: no rollback, no drop, no subprocess, asserted at source level.

Exit codes: `0` success · `1` technical error · `2` usage · `3` stale · `4` state conflict or existing
output · `5` measured regression.

## Governed capabilities / write-back (Plan 29 — feature 9)

A capability lets an agent trigger an action on an **external** system: the only non-read-only
surface. The LLM picks a `capability_id` and fills a closed input schema; it never decides policy,
preconditions, approval, credentials or idempotency.

```text
lazy catalog -> CapabilityRegistry -> PreconditionEvaluator -> AutonomyStateMachine
                                                            -> CredentialBroker (injected, JIT)
                                                            -> GovernedExecutor -> append-only history
```

**The document can never name Python.** `executor` and every precondition `rule` are plain lowercase
names resolved against an explicit in-process registry; anything resembling an import path is
refused, and the modules contain no importlib/eval/dynamic lookup — asserted at source level.

**Closed, bounded input schema.** `additionalProperties: false` everywhere, mandatory maxLength /
maxItems / minimum / maximum, and refusal of `$ref`/`allOf`/`anyOf`/`oneOf`/`not`/`patternProperties`.
Depth is bounded (8): a document that crashes the validator is a document that was never validated.

**Fail-closed decisions.** A rule returns a typed `PreconditionOutcome` whose `reason_code` is a
closed identifier, so a sentence or a model answer cannot become a decision — it becomes UNKNOWN. A
raising rule becomes UNKNOWN with the class name only. **UNKNOWN never becomes ALLOW.** The state
hash is computed by the evaluator, never by the rule: the attestation cannot be forged by what it
attests. Preconditions are re-evaluated immediately before execution.

**Autonomy resolves to the stricter side** of the declared `approval` and the environment's
`capability_autonomy` (`shadow` default); `irreversible` never reaches `guarded`. Shadow executes
nothing, takes no credential, and calls only executors that declared dry-run support at registration.

**An approval binds one exact request**: actor, reason, an enforced 4-hour ceiling, plus the request
and precondition hashes. One changed argument character invalidates it. The precondition hash covers
rules, verdicts and observed state but **never wall-clock time** — hashing time made every approval
impossible to validate, and a fixed test clock hid it.

**Credentials**: the provider is injected — Skifer mints/signs/renews nothing and is not an
authorization server. Least scopes, TTL above the ceiling **refused rather than clamped**, and the
provider's own answer verified (extra scopes, different subject or longer life are refused). The
secret is reachable only via `reveal()`; repr/str/logging/json redact it and pickling raises.

**Idempotent execution.** Identity = hash(version, normalized input, subject). The journal is
consulted first, the pre-call EXECUTING event is written **before** the external call — the only
thing making a lost response recoverable — and a duplicate replays the recorded outcome. A lost
response is never retried blindly. Compensation is a first-class audited run, never a rollback; a
failed compensation stays COMPENSATING. A credential echoed back by an executor is redacted from the
stored outcome and the returned result identically, so a replay stays byte-for-byte identical.

**Over MCP an agent cannot approve itself.** Discovery is scope- and mode-filtered; an invisible tool
returns the SAME error as an unknown one. `approval`, `subject`, `mode`, `scopes`, `lease` are absent
from the schema, not merely rejected. No tool grants an approval. Annotations are advisory;
enforcement is server-side. Envelope status: proposed | pending | executed | refused, reason CODES only.

**Harness**: replays an adversarial dataset against the real components and reports decision
precision, escalation rate and duplicate side effects — counted from the external system's own call
log, never from what the framework believes it did.

## Governed local application layer (Plan 31 — features 1–7)

`services/` is the transport-neutral application boundary. Project, rule, governance, quality,
semantic, agent, and execution operations receive a `RequestContext` and require an exact scope from
`NAMED_SCOPES`. `LocalIdentity` derives its subject locally and uses a static authority set; request
payloads cannot grant scopes and `certification_override` is excluded. DTOs are serialized field by
field. The `DatasetRecord` registry has SQLite and Delta stores; `skifer index`, `lineage`, and
`dictionary` provide Spark-free cross-pipeline upstream/downstream/impact metadata. Publication
metadata and incident hooks are **non-blocking**.

Pipeline governance uses the ordered `public|internal|confidential|restricted|pii` taxonomy with
lineage propagation, structured owners (`team`, `steward`, `domain`, `contact`), and contract
`status`, `reviewers`, effective dates, `sla`, and `security`. Canonicalization v2 hashes `sla` and
`security`, but excludes status, reviewers, and effective dates. ODCS 3.1 import and
`diff_contracts()` breaking-change detection are implemented. Quarantine opens critical incidents;
recovery resolves them; routing includes the dataset owner and downstream owners. Alert payloads
for incidents contain no data values. Filter values named in `EvidencePolicy.sensitive_columns`
(the `pii`/`restricted` surface) remain redacted even when ordinary values are disclosed.

`ExecutionService` keeps one lazy session and **one active job per project**; `job_id == run_id`, and
`ResultView` is bounded and JSON-native. The optional `[api]` FastAPI surface maps routes 1:1 to
services on loopback. Every business route declares one named scope, and `api/routes/` must never
import the engine. CLI surfaces: `skifer api serve|openapi`, incident management, and the Spark-free
`skifer audit` coverage report.

**Active plans:**

| Plan | Branch | Status |
|---|---|---|
| [Library development scenario (Plan 31)](docs/roadmap/31_lib_development_scenario.md) | `feat/plan31-f6-api`, stacked on f1..f5/f7 | **Implemented.** All 7 features are complete. |
| [Governance wiring: alert routing and strict classification (Plan 35)](docs/roadmap/35_governance_wiring_plan.md) | merged via PR #2 | Implemented (35.0–35.5) |
| [OpenLineage emitter (Plan 36)](docs/roadmap/36_openlineage_emitter_plan.md) | merged via PR #3 | Implemented (36.0–36.4) |
| [Best-effort hardening and parameter injection (Plan 37)](docs/roadmap/37_best_effort_hardening_plan.md) | `fix/plan37-best-effort-hardening` (PR #4) | Implemented (37.0–37.4) |
| [Tracker lineage: aggregates, join keys, intermediates (Plan 38)](docs/roadmap/38_tracker_lineage_plan.md) | `feat/plan38-tracker-lineage` | Plan finalised, not started |
| [Skifer behind a Genie supervisor (Plan 41)](docs/roadmap/41_genie_supervisor_plan.md) | `feat/plan41-genie-supervisor` | Implemented (41.1–41.8); 41.9 is manual validation on a workspace |
| [Semantic layer as metric views for Genie (Plan 42)](docs/roadmap/42_metric_views_plan.md) | `feat/plan42-metric-views` | Implemented (42.0–42.5); 42.6 (demo_sts switching over) is out of this repo, and `publish_metric_views` itself is not yet verified live on a workspace |
| [Project analyzer: from existing SQL to Skifer pipelines (Plan 43)](docs/roadmap/43_project_analyzer_plan.md) | `feat/plan43-project-analyzer` | **Implemented — 43.0 through 43.8 are all done.** Synthetic corpus + parser + inventory (43.0), post-join `where:`/`where_groups:` (43.1), deterministic SQL → schema_dict mapper + round-trip oracle via `compile_select` + report + `skifer analyze --dry-run` (43.2), dependency DAG + CTE/subquery splitting into partials/intermediate tables/inline + `skifer analyze --dry-run --split` (43.3), structural fingerprints + recurring-pattern detection (shared rules, never-arbitrated divergences, never-silent below-threshold) + validated draft/stub emission + `skifer analyze --emit [--out] [--min-occurrences] [--min-scripts] [--strict]` (43.4), data-level parity run `ParityRunner`/`compare_tables` (a disposable table, never the draft's real target or the legacy table) + `skifer analyze parity <draft.yaml> --against <fqn> --target-layer <layer> [--key col,…]` (43.5 — `--target-layer` added beyond the plan's own sketch, required by `run_process_to_table`): 7/8 corpus statements resolve (05 and 07 fixed by splitting), the 8th (`LAG()`) stays honestly blocked; on the same corpus `--emit` promotes `country` to a shared rule, finds the `net_margin` divergence, and writes 7 drafts + 1 stub. 43.5's two Spark-fixture tests, initially verified by inspection only (no local JRE), have since actually run (local JRE installed): inspection had missed a misplaced `filter:` in a test fixture (fixed — no defect in `ParityRunner`/`compare_tables` itself), full suite now green with Spark. Optional constrained LLM enrichment (43.6): `--enrich` on `--emit` proposes rule names/docstrings, draft descriptions and fingerprint groupings via closed JSON (per-call key allowlist, a proposed rule name purely advisory, never used to rename anything) — additive to the JSON report only, a silent no-op without a configured provider; a curated-rule-body proposal for a `needs_curation` fragment is a stated scope cut (no safely isolable fragment without mapper-level work). Notebook front-ends (43.7, first sub-point): `skifer analyze` also reads a Databricks `.py` export (`# MAGIC %sql` cells plus a literal `spark.sql(...)` call scanned via `ast`) and a `.ipynb` (`%%sql` plus `spark.sql(...)`), each statement keeping its file/cell/line origin (`::cell:N` for an ipynb, the same suffix convention 43.3 uses); an f-string or non-literal argument is a named `ExtractionResidue`, never interpolated. Query-history front-end (43.7, second sub-point): `skifer analyze history --warehouse-id ID --days N` reads `system.query.history` via the Databricks SDK's Statement Execution API, never selects an author/result column, dedupes by content fingerprint. Docs (43.8): `docs/project_analyzer.md` (a full guided walkthrough against example 24), an `mkdocs.yml` nav entry, and the `analyzer/` package tree plus a prose section in `CLAUDE.md`/`AGENTS.md`. **Plan closed.** |
| [Metric candidates: answer outside the semantic layer, then certify (Plan 44)](docs/roadmap/44_metric_candidates_plan.md) | merged via PR #55 (plan), then #33, #35, #36, #39, #41, #43, #44, #45, #46, #47, #53 (S00–S10) — `b4b3fe0` | **Implemented** (S00–S10). R1 lifted live; D7 decided on 29 October 2026 (hybrid e5-small when a model is configured, BM25 otherwise). Example `examples/25_metric_candidates/`, page `docs/metric_candidates.md`. |
| [Skifer multi-platform: SQL-first core, connectors, split (Plan 46)](docs/roadmap/46_multi_platform_plan.md) | `feat/plan46-multi-platform` (plan), `feat/plan46-46.0-foundations` | **Implemented (46.0–46.7).** Deviations: 46.6 was delivered without a real Snowflake integration run; the remainder of the wheel split continues in Plan 47. |
| [Wheel boundaries, shared connector contract, compiler hardening (Plan 47)](docs/roadmap/47_wheel_boundaries_plan.md) | PRs [#60](https://github.com/morzu117/skifer/pull/60), [#61](https://github.com/morzu117/skifer/pull/61), [#62](https://github.com/morzu117/skifer/pull/62), then `feat/plan47-d-docs` | **Implemented (47.0–47.21).** Compiler hardening, shared connector contract/orchestration/conformance kit v1, role/platform wheel boundaries, then synchronized documentation. Connectors: `skifer-duckdb` PR #1 and `skifer-snowflake` PR #1. |
| [Skifer on Microsoft Fabric: T-SQL target, `skifer-fabric` connector, engine on Lakehouse (Plan 48)](docs/roadmap/48_fabric_plan.md) | `feat/plan48-a-core-tsql` (lot A), `feat/plan48-b-connector` (local lot B) | **Lot A implemented; lot B implemented offline in the local `skifer-fabric` repository, not pushed and not published.** Lots C and D remain blocked on Fabric access; no real Warehouse has been executed and D4 blocks publication until 48.9. |
| [Platform-agnostic Skifer: same contract for Databricks, neutral composition, portable governance (Plan 49)](docs/roadmap/49_platform_agnostic_plan.md) | `feat/plan49-m3` | Implemented 49.0–49.12. M0 fixes implemented, M1 warehouse qualification (open PR #75), M2 operator binding and CLI (open PR #76), M3 certified publication and documentation on `feat/plan49-m3`. DuckDB pilot 49.11 is in `skifer-duckdb` on the pushed branch `feat/plan49-49.11-certified`, pending PR. |
| [Authoring a Skifer project: strict no-SQL, single entry point, kit for AI and humans (Plan 50)](docs/roadmap/50_authoring_kit_plan.md) | `docs/plan50-usage-kit` (plan, stacked on Plan 49) | **Proposed on 4 December 2026; decisions D1 – D7 arbitrated on 4 and 5 December — plan closed, no code written; first point: 50.1.** Framing settled: strict no-SQL by default in the library, semantic `sql:` untouched, no new target. 12 points in four milestones: J1 corrected first public example and agent baseline; J2 centralised language policy, declarative `custom_checks[].violations` check, static rule check, `skifer lint`, then the default flip; J3 `open_project()` / `run_from_yaml()` / `preview()` on the 49.7 binding, the platform being named by an uncommitted `SKIFER_PROVIDER` variable and a `providers:` block in `config.yaml`; J4 `skifer guide`, `skifer init` and a Claude Code + Codex campaign. J1 and J2 depend on no Plan 49 point. Drafted as a Claude + Codex `gpt-6.2-astra` pair. |
| [Atlas ↔ Skifer link: export contract, meaning protected by the engine, certification bound to the definition (Plan 51)](docs/roadmap/51_atlas_liaison_plan.md) | `docs/plan51-atlas-liaison` | **Proposed on 9 December 2026, reviewed by the lab (PASS), decisions D1 – D9 settled (recommendations kept).** No code yet; implementation by a separate chain. |

## Key files
| File | Purpose |
|---|---|
| `config.yaml` | Runtime env config (catalog names, env priority, sandbox, default `params`) |
| `semantic_catalog.yaml` | Index of semantic models (auto-updated by SemanticBuilder) |
| `CHANGELOG.md` | Always update `[Unreleased]` section after every change |
| `docs/roadmap/*_plan.md` | Development plans — source of truth before implementing |
| `.skifer_user` | Auto-generated user suffix cache — add to `.gitignore` |

## Multi-agent workflow — your role (Codex = Dev / Build)

This repo uses a 3-agent workflow (see `docs/roadmap/20_multi_agent_workflow_plan.md`):
**Claude** = architecture/plan & triage · **you (Codex)** = development · **Antigravity** (`agy`, sur compte Google) = review.
Agents do not call each other — they coordinate through shared context: **aid memory** + git +
the plan doc. The supervisor triggers each phase transition manually.

**Current product focus.** The product is Spark/Databricks-only (Plan 26): Databricks Lakehouse in
production, Databricks Connect or local PySpark/Delta in development. Do not reintroduce non-Spark
backends unless the user explicitly reopens that direction.

**aid (shared memory and code index).** Phase pages and cross-project lessons live in the
local `aid` daemon, under the `skifer/` namespace; the code index is CodeGraph. Without MCP,
use the CLIs instead of plain grep:
- `aid mem search "<terms>" --scope skifer` — decisions, past attempts, lessons
- `codegraph explore "<question or symbol names>"` — what the code does, who calls what
Read `skifer/plan/<task>` (`aid mem get skifer/plan/<task>` — Claude's decisions) before
implementing. The « Chaîne agent » block below is the reference.

**Your handoff contract before review (Definition of Done — objective, not vibes):**
1. branch committed (one plan point = one commit),
2. `pytest tests/ -x` green (no `src/` change without tests — see mandatory workflow above),
3. `CHANGELOG.md` `[Unreleased]` updated,
4. write the `skifer/dev-handoff/<task>` page
   (`echo "<note>" | aid mem put skifer/dev-handoff/<task> --append`)
   with: scope delivered, files touched, **deviations from the plan + why**, tests added,
   self-flagged risks. Then tell the supervisor "ready for review".

**gstack skills** (optional, structured procedures) live in
`~/.claude/skills/gstack/.agents/skills/` — read a `SKILL.md` if you want its workflow.

<!-- agentkit:start 0.9.3 -->

## Chaîne agent — skifer

Rendu depuis agent-kernel 0.9.3. Ne pas éditer à la main :
toute modification est écrasée au prochain `/sync`. Pour changer ce bloc,
modifier le noyau ou `agent.yml`.

### Routage de la connaissance

Pour une question donnée, il y a **exactement un** premier point d'entrée.
Interroger deux sources « au cas où » double le coût au lieu de le diviser.

| La question porte sur                                                          | Premier appel                            | Interdit                                           |
| ------------------------------------------------------------------------------ | ---------------------------------------- | -------------------------------------------------- |
| Ce que le code fait, où c'est défini, qui appelle quoi, impact d'un changement | `index_explore` | grep, lecture de fichier, sous-agent d'exploration |
| Pourquoi une décision, ce qui a été tenté, l'état d'un cycle                   | `aid mem search`           | relire l'historique git                            |
| Comment on travaille, quelle phase fait quoi                                   | ce bloc                                  | tout appel                                         |
| Rien ne répond                                                                 | lecture directe                          | —                                                  |

**Deux règles à ne pas violer :**

Le source rendu par `index_explore` est **déjà lu**.
Ne pas le re-vérifier au grep.

**Ne jamais déléguer l'exploration du code à un sous-agent.** L'index n'aide
que s'il est interrogé directement ; un sous-agent qui lit des fichiers
annule le bénéfice. La phase qui doit comprendre le code l'interroge
elle-même.

### Quand une capacité ne répond pas

Ce bloc est **commité**. Il sera donc lu dans des environnements que le rendu
n'a pas inspectés : un worktree, un conteneur, une machine sans l'outillage.
La vérification faite au `/sync` vaut pour la machine qui a rendu, pas pour
celle qui lit.

La règle d'exclusivité vaut **là où la capacité répond**. Là où elle ne
répond pas, la table de routage retombe sur sa dernière ligne — lecture
directe. Deux conditions, non négociables :

**Dis-le.** Nomme la capacité absente dans ton handoff. Un agent qui retombe
silencieusement sur le grep rend un travail qui ressemble au travail normal
sans en avoir les garanties : le rayon d'impact déclaré n'en est plus un, et
la review vérifie un contrat qui n'existe pas.

**Ne fais pas semblant.** Ne présente pas une lecture de fichiers comme un
rayon d'impact. La phase plan dit explicitement qu'il n'a pas pu être établi ;
la review sait alors qu'elle n'a rien à comparer.

L'index momentanément en retard sur une écriture est un cas particulier de
capacité qui ne répond pas — même conduite.

### Règle d'hygiène mémoire

Si l'information est dérivable du code, elle n'a rien à faire en mémoire.
Une page qui décrit qui appelle quoi sera fausse dans deux semaines et
duplique ce que l'index donne à jour. La mémoire sert à ce qui n'est pas
dans le code : les intentions, les options écartées, les pièges appris.

Si la réponse obtenue est durable **et non dérivable du code**, elle remonte
en mémoire avant la fin de la phase.

### Phases

| Phase | Lit | Écrit |
|---|---|---|
| plan | la demande, `lesson/` pertinents, l'index structurel | `skifer/plan/<task>` |
| dev | `skifer/plan/<task>`, l'index structurel | `skifer/dev-handoff/<task>` |
| review | `skifer/plan/<task>`, `skifer/dev-handoff/<task>`, le diff, l'index structurel | `skifer/review/<task>` |
| triage | `skifer/review/<task>` | rien — elle route |
| retro | les trois pages du cycle | `skifer/retro/<cycle>`, et zéro ou plusieurs `lesson/<domaine>/<slug>` |

Les agents ne s'échangent rien latéralement — ils se coordonnent par les
pages mémoire, par git et par le document de plan. L'orchestrateur lance les
agents de phase ; c'est le seul appel direct de la chaîne.

### Definition of Done

Quatre points, tous obligatoires, avant de rendre la main :

**1. Le commit existe** sur la branche courante. Un point de plan est un
commit. Du travail non commité est du travail non rendu.

**2. Le gate de la couche touchée est vert**, lancé **en entier** — pas un
sous-ensemble, pas « les tests qui semblent pertinents ». Un gate partiel
rate les dérives d'artefacts générés.

**python**

```bash
pytest tests/ -x --tb=short && ruff check src/
```

**docs**

```bash
mkdocs build --strict
```

**3. Le diff est resté dans le périmètre** — voir ci-dessous.

**4. Le handoff est écrit**, selon la phase.

### Contrainte de périmètre (stricte)

**Insertion-only.** N'ajoute que ce que la sous-tâche demande. Ne reformate
pas, ne réindente pas, ne touche à aucune ligne existante hors cible.

Le contrôle est mécanique, pas déclaratif :

```bash
git --no-pager show <COMMIT> | grep -E "^-" | grep -vE "^---" | wc -l
```

Proche de zéro. Toute suppression de ligne existante hors en-têtes est un
dépassement — reformatage automatique, refactor non demandé — et vaut revert
ou escalade.

Ne modifie ni le manifeste, ni la configuration du projet, ni la CI sans que
le brief le demande. Ne bump aucune version.

### Échec pré-existant

Un gate rouge sur quelque chose que ton diff ne touche pas ne te bloque pas.
Trois conditions, toutes obligatoires :

**Le prouver** — rejouer le test sur la base, sans ton diff. Sans la
démonstration, l'échec est le tien.

**Le signaler** — fichier, message exact, depuis quand. Dans le handoff. Un
échec remarqué et non signalé est un échec de DoD.

**Ne pas le contourner** — aucun `skip`, aucun test exclu, aucun seuil
abaissé, aucune assertion retirée. Rendre un test vert en supprimant ce qu'il
vérifiait n'est pas un raccourci.

### Escalade

Remontent à l'humain, et rien d'autre : un finding de conception ou
d'architecture, un dépassement de périmètre, une sous-tâche encore rouge
après 2 re-dev, un garde-fou budget atteint, une
ambiguïté irréductible du besoin ou du plan.

Le reste se déroule et se présente à la fin.

### Pages mémoire

```
skifer — pages cycliques du projet
  skifer/plan/<task>
  skifer/dev-handoff/<task>
  skifer/review/<task>
  skifer/retro/<cycle>

lesson — espace partagé, transverse
  lesson/<domaine>/<slug>
```

`<task>` est un slug stable sur tout le cycle : il relie les quatre pages.

Les pages préfixées `skifer/` sont cycliques et se purgent une
fois la rétro faite. Les pages `lesson/` sont **transverses, sans préfixe
projet, et écrites dans un espace partagé** — c'est la seule couche qui
s'accumule, et la seule façon qu'une leçon apprise ici serve ailleurs. Une
`lesson/` écrite dans l'espace du projet est une leçon perdue. Seule la phase
retro y écrit.

### Capacités

#### `structural_index` — codegraph

**Appel**

```
index_explore { query }               (MCP « aid », agent principal)
codegraph explore <recherche>         (CLI, sous-agents et harnais sans MCP)
```

`index_explore` rend un texte libre (jamais du JSON) : le sens du code plutôt qu'un nom
exact. Derrière, le daemon porte la capacité `structural_index` du kernel pour le worktree
du sujet courant — un seul serveur MCP (`aid`) pour la mémoire et l'index, plus besoin
d'installer le MCP `codegraph` tiers. Celui-ci (`codegraph_explore` et le reste de sa
surface) reste toléré en transition, worktree par worktree, tant qu'il est déjà enregistré
quelque part.

Le reste de la surface, par ordre d'utilité :

```
index_impact { symbol, depth? }        # ce qu'un changement de ce symbole touche
index_affected { files }               # les fichiers de test concernés
index_callers { symbol, limit? }       # qui l'appelle
index_symbols { query, kind?, limit? } # trouver un symbole par son nom
index_status {}                        # moteur, fraîcheur, nombre de fichiers en retard
```

Les relations rendues portent `provenance` : `candidate` pour codegraph (tree-sitter, pas
de type-checker — homonymes fusionnés dans `callers`), `heuristic` pour ce qu'il synthétise
par convention. Un futur moteur fondé sur le type-checker rendra `exact`.

**Par phase**

<!-- prettier-ignore -->
| Phase | Usage |
|---|---|
| plan | `index_impact` → le rayon d'impact va dans la page de plan |
| dev | `index_explore` pour comprendre avant de modifier |
| review | `index_affected` → les tests à faire tourner ; comparaison du diff au rayon déclaré |

**Contraintes**

**Le résultat est dérivé du code : il ne se note jamais en mémoire.** Règle du kernel,
reprise dans la description de chaque outil `index_*`.

**Ne jamais déléguer l'exploration à un sous-agent.** L'outil n'aide que
s'il est interrogé directement.

**Index indisponible.** Moteur coupé, binaire absent ou délai dépassé rendent tous le même
texte, `isError` « index indisponible : lecture directe » — lire le fichier directement
plutôt qu'insister. `index_status` porte `stale` et le nombre de fichiers en retard quand
l'index n'a pas rattrapé une écriture récente.

#### `memory` — aid

**Appel**

```bash
aid mem get <slug>                                   # lire une page
echo "<contenu>" | aid mem put <slug> --append       # compléter une page de phase
echo "<contenu>" | aid mem put <slug>                # créer (refus si elle existe)
aid mem search "<termes>" --scope <namespace>        # <namespace> + lesson/
aid mem search "<termes>" --scope all                # tous projets
aid mem list <namespace>/plan/                       # énumérer
```

MCP : `aid mcp` expose `memory_get`, `memory_put`, `memory_search`,
`memory_list` ; l'agent principal l'utilise quand il est déclaré, les agents
sans MCP utilisent le CLI. Les deux appellent le même daemon ; **n'utiliser
qu'un seul des deux dans une même phase**.

| Code | Signification                                                                       |
| ---- | ----------------------------------------------------------------------------------- |
| 0    | Succès                                                                              |
| 2    | Conflit de révision (`put` sans option sur une page existante)                      |
| 3    | Page absente (`get`, `rm`)                                                          |
| 4    | Daemon injoignable                                                                  |
| 5    | Écriture interdite (hors du namespace du workspace, ou `lesson/` hors rôle `retro`) |

**Par phase**

| Phase  | Lit                                                                                    | Écrit                                                                             |
| ------ | -------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------- |
| plan   | `aid mem search "<domaine>" --scope <namespace>` (leçons), puis `get` des pages citées | `put <namespace>/plan/<task>` (`--append` si elle existe)                         |
| dev    | `get <namespace>/plan/<task>`                                                          | `put <namespace>/dev-handoff/<task> --append`                                     |
| review | `get` plan et dev-handoff                                                              | `put <namespace>/review/<task> --append`                                          |
| retro  | `get` des trois pages                                                                  | `put <namespace>/retro/<cycle>` ; zéro ou plusieurs `put lesson/<domaine>/<slug>` |

**Contraintes**

**Une page de phase se complète, elle ne se remplace pas.** Une même tâche
connaît plusieurs lancements de la même phase — re-dev après review, point du
plan livré par un second agent. Sans option, `aid mem put` sur une page
existante refuse (`revision_conflict`) : c'est voulu. `--append` est le geste
normal, il ajoute le contenu à la fin, atomiquement, sans toucher à ce qu'un
lancement précédent a écrit. `--force` est réservé à l'humain — un agent qui
l'utilise réécrit le travail d'un autre lancement sans rien demander
(incident constaté sous l'ancien adaptateur mémoire le 2026-09-24, cycle `site-commercialisation` :
un `--force` avait effacé le handoff du lancement précédent).

**Rien de dérivable du code.** Voir `policy/routing.md`.

**Écriture aux frontières de phase seulement.** Pas d'écriture opportuniste en
cours de travail — ça produit du volume sans validation.

**`lesson/` en rétro uniquement**, et au format atomique de
`policy/namespace.md` : une affirmation, un frontmatter, quinze lignes au
plus.

**Scope à l'appel.** `--scope <namespace>` est le défaut d'une phase : il
cherche dans `<namespace>` et dans `lesson/`. `--scope all` se justifie dans
le handoff — il coûte plus et ramène du bruit.

**Repli déclaré.** Code 4 (daemon injoignable) : lire
`~/.aid/memory/<slug>.md` directement, pas de recherche, le dire dans le
handoff. Ne jamais écrire ce fichier à la main : une écriture hors daemon
n'est pas indexée et sera écrasée au prochain `aid mem reindex` si elle n'est
pas commitée.

#### `dev_agent` — codex

**Appel**

```bash
codex exec -m <MODEL> --dangerously-bypass-approvals-and-sandbox "<BRIEF>" < /dev/null
```

**Le `< /dev/null` n'est pas optionnel.** Sans stdin fermé, `codex exec` bloque
indéfiniment et laisse un run zombie. C'est le piège le plus coûteux de la
chaîne parce qu'il ne produit aucune erreur — juste une attente.

**Par phase**

| Phase | Usage                     |
| ----- | ------------------------- |
| dev   | l'intégralité de la phase |

**Contraintes**

**Aucun credential.** L'agent de dev ne pousse pas, n'ouvre pas de PR, ne
merge pas. Il commite en local sur la branche courante. C'est structurel, pas
une politesse.

**Ne conçoit pas.** Si le brief est ambigu sur une décision de conception, il
s'arrête et le signale dans son handoff. Inventer une architecture est une
escalade humaine manquée.

#### `review_agent` — claude

**Appel**

Le prompt passe par un fichier, pas en argument direct : le diff contient des
guillemets et des dollars qui se font manger au passage du shell.

```bash
{ echo "<INSTRUCTIONS DE REVIEW>"; echo; echo "DIFF:"; git --no-pager show <COMMIT>; } > /tmp/rev.txt
claude -p "$(cat /tmp/rev.txt)" --tools "" --strict-mcp-config --mcp-config '{"mcpServers":{}}' --model <MODEL> --output-format json --max-budget-usd 0.50 --no-session-persistence < /dev/null
rm -f /tmp/rev.txt
```

| Flag | Rôle |
|---|---|
| `-p` | one-shot programmatique |
| `--tools ""` | aucun outil intégré : un seul tour, garde-fou anti-exploration |
| `--strict-mcp-config --mcp-config '{"mcpServers":{}}'` | aucun serveur MCP : sans lui, les schémas d'outils MCP de l'opérateur (aid, codegraph…) entrent dans le contexte et font exploser le budget avant le premier mot (mesuré : 0,58 $ pour un « PONG », contre 0,04 $) |
| `--model <MODEL>` | `claude-sonnet-5` pour une review standard (~0,07 $ pour un commit de taille courante) ; `claude-opus-5` sur un diff transverse |
| `--output-format json` | enveloppe JSON ; les findings sont dans le champ `result`, le coût dans `total_cost_usd` |
| `--max-budget-usd` | garde-fou budget (`guardrails.max_price` du manifeste) — dépassé, `subtype` vaut `error_max_budget_usd` et `result` est nul : relancer avec un diff plus court, pas un budget plus haut |
| `--no-session-persistence` | rien n'est écrit dans `~/.claude` |

**Pas de `--bare`** : il saute la lecture du trousseau et la session OAuth
avec — le CLI répond « Not logged in ».

Instruction utile dans le prompt : « tu as tout en ligne, tu n'as aucun
outil, juge ».

**Par phase**

| Phase | Usage |
|---|---|
| review | l'intégralité de la phase |

**Contraintes**

**Ne réécrit pas le code.** Il juge le diff qu'on lui donne.

**Reçoit le diff en ligne.** On ne lui donne pas accès au repo pour qu'il
aille chercher : c'est précisément ce qu'on borne.

**Aucun outil, aucun MCP.** `--tools ""` et le MCP vide ne sont pas
optionnels : avec des outils, `claude` lit des fichiers, lance des tests, et
le reviewer redevient un agent de dev.

### Commandes

```
test   pytest
lint   ruff check src/
```

### Contexte projet

- Charge des extraits ciblés, jamais des fichiers entiers. C'est un levier de coût, et sur une machine à mémoire contrainte c'est aussi ce qui décide si la session tient ou se fait tuer.
- Framework déclaratif Spark/Databricks (Bronze → Silver → Gold). YAML = le What ; règles Python du RuleRegistry = le How.
- ~2200 tests sans Spark (~27 s) + 246 sur une session Delta locale réelle (fixture `spark`). LLM toujours mocké. examples/ est exécuté par la suite.
- Toute modif de src/ = test + entrée CHANGELOG [Unreleased]. Un point de plan = un commit. Jamais de bump de version.
- Flux de données piloté par YAML : le rayon d'impact de l'index est un plancher, pas un périmètre.

<!-- agentkit:end -->
