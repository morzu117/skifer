# CLAUDE.md — Skifer

## Project

Declarative data engineering framework for Spark/Databricks lakehouse pipelines (Bronze → Silver → Gold). The product is Spark/Databricks-only (Plan 26): Databricks in production, local PySpark/Delta for development. `SparkBackend` is the single runtime backend; there is no multi-backend abstraction.  
Core design principle: **What** (YAML schema file or dict) is strictly decoupled from **How** (Python rules in `RuleRegistry`).

## Package structure

```
src/skifer/
  core/
    # 12 Spark-free language modules include schema/IR/SQL, connector contracts and pipeline.py
    core.py            # SkiferEngine — main entry point (run_process_to_table, etc.)
    backend.py         # Internal runtime boundary + VALID_SOURCE_TYPES (Spark-first)
    config.py          # ConfigurationManager — reads config.yaml, detects LOCAL/DEV/QA/PROD
    environment.py     # Env helpers: is_running_as_job(), get_clean_username(), get_workspace_client()
    schema_loader.py   # load_schema(), parse_schema() — YAML → normalized dict
    registry.py        # RuleRegistry — @register_rule(kind=...) / @register_loader() decorators
    rule_analyzer.py   # RuleAnalyzer — AST static analysis of rules (reads/writes, warnings)
    rule_planner.py    # RulePlanner — groups rules into stages, topological sort, cycle detection
    rule_executor.py   # RuleExecutor — fuses projection/aggregation stages (single select/groupBy)
    sql_compiler.py    # compile_select / compile_materialized_view_ddl — YAML → SQL (pure Python)
    connector.py       # Narrow execution/catalog/publication protocols + ExecutionResult (Plan 46.2)
    dialect.py         # Lazy SQL rendering: databricks / duckdb / snowflake / fabric (Plans 46.2, 48.1)
    capability_matrix.py # Explicit supported / conditional / refused operations per target (Plan 46.2)
    pipeline.py        # Stateless compile/report/execute/publish orchestration for thin connectors (Plan 47)
    sandbox.py         # SandboxResolver — transparent sandbox schema/table resolution
    catalog_inspector.py # CatalogInspector — catalog/schema/table introspection + suggestions
    loaders.py         # Built-in Delta table loaders
    writer.py          # Write helpers used by SparkBackend
    spark_backend.py   # SparkBackend — Databricks / local PySpark (single runtime backend)
    spark_connector.py # Shared connector-contract adapter over SparkBackend (Plan 47)
    constants.py       # VALID_SOURCE_TYPES and shared constants
  databricks/
    warehouse.py       # Databricks SQL warehouse connector over a borrowed DB-API connection
  sinks/
    jdbc.py            # JDBCSink — postgres/jdbc sink: block (run_process_to_table only)
  observability/
    checks.py          # DataContract checks (Null, Unique, Type, Freshness, Volume, SchemaDrift…)
    monitor.py         # DataMonitor + MonitorReport — pass monitor= to SkiferEngine
    contracts.py       # ContractExtractor — derives checks from schema quality_checks
    alerts.py          # AlertDispatcher
    history.py         # SqliteHistoryStore / DeltaHistoryStore
    reporter.py        # MonitorReporter
    certification.py   # ContractDefinition + canonicalize_contract() — canonical contract identity (Plan 29)
    certification_store.py # Certification/RunEvent + Sqlite/Delta certification stores (Plan 29)
    publication.py     # PublicationCoordinator — stage → validate → promote/quarantine (Plan 29)
    quarantine.py      # quarantine_staging() + row-level violation tagging (Plan 29)
    odcs.py            # ODCS 3.1 export of a ContractDefinition (Plan 29)
    uc_mirror.py       # Non-blocking Unity Catalog tag mirror for certifications (Plan 29)
    metadata_store.py  # DatasetRecord registry; SQLite + Delta persistence (Plan 31)
    metadata_index.py  # Spark-free pipeline indexing and cross-pipeline lineage (Plan 31)
    incidents.py       # Incident state machine, recovery, owner/downstream routing (Plan 31)
    audit.py           # Spark-free governance coverage audit (Plan 31)
    certified_publisher.py   # CertifiedPublisher, publish_certified and the Spark adapter
    certified_conformance.py # Shared publisher conformance kit and profile tests
    store_backend.py   # Narrow governed-store persistence protocols (Plan 47)
  lineage/
    tracker.py         # LineageTracker/LineageGraph — static column-level lineage (no Spark)
    dictionary.py      # DataDictionary + FieldEntry
    renderer.py        # LineageRenderer — Mermaid/JSON export
    classification.py  # public→pii classification propagation over lineage (Plan 31)
  semantic/
    atlas_export.py    # check_export — atlas-export/v1 cross-file checks R1–R15
    resolver.py        # QueryResolver — deterministic SQL builder, zero LLM, no hallucinated SQL (moved from agentic/ in Plan 46.1; shim with DeprecationWarning)
    builder.py         # SemanticBuilder — LLM-based YAML model generation
    semantic.py        # SemanticEngine — catalog-first, lazy-load, query/create_view/publish_metric_views
    metric_views.py    # Pure translation: semantic model -> Unity Catalog metric view, for Genie (Plan 42)
    validator.py       # SemanticValidator — validates YAML model structure
    json_schema.py     # Generated semantic document JSON Schema, necessary but not sufficient (Plan 46.5)
    access_policy.py   # Pure certification policy: evaluate(), ConsumerContext, overrides (Plan 29)
    dependencies.py    # resolve_dependencies() — datasets a semantic model reads (Plan 29)
    output_projection.py # OutputProjector — predicts final schema without Spark (Plan 29)
    draft_builder.py   # SemanticDraftBuilder — deterministic managed drafts in .drafts/ (Plan 29)
    sync.py            # SemanticSynchronizer — three-way merge, SyncReport, conflicts (Plan 29)
    persistence.py     # write_yaml_atomic() + build_catalog_entry() — shared by CLI and builder (Plan 29)
    extractor.py       # NotebookExtractor + RuleInspector
    glossary.py        # GlossaryReader (JSON/YAML/TXT/PDF/PPTX)
    llm_provider.py    # LLMProvider ABC + get_llm_provider() factory
    rows.py            # Bounded native-result reads through RowsContract (Plan 47)
  agentic/
    agent.py           # GenBIAgent — 2-step LLM pipeline (model selection → SemanticQuery)
    candidate_agent.py # MetricCandidateAgent — governed fallback outside the semantic layer (Plan 44)
    orchestrator.py    # Multi-agent orchestration + OrchestratorExporter
    hub.py             # AgenticHub — entry point for the `skifer hub` CLI
    builder_agent.py   # BuilderAgent — generates pipeline YAML schemas
    lineage_agent.py   # LineageAgent | quality_agent.py — QualityAgent | dictionary_agent.py — DictionaryAgent
    models.py          # AgentResponse, FormattedResult, ResponseFormat
    history.py         # SessionHistory + HistoryEntry
    exporter.py        # HistoryExporter → PDF via fpdf2
    user_profile.py    # UserProfile
  mcp/
    server.py          # Read-only MCP server — thin handlers, no direct engine access (Plan 29)
    resources.py       # Governed resources, discovery filtered by scopes (Plan 29)
    tools.py           # query_semantic_model — closed JSON Schema, server-side enforcement (Plan 29)
    auth.py            # stdio static identity / HTTP injected bearer verifier (Plan 29)
    config.py          # Transport config; a non-loopback bind is a startup error (Plan 29)
    runtime.py         # Frozen health constant, no business data (Plan 29)
  adaptive/
    models.py          # SemanticUsageEvent + OptimizationProposal, versioned fingerprint (Plan 29)
    store.py           # Sqlite/Delta usage event stores — append-only (Plan 29)
    aggregator.py      # PatternAggregator — strict partitions, injected clock (Plan 29)
    recommender.py     # Static versioned rule registry, explainable thresholds (Plan 29)
    generator.py       # ProposalGenerator — staged, validated, content-derived ids (Plan 29)
    workflow.py        # AdaptiveWorkflow — human accept/reject, O_EXCL non-destruction (Plan 29)
    evaluator.py       # OutcomeEvaluator — improved/regressed/inconclusive, review only (Plan 29)
  capabilities/
    models.py          # CapabilityDefinition/Summary + closed enums (Plan 29)
    validator.py       # Closed schema, bounded depth, no importable names (Plan 29)
    registry.py        # Catalog-first lazy capability catalog (Plan 29)
    executors.py       # Explicit executor registry — no dynamic resolution (Plan 29)
    invoker.py         # Scope + argument boundary for read capabilities (Plan 29)
    preconditions.py   # ALLOW/DENY/UNKNOWN, evaluator-computed state hash (Plan 29)
    autonomy.py        # shadow/supervised/guarded + approval binding (Plan 29)
    credentials.py     # Injected JIT provider, never-serialised lease (Plan 29)
    executor.py        # GovernedExecutor — idempotent writes + compensation (Plan 29)
    history.py         # Append-only capability state journal (Plan 29)
    harness.py         # Adversarial scenario runner + metrics (Plan 29)
  services/
    context.py         # RequestContext, named scopes, limits, transport-neutral errors (Plan 31)
    serialization.py   # Allowlisted JSON-native serialization
    project.py         # Project, pipeline, metadata index and coverage-audit application service
    rules.py           # Rule discovery, snippets and guarded persistence
    governance.py      # Contracts, certification, registry lineage/dictionary/impact
    quality.py         # Quality history and incident operations
    semantic.py        # Semantic query/catalog and managed-draft operations
    agents.py          # Agent façades with allowlisted results
    identity.py        # LocalIdentity; authority never comes from a request
    execution.py       # Session, async jobs and bounded ResultView
    container.py       # Spark-lazy local service composition root
    binding.py         # Operator-selected connector, certification store and optional runtime
  api/
    app.py             # Lazy FastAPI factory; loopback local API over services/
    security.py        # One named scope dependency per business route
    errors.py          # Stable service-error to HTTP mapping
    routes/            # Thin 1:1 adapters; no engine imports
  serving/
    responses_agent.py # SkiferResponsesAgent — mlflow.pyfunc.ResponsesAgent wrapping AgenticHub (Plan 41)
    _agent_core.py     # MLflow-free core: build_hub, question, ConsumerContext, text + evidence
    deploy.py          # log_agent() — artifacts, model_config, resources, pinned requirements
    _response_serializer.py  # hub_response_to_text() — HubResponse → str (shared CLI + serving)
  analyzer/
    frontends.py        # RawStatement + lexical SQL splitting; notebook (.py/.ipynb) extraction (Plan 43)
    parser.py            # parse_script()/parse_notebook() — lazy sqlglot parsing, AnalyzerDependencyError
    mapper.py             # sqlglot AST → schema_dict; Residue for anything outside the op catalogue
    roundtrip.py          # compile_select-based oracle: mapped draft ⇄ original source (43.2)
    report.py             # build_report()/build_split_report() — --dry-run output, exit codes
    dag.py                # corpus-wide dependency graph over materialized tables (43.3)
    splitter.py           # CTE/subquery DAG → partials/intermediate tables/inline (43.3)
    patterns.py           # recurring shared-rule candidates across scripts (43.4)
    fingerprint.py         # versioned sha256:v1: structural fingerprints
    emitter.py            # emit_corpus() — validated drafts + rule stubs, managed-file markers
    inventory.py          # raw AST node-type counts (--inventory)
    parity.py              # ParityRunner — disposable-table draft vs. legacy comparison (43.5)
    llm_enrichment.py      # constrained LLM naming/descriptions only, never structure (43.6)
    history.py             # skifer analyze history — system.query.history via Databricks SDK (43.7)
  candidates/
    models.py          # MetricCandidate + closed state machine, history events (Plan 44)
    store.py           # Sqlite/Delta candidate store — runs and certification history append-only
    redaction.py       # filter values parameterized before the fingerprint; question full|redacted
    validator.py       # CandidateValidator — coherence, frequency (HMAC requesters), stability
    promotion.py       # level 1 view + metric view in <schema>_candidates; level 2 O_EXCL drafts
    service.py         # CandidateService — the only arbitration logic (CLI + notebook call it)
    drift.py           # observation-only usage signals; never transitions, never writes
    reference.py       # reference set A/B/C, bootstrap, evaluate() report
  knowledge/
    models.py          # KnowledgeNode/Edge — tables, columns, metrics, candidates
    store.py           # Sqlite/Delta knowledge graph store
    sync.py            # skifer knowledge sync — metadata registry + semantic catalog (+ UC)
    index.py           # KnowledgeIndex — bm25 | dense | hybrid (RRF); D7 default via from_config
    embeddings.py      # optional [knowledge-embeddings]; lazy import, local cache only
    benchmark.py       # skifer knowledge benchmark — recall/rank/latency per config (D7)
  testing/
    connector_conformance.py # Runner-independent connector contract v1 conformance kit
    normalize.py       # Shared parity value/row normalization helpers
  cli.py               # `skifer` CLI, including Plan 31 index/lineage/dictionary/incidents/api/audit
  spark_factory.py     # get_spark_session() — notebook > Connect serverless > Connect cluster > local[*]
  utils.py             # safe_columns and other helpers
  __init__.py          # Public API: SkiferEngine, RuleRegistry, ConfigurationManager,
                       #             load_schema, parse_schema, safe_columns
tests/                 # pytest, one file per module (tests/fakes/ for fake backends)
```

## Commands

```bash
pytest                             # run full test suite
pytest tests/test_core.py          # single file
ruff check src/                    # lint
pip install -e ".[dev]"            # dev mode
pip install --no-deps "skifer-duckdb @ git+https://github.com/morzu117/skifer-duckdb@c86de9efc73ab17c3f3c83099c426efb6c846f5d"
pip install -e ".[llm-anthropic]"  # with LLM support (also: llm-openai, llm-google, semantic-full)
pip install skifer-databricks            # SQL DB-API driver and language core
pip install "skifer-databricks[services]" # governed layer and workspace SDK
pip install "skifer-databricks[serving]" # services + MLflow 3 + OpenAI + Connect + bare engine; never with skifer-engine[spark]
pip install -e ".[api]"            # FastAPI + Uvicorn for the loopback local API
pip install -e ".[docs]"           # mkdocs + material theme
mkdocs build --strict              # build the site; must stay warning-free
uv run --extra api --extra spark --extra dev pytest  # API + Spark + dev test environment
```

## Mandatory workflow for every change to `src/`

For **every** modification to `src/skifer/`:

1. Modify the source in `src/skifer/`
2. Write or update the corresponding test in `tests/`
3. Add an entry to `CHANGELOG.md` under `## [Unreleased]`

**One plan point = one separate commit.** When implementing a development plan, each numbered point gets its own commit referencing the plan (e.g. `feat(plan17-1.2): ...`). Never bundle two points in one commit.

**Never bump the version number** — the user manages versioning. Do not modify `pyproject.toml` version.

## Release checklist (every version bump)

A version bump (done by the user) requires all 5 points — they keep `CLAUDE.md`, `AGENTS.md` and the mkdocs site in sync:

1. No new feature without associated, passing tests
2. Existing tests green — or updated with a documented reason if broken
3. `CHANGELOG.md` up to date
4. `CLAUDE.md` / `AGENTS.md` updated
5. mkdocs documentation (`docs/`) updated

### Publier une version par PR

**L’utilisateur choisit la version et le moment.** Un agent ne lance jamais ces workflows de lui-même.
Les deux se lancent sur `main` et acceptent `-f dry_run=true` pour une vérification sans publication.

1. Vérifier les cinq points ci-dessus et remplir `[Unreleased]`. Essayer
   `gh workflow run release.yml -f bump=patch -f dry_run=true`, puis relancer sans `dry_run`.
   Choisir `patch`, `minor`, `major` ou donner `-f version=X.Y.Z`. Le workflow exécute
   `scripts/release.py` avec `--no-git` sur `main`, puis pousse la branche `release/vX.Y.Z`.
   La branche doit être libre. Le dépôt n'autorise pas Actions à ouvrir des PR : ouvrir la PR
   `chore(release): X.Y.Z` (depuis AID ou à la main) avec le lien du résumé du run. Le VPS
   juge la branche comme toute autre.
2. Relire et fusionner la PR. Conserver exactement `chore(release): X.Y.Z` comme sujet du squash
   (retirer le suffixe de numéro de PR) ou sur un parent direct du commit de merge. Attendre
   le verdict du VPS sur le **nouveau SHA de main**, puis lancer `gh workflow run publier.yml`
   avant toute autre fusion. La simulation de publication effectue aussi les contrôles de signature.

`publier.yml` exige un tag absent en local et sur `origin`. Il lit `verdict.json` dans le
commit sans parent de `refs/aid-ci/<SHA>`. Le verdict `aid-ci-verdict/2` doit porter
`depot=skifer`, `tete=<SHA>`, une conclusion globale et des jobs `success`, une revue vide
et `refus` et `fusion` à `null`. Le champ `main` du verdict désigne la base du jugement.
La signature SSH de ce commit doit être vérifiable avec `.github/aid-ci-signataires`.
Si la revue n’est pas vide (« oui humain requis »), la publication est refusée.
Donner le oui humain selon la procédure d’AID, puis relancer `publier.yml` sur un commit
de `main` dont le verdict est vert avec une revue vide. Ne jamais contourner la vérification.

Avant la première release, faire relire et intégrer par PR la clé publique vérifiée du VPS.
Le fichier OpenSSH `allowed_signers` doit contenir une seule entrée active au format
`principal namespaces="git" ssh-ed25519 clé_publique`. Sans ce fichier ou sans signature
valide, la publication s’arrête avant le tag. Montrer aussi une fois, dans ce dépôt, que
`git ls-remote origin 'refs/aid-ci/*'` renvoie une ref `refs/aid-ci/<SHA>` pour un commit
de `main`. Vérifier son appartenance avec `git merge-base --is-ancestor <SHA> origin/main`
après avoir actualisé `origin/main`.

Le workflow pousse uniquement le tag annoté `vX.Y.Z` sur le commit vérifié, déclenche
`publish-pypi.yml` sur ce tag et `publish-testpypi.yml` sur `main`, crée la GitHub Release
avec les notes du CHANGELOG puis attend les quatre distributions sur PyPI.

Le push d’un tag ne lance plus `publish-pypi.yml`. Sur `workflow_dispatch`, ce workflow
vérifie lui-même que le tag existe sur `origin`, vise le commit demandé dans l’historique
de `main` et correspond à la version de son `pyproject.toml`. Il revérifie le verdict signé
de ce commit avant d’accéder à l’environnement `prod`. En cas d’échec
après le tag, reprendre l’étape manquante sans déplacer le tag. Pour PyPI, utiliser
`gh workflow run publish-pypi.yml --ref vX.Y.Z`.

## Key conventions

### Local mode vs Databricks
- `catalog: null` in `config.yaml` → skips Unity Catalog, starts `local[*]` PySpark + Delta + Derby.
- FQN is 2-part (`schema.table`) locally, 3-part (`catalog.schema.table`) on Databricks.
- Session detection order: active Databricks notebook → Databricks Connect serverless (`DATABRICKS_SERVERLESS_COMPUTE_ID`) → Databricks Connect cluster (`.env`) → local PySpark.

### YAML schema patterns

Le Plan 51.12 contrôle les clés composées et les dépendances certifiées des sources, puis calcule les métriques dérivées après agrégation sous les restrictions de chaque composante.

Plan 51.14 A : `skifer.semantic.compile_export` rend les pré-contrôles et le SQL de chaque KPI au grain du graphe, avec les versions installées de Skifer et SQLGlot.
```yaml
data_product:                              # optional (Plan 29) — opt-in to certified publication
  id: sales.fact_orders                    # required — stable product identifier
  version: 1.2.0                           # required — semantic version X.Y.Z
  owner: data-platform                     # optional
  description: "Commandes consolidées"     # optional

contract:                                  # optional (Plan 29) — explicit output contract
  grain: [order_id]
  output:
    order_id: {logical_type: string, required: true, unique: true}
    amount:   {logical_type: decimal, classification: internal}

semantic:                                  # optional (Plan 29) — seed for the semantic model
  model_key: sales.orders                  # required — generated alongside the pipeline, not after it
  entity: order                            # optional
  default_time_dimension: order_date       # optional
  dimensions: [region, status]             # optional

partials:                                  # nested YAML sub-transformations (Plan 25)
  - alias: dly                             # output exposed under this alias (join/rules)
    path: _partials/base.yaml              # relative to THIS YAML's dir; inherits parent params
                                           # child never writes a final table; alias unique vs tables
                                           # cycles fail fast; materialization via run param below

tables:
  - name: raw_orders                       # optionally load from external source:
    alias: orders
    source:
      type: csv                            # csv | parquet | json | avro | orc | delta | text
      path: "{{ base_path }}/orders/*.csv" # {{ param }} injection supported
      options:
        header: "true"
        inferSchema: "true"

  - name: "{{ catalog }}.silver.orders"   # {{ key }} param injection (pre-parse, no Jinja2 dep)
    alias: ord
    filter:
      - "region:equals:EMEA"              # string form: "col:operator[:value]"
      - "status:in:ACTIVE,PENDING"        # comma-separated for in/not_in
      - "customer_id:is_not_null"         # no-value operators
    filter_groups:                        # OR-of-ANDs (groups are OR-combined)
      - ["region:equals:EMEA", "status:is_not_null"]
      - ["region:equals:APAC"]
    quality_checks:
      drop_duplicates_on: [order_id]
      drop_nulls_in: [amount, customer_id]
    dev_limit: 5000                       # ignored in job/prod mode

join:
  - table_from: [ord, customer_id]        # compact: [alias, key]
    table_to: [cust, id]
    type: left                            # left (defaut) | right | inner | full | cross | left_anti | left_semi
                                          # aliases acceptes : full outer/full_outer/outer -> full,
                                          # anti/left anti -> left_anti, semi/left semi -> left_semi
                                          # left_anti et left_semi : Spark DataFrame only for now
                                          # cross : no keys (refused at load); no USING deduplication, rename via fields:

where:                                   # optional (Plan 43) — post-join filter, applied AFTER
  - "ord_status:equals:ACTIVE"           # every join and BEFORE business_rules. Never pushed down
                                          # to a table: a LEFT/RIGHT/FULL join's unmatched rows would
                                          # be silently dropped by filtering a table beforehand instead.
where_groups:                            # optional — OR-of-ANDs, same placement, same grammar as
  - ["country:equals:FR"]                # filter_groups. Columns are NOT alias-qualified (no
  - ["country:equals:BE"]                # "alias.column" form) — rename via fields: before the join
                                          # if the same column name exists on both sides.

keep_rank:                               # batch, after where/add_columns, before select_final/aggregate
  partition_by: [customer_id]
  order_by: [[order_date, desc]]
  tiebreak: [[order_id, asc]]
  k: 1                                   # latest row, 2 for penultimate

business_rules:
  - flag_high_value

select_final:
  - [amount, amount_eur, [cast:double, round:2]]  # [source, alias, [ops...]]
  - [literal:ERP, source_system]                  # constant column shorthand
  - source: status                                # chained when/else (dict form)
    target: status_label
    ops:
      - when: "equals:DONE"
        then: "lit:Paid"
      - else: "lit:Unknown"

keep_all_columns: true   # mutually exclusive with select_final
add_columns:
  - [amount, amount_rounded, [round:2]]   # applied BEFORE aggregate (can build a group key)

aggregate:                              # optional (Plan 28) — exclusive with select_final/keep_all_columns
  group_by: [country, order_month]
  measures:
    - [amount, total_amount, sum]       # [source, target, func] — or {source, target, func}
    - [order_id, nb_orders, count_distinct]
  having:                               # optional — filter grammar on measure aliases
    - "total_amount:greater_than:1000"

dev_limit: 10000         # schema-level (table-level overrides this)

sink:                    # optional — default is Delta table write
  type: postgres         # delta | postgres | jdbc (needs POSTGRES_HOST/DB/USER/PASSWORD env vars)
  schema: analytics      # optional overrides for target schema/table
  table: fact_orders

materialization:              # optional (Plan 27) — shorthand: materialization: streaming_table
  type: streaming_table       # table (default, batch overwrite) | streaming_table (incremental)
  trigger: available_now      # default; or "interval:30 seconds" (permanent query, blocks)
  checkpoint: auto            # default; local → {warehouse}/_checkpoints/... ;
                              # Databricks → requires params.checkpoint_base ; or explicit path
  write_mode: upsert          # append (default) | upsert (CDC type 1: foreachBatch + MERGE INTO)
  keys: [order_id]            # required iff write_mode: upsert — merge key
                              # streaming: true required on exactly ONE table (bijection strict)

materialization:              # optional (Plan 28) — shorthand: materialization: materialized_view
  type: materialized_view     # compiled to SQL, created as a Unity Catalog MV
  schedule: "EVERY 6 HOURS"   # optional; or "CRON '0 0 6 * * ?' AT TIME ZONE 'Europe/Paris'"
  comment: "CA par pays"      # optional
  cluster_by: [country]       # optional — mutually exclusive with partition_by
  refresh: auto               # auto (default) | never (leave it to the SCHEDULE)
```

### Loading a schema
```python
from skifer import load_schema, parse_schema

schema = load_schema("schemas/gold/fact_orders.yaml", params=engine.default_params)
schema = load_schema("path/to/file.yaml", params={**engine.default_params, "region": "FR"})
schema = parse_schema(yaml_string, params={"catalog": engine.db})

engine.default_params  # → {"catalog": "my_dev_catalog", "env": "DEV", **env_params}
```

An environment may declare an optional `params:` mapping in `config.yaml`; those keys are merged into `engine.default_params` (so minimal notebooks resolve `{{ key }}` placeholders without passing storage paths). Priority: explicit `run_from_yaml(params=…)` > config environment `params` > built-in `catalog`/`env` (built-ins win on collision). A non-mapping `params:` fails fast. Environment matching against `config.yaml` keys is case-insensitive (`ExecutionContext.env_config()`).

`calendar_period` maps a projected DATE to a declared fiscal period after joins and before post-join filtering (Plan 51.13 A).

### Nested partials (Plan 25)
A top-level `partials:` block runs nested YAML schemas as sub-transformations and exposes each output under its `alias` (usable in `join`/`business_rules`) — so a join can depend on a column produced by a business rule without an intermediate table. Child schemas inherit the parent's params, resolve relative paths from the parent YAML dir, never write a final table, and are cycle-checked at load. Materialization is a **run-global** param, not YAML: `run_from_yaml(..., params={..., "intermediate_mode": "inline|temp_view|table"})` (default `inline`). `temp_view`/`table` name the artifact after the partial `alias` (sandbox-suffixed); the parent always keeps using the DataFrame directly. See `docs/core.md`.

### Streaming tables (Plan 27)
A table with `streaming: true` is read via `readStream` (catalog table, or `source:` restricted to `delta`/`text`); the schema must declare `materialization: streaming_table` (strict bijection) and is written incrementally (append, or CDC type 1 upsert via `write_mode: upsert` + `keys:`). Constraints enforced at load: exactly one streaming table per schema, it must be the join base, join types `inner`/`left` only; incompatible with `dev_limit`, `preprocess.qualify`, `drop_duplicates_on` (→ use upsert), loaders, JDBC sinks, partials children, `aggregation` rules (rejected at run — aggregate downstream in batch). Checkpoints are sandbox-suffixed in interactive mode; `engine.full_refresh(layer, table)` purges checkpoint + drops the table atomically. Flow composition uses **sub-layers** (each stage = its own streaming table + checkpoint, the next stage reads it with `streaming: true` — chaining streaming tables is NOT stream-stream). See `docs/core.md`.

### Agrégations déclaratives (Plan 28)
Le bloc `aggregate: {group_by, measures, having}` remplace l'écriture d'une règle Python `kind="aggregation"` pour un GROUP BY ordinaire — il sert **aussi en batch**, indépendamment des MV. Fonctions dans `AGGREGATE_FUNCTIONS` (`core/op_catalog.py`, source de vérité unique) : `sum`, `avg` (`mean`/`average`), `min`, `max`, `count`, `count_distinct`, `sum_distinct`, `approx_count_distinct`, `stddev`, `variance`, `first`, `last` ; seul `count` accepte `source: "*"`. Exclusif avec `select_final`/`keep_all_columns`, refusé en streaming (watermarks requis), `having:` validé au load contre `group_by ∪ alias de mesures`. Primitives backend : `agg_expr` / `group_by_agg`.

### Materialized views (Plan 28)
`materialization: materialized_view` **court-circuite tout le pipeline DataFrame** : le schéma est compilé en SQL (`core/sql_compiler.py` → `compile_select`) puis émis en `CREATE [OR REPLACE] MATERIALIZED VIEW`. Le DDL passe par un **SQL warehouse Pro/Serverless** (Statement Execution API, `params.sql_warehouse_id`) — un cluster all-purpose ou Databricks Connect le refuse. Sans warehouse : fail-fast en job/prod **avant compilation**, sinon génération d'un `.sql` dans `{sql_output_dir}` (défaut `generated_sql/`) + warning « NOT CREATED » (monitor sauté). En local, le SELECT compilé est exécuté et écrit en table Delta (ce qui vérifie le SQL à chaque run). **Dérive de définition** : hash SHA-256 du SELECT + des options définissantes (`schedule`, `comment`, `cluster_by`, `partition_by` — pas `refresh`) stocké dans `TBLPROPERTIES ('skifer.definition_hash')` → absente = CREATE, hash identique = REFRESH (sauté si `refresh: never`), hash différent/illisible = CREATE OR REPLACE. Refus au load : `business_rules` Python (matérialiser en amont), `partials`, sources fichier, loaders, `dev_limit`, sinks JDBC, `streaming: true`, `drop_duplicates_on`, `preprocess.qualify`, `keep_all_columns` + join/>1 table. `run_process_and_split` / `run_union_sources_to_table` refusent les MV. `engine.full_refresh(layer, table, materialization="materialized_view")` droppe la vue. SDK : extra `[databricks]`. Voir `docs/core.md`.

### Projection sémantique depuis le pipeline (Plan 29 — feature 0)

Un pipeline qui déclare `data_product:` / `contract:` / `semantic:` est la **source déterministe**
du modèle sémantique : celui-ci est préparé dans la même PR que la table, sans Spark et sans LLM.

```text
pipeline YAML → OutputProjector → SemanticDraftBuilder → semantic_models/.drafts/<model>.yaml
                                        └→ SemanticSynchronizer → --promote → semantic_models/<model>.yaml
```

**Drafts gérés.** Fonction pure de l'entrée (reproductible byte-for-byte), écrits atomiquement,
marqués `_generated_by` + `metadata` (contrat source, version, `source_definition_hash`,
`generated_fields`, `grain`). Le builder refuse d'écraser un fichier sans ce marqueur. Conservateur
par construction : dimensions uniquement si déclarées ou sûres, type non mappable → `needs_curation`
plutôt que coercion en `string`, agrégats supportés par le pipeline mais pas par la couche sémantique
(`stddev`, `variance`, `sum_distinct`, `approx_count_distinct`, `first`, `last`) → listés dans
`metadata.unmapped_measures` au lieu de faire échouer le draft.

**Synchronisation.** `SemanticSynchronizer` fait un **merge trois voies contre la dernière
génération** — pas un diff entre deux fichiers. `SyncReport` expose `.changes` / `.conflicts` /
`.suggestions` / `.safe_to_apply`. **Toute ambiguïté produit un rapport non vide et n'écrit rien**
(une suggestion de renommage est reportée, jamais appliquée d'office).

**CLI / CI** — les codes de sortie sont le contrat :

```bash
skifer atlas check-export DIR [--json]        # export.yaml et artefacts, [schema] et [dialects] pour les vues
skifer semantic sync PIPELINE --check         # 0 à jour | 2 dérive | 3 conflit — n'écrit jamais rien
skifer semantic sync PIPELINE --write-draft   # applique si le rapport est propre
skifer semantic sync PIPELINE --promote       # draft → modèle curé + catalogue
skifer semantic validate PIPELINE MODEL       # cross-validation modèle ↔ projection
skifer semantic validate --schema MODEL [MODEL ...]  # JSON Schema + validateur, extra [schema]
# Schéma par fichier, validation commune : cibles inter-fichiers, doublons, warnings.
# Ne pas fournir semantic_catalog.yaml ; une cible non fournie produit un warning.
```

`0` à jour/valide/promu · `1` erreur technique ou de validation · `2` dérive · `3` conflit.
`--promote` est un no-op si le modèle curé est déjà à jour, et **refuse** plutôt que d'écrire dès
qu'une promotion ferait disparaître du contenu écrit par un humain.

**Enrichissement LLM contraint.** `SemanticBuilder.build_from_projection()` traite la sortie du LLM
comme une **entrée non fiable** : seuls `description` et `synonyms` sont acceptés, plus des métriques
bornées à `COUNT(*)` ou à une sortie projetée. Tout le reste est rejeté — nouvelle dimension,
rename/retype d'un champ géré, clé inconnue, type d'agrégat non supporté. Les noms de dimensions et
de métriques doivent matcher `^[A-Za-z_][A-Za-z0-9_]*$` : `QueryResolver` les interpole directement
comme alias SQL, donc un nom non conforme est un vecteur d'injection. `SemanticValidator` applique la
même règle, ce qui couvre aussi le chemin `build()` historique et `--promote`.

`SemanticEngine._load_catalog()` ne précharge **jamais** les drafts — `.drafts/` reste invisible au
démarrage.

### Publication certifiée & gate sémantique (Plan 29 — features 0 partielle, 1, 2, 3)

**Publication certifiée (opt-in).** Un schéma qui déclare `data_product:` route `run_process_to_table()`
à travers `PublicationCoordinator` : stage dans `_skifer_staging` → checks du monitor → persistance des
résultats → **promotion** ou **quarantaine** (snapshot dans `_skifer_quarantine`, lignes fautives taguées
`_violations`/`_run_id`/`_contract_version`). Un schéma **sans** `data_product` garde le chemin d'écriture
historique inchangé. Le moteur doit alors recevoir `certification_store=` **et** `monitor=`, sinon fail-fast.
Refus explicites : streaming, sinks JDBC, materialized views. Reprise après crash : `coordinator.resume(run, definition)`.

**Registre de certification.** `SqliteCertificationStore` (local, `.skifer_certification.db`) ou
`DeltaCertificationStore` (Databricks). `get_certification(dataset, consumer_class)` renvoie un `Certification`
dont `checks_passed` est calculé depuis les check results critiques enregistrés. Les événements de run sont
indexés sur le **`target_fqn` physique**, pas sur le `data_product_id` logique. Le `run_id` persisté est
celui frappé par le pipeline (`run_process_to_table` / `run_from_yaml`) : **une identité d'audit de bout en
bout**, frappée sur le chemin métier et donc identique que le tracing soit actif ou non.

**Gate de certification sémantique.** Piloté par environnement dans `config.yaml` (à la racine de
l'environnement, comme `allow_raw_sql`) :

```yaml
environments:
  prod:
    semantic_certification_policy: enforce   # off (défaut) | warn | enforce | supervised
    semantic_certification_max_age: 24h      # optionnel — au-delà → EXPIRED
    semantic_consumer_class: agent_read      # optionnel — défaut "dashboard"
```

`SemanticEngine.query()`/`create_view()` et `GenBIAgent` appliquent un **double gate** : préflight avant
compilation (zéro SQL généré sur un DENY connu) puis recheck avant exécution (protection contre les courses).
Décisions : `ALLOW` / `WARN` (compteur `certification_warning_count`) / `DENY` / `REQUIRE_HUMAN`. Raisons :
`MISSING`, `FAILED_CHECK`, `EXPIRED`, `OVERRIDDEN`. **Fail-closed partout** — store absent, dépendance non
résolue, datetime naïf → refus, jamais un ALLOW silencieux. Migration recommandée : `off` → `warn` (observer
`certification_warning_count`) → `enforce`.

**Override break-glass.** `CertificationOverride(reason, actor, trace_id, expires_at)` exige le scope
`certification_override` dans `ConsumerContext.scopes`, `actor == consumer_id`, un `expires_at` timezone-aware
sous 4h ; chaque usage est journalisé (WARNING). Le serving ne peuple **jamais** `scopes` depuis les `params`
client — un client ne peut pas s'auto-attribuer le scope.

### Extension de modèle du projet (Plan 51.6 C)

Au chargement du modèle, `_get_model` fusionne le fichier voisin `<stem>.extend.yaml`
après le contrôle du modèle livré par `checked_entry`. L’extension ajoute des entités
`foreign` et des relations. Sa modification invalide le cache du modèle et les signatures
du graphe. Le certificat et le hash des sources dans les preuves attestent le contrat
de la table publiée. [Format et bornes](docs/yaml_spec.md#project-owned-model-extensions)

### Graphe de domaine & jointures sémantiques (Plan 29 — feature 6)

Un modèle peut déclarer `grain:`, `entities:` et `relationships:` (voir `docs/yaml_spec.md`).
Un modèle mono-table historique sans ces blocs reste valide et produit **le même SQL qu'avant**.

```text
semantic YAMLs lazy ──▶ DomainGraph ──▶ SemanticPlanner ──▶ SemanticPlan ──▶ QueryResolver SQL
SemanticQuery (noms uniquement) ──────────┘
```

`SemanticPlanner` résout des **noms** en chemin de jointure **avant** qu'aucun SQL n'existe : le LLM
n'émet jamais de condition de jointure, d'alias ni de borne de date. Un nom présent dans le modèle
racine y est résolu (rétrocompat stricte) ; un nom présent dans plusieurs modèles non-racine doit être
qualifié `modele.nom`. Alias positionnels, donc stables d'un run à l'autre et sous tout `PYTHONHASHSEED`.
Refus explicites : aucun chemin, plusieurs chemins minimaux (les deux sont nommés, jamais arbitrés),
`many_to_many` et `unknown` — chacun avec **sa cause propre**, un `many_to_many` déclaré n'étant pas
rapporté comme non déclaré.

**Sécurité de grain (fanout).** Une relation duplique les lignes du côté **depuis lequel** elle est
traversée quand ce côté est le côté « one » — cela dépend du **sens de parcours**, pas de la seule
cardinalité déclarée. Le planner part du modèle porteur de la métrique et refuse la première arête qui
duplique : métrique en amont d'un `one_to_many` (message imposé `Unsafe fanout: metric grain 'order'
crosses one_to_many relationship 'order_lines'.`), métrique atteinte **au-delà** d'un fanout, métrique
sur le côté « one » d'un `many_to_one`. Restent autorisés : une métrique portée par le côté « many »
direct (calculée à son propre grain) et toute requête sans métrique.

**Additivité.** `additive` (défaut, comportement historique) · `semi_additive` (exige
`non_additive_dimensions`, chacune devant être épinglée par `group_by` ou un filtre `eq`) ·
`non_additive` (refusée dès qu'il y a un join).

**Calendriers versionnés.** Un trimestre fiscal se résout par **définition déclarée**, jamais en Python
ni par le LLM — qui n'émet qu'un *nom* de période. `calendars/<key>.yaml` porte `key`/`version`/`periods`
(bornes ISO) ; le modèle s'y abonne par `calendar: <key>`. Chargement paresseux et mis en cache : aucun
calendrier n'est ouvert au démarrage. `period` combiné à `date_from`/`date_to` est refusé pour ambiguïté ;
période inconnue, modèle sans calendrier, `period` sans planner sont des erreurs explicites. Toute borne
de date doit parser en `YYYY-MM-DD` avant d'atteindre le SQL.

### Réponses sémantiques avec preuves (Plan 29 — feature 4)

`SemanticEngine.query()` retourne toujours un DataFrame ; `query_with_evidence()` retourne un
`SemanticResult` (DataFrame + `SemanticEvidence`). **Une seule source d'exécution** : `query()` délègue
à `query_with_evidence()` — deux chemins parallèles divergeraient, et c'est la couche où un écart entre
ce qui est exécuté et ce qui est prouvé serait inacceptable.

La preuve est **autonome** (aucun DataFrame, aucune session Spark vivante — lisible après la session) et
sérialisée par une **allowlist champ par champ**, jamais `asdict` : un champ ajouté plus tard reste
absent tant qu'il n'est pas explicitement admis. Elle porte le hash `sha256:v1:` du SQL **réellement
exécuté**, les hashs de définition des métriques, les colonnes sources issues d'un sous-graphe de
lineage restreint aux membres sélectionnés (avec `lineage_status` explicite), un snapshot figé de
certification par dataset, la décision de policy et le statut/durée d'exécution (durée sur horloge
monotone, jamais une soustraction d'horloges murales).

**Normalisation du SQL avant hachage** : les espaces sont réduits **hors des littéraux de chaîne
uniquement**. Un `\s+` global rendrait `x = 'a  b'` et `x = 'a b'` identiques — deux requêtes attestées
comme la même, le seul défaut qu'une couche de preuve ne peut pas se permettre.

**Divulgation fail-closed.** `EvidencePolicy` (fonction pure) gouverne `include_sql` et
`include_filter_values` ; par défaut ni l'un ni l'autre. Demander un SQL retenu lève
`EvidenceRedactionError` plutôt que de renvoyer `None` — un consommateur ne distinguerait pas « pas de
SQL » de « SQL refusé ». Sur échec, `SemanticExecutionError` porte une preuve partielle marquée
`execution_status="failed"` ne contenant que le **nom de classe** de l'erreur, jamais le message backend
qui cite très souvent les valeurs fautives.

**Ligne de provenance** (une seule, y compris en serving) : tous les datasets nommés, le maillon le plus
faible l'emportant sur chaque axe — une source non certifiée bascule la ligne hors de « certifié », la
date affichée est la plus ancienne certification et la fraîcheur la plus périmée, une décision non-ALLOW
est annoncée. Le canal texte applique la même redaction que le JSON.

**Serving** : le texte va dans `output` (format Responses), la preuve dans
`custom_outputs["skifer"]`, versionnée. Vérifié à travers MLflow réel par
`tests/test_serving_mlflow_roundtrip.py` (job CI `serving`).

**Couverture de certification multi-modèle.** Le préflight ne voit que le modèle racine (le chemin de
jointure n'existe pas encore) ; le **recheck évalue chaque dataset du plan compilé**. Sans cela, une
requête multi-modèle obtenait un ALLOW décidé sur la seule table racine puis lisait les datasets joints
sans qu'aucun soit certifié. En mode `off`, aucune dépendance n'est résolue.

### Tracing runtime (Plan 29 — feature 5)

Désactivé par défaut, **aucune dépendance obligatoire** ajoutée au cœur. Le cœur n'importe jamais
`mlflow` ni `opentelemetry` au niveau module : les adaptateurs les importent paresseusement, et
`observability/tracing.py` comme `tracing_exporters.py` s'importent dans une installation qui n'a ni
l'un ni l'autre (prouvé par inspection de `sys.modules`). Extra optionnel : `pip install -e ".[tracing]"`.

```yaml
observability:
  tracing:
    exporter: none        # none | otlp | mlflow | dual
    required: false       # true → un échec d'export devient une erreur
    capture_prompts: false
    capture_sql: false
    user_identity: omit   # omit | hmac
    trace_location: null  # destination MLflow / Unity Catalog
```

**La règle qui prime sur tout : le comportement métier ne dépend jamais du tracing.** Un exporter qui
échoue à l'init, à l'ouverture d'un span, à la pose d'un attribut ou à la fermeture n'affecte ni une
valeur de retour, ni une donnée persistée, ni une exception — il journalise une seule fois
(rate-limité). `required: true` est la seule exception, et ce n'est pas le défaut.
**Ne duplique JAMAIS un flux métier selon l'état du tracing** : c'est exactement ce qui, en slice 5.2,
faisait dériver le `run_id` persisté et échouer une publication valide.

`InMemoryTracer` (tests) et `NoOpTracer` (défaut, sans état ni allocation) implémentent les Protocols
`Tracer`/`Span`. Le span courant vit dans un `ContextVar`, jamais dans une globale : isolation prouvée
sur threads et tâches async. Le `trace_id` vient toujours du parent — une trace reste une trace — mais
les IDs de corrélation prennent le contexte le plus interne explicitement posé. Un span n'est jamais
rattaché à un parent **déjà terminé**.

**Redaction.** `TraceAttributePolicy` allowliste les clés d'attributs (`ALLOWED_ATTRIBUTE_KEYS`) et
borne leur nombre (32), la taille des valeurs (256) et les événements (64) par span. Tout le reste est
écarté — `question`, `prompt`, `sql_text`, valeur de filtre — et le rejet ne conserve que la clé et le
type, jamais la valeur. La policy s'applique sur **tous** les chemins qui sortent du processus, y
compris `set_attribute` et les adaptateurs OTLP/MLflow : une redaction qui ne vaudrait qu'en test
laisserait les canaris au vert pendant que la production fuit. Une erreur n'enregistre que le **nom de
classe** de l'exception, jamais son message, qui cite souvent la valeur fautive.

Noms de spans issus d'une taxonomie fixe, jamais construits depuis une valeur variable (cardinalité).
Durées sur horloge monotone. Aucun `count()` Spark déclenché pour tracer.

**Identité utilisateur.** `omit` par défaut. `hmac` lit le secret dans
`SKIFER_TRACING_HMAC_SECRET`, jamais dans `config.yaml`. **Sans secret, l'identité est omise, pas
hachée** — un digest sans clé d'un e-mail ou d'un matricule est réversible par qui devine l'entrée.

**Unity Catalog.** `trace_location` doit préexister : l'exporter ne la crée **jamais**. Absente, il
échoue avec un message disant quoi créer et où. En mode `dual`, si un exporter tombe, l'autre continue.

### Exposition MCP read-only (Plan 29 — feature 7)

Un agent externe découvre et interroge **uniquement** la couche gouvernée. Extra optionnel :
`pip install -e ".[mcp]"` (SDK officiel `mcp>=2.1,<3`) — le cœur s'importe sans lui.

```text
transport MCP (stdio/http) → auth.py → RequestContext
          ↓ handlers minces, aucun accès direct aux moteurs
   AgentReadyDataService   ← LA frontière de sécurité
          ↓ scopes, budgets, gate de certification, preuve
   SemanticEngine.query_with_evidence / catalogue / lineage
```

**`AgentReadyDataService` (`agentic/data_service.py`) est la frontière**, testable sans transport.
Scopes fail-closed via `require_scope` : `models:read`, `contracts:read`, `lineage:read`,
`query:execute`. DTO construits par **allowlist champ par champ** — jamais un dict YAML brut, jamais
`asdict`. Plafonds **durs** dans `ServiceLimits` (100/page, 1000 lignes, 50 filtres, 1024 caractères
par valeur) : un dépassement est une erreur explicite, **jamais un clamp silencieux**. Curseur de
pagination opaque, validé, périmé = refusé — jamais réinterprété comme « recommence au début ».
`query()` ne rend jamais un DataFrame et **aucun scope client n'entre dans `ConsumerContext`**
(l'allowlist est vide) : `certification_override` ne peut pas franchir la frontière MCP.

**Resources** (`mcp/resources.py`) : `skifer://semantic/catalog`, `.../semantic/models/{key}`,
`.../contracts/{id}/{version}`, `.../certification/{dataset}`, `.../lineage/{dataset}/{column}`.
La **découverte est filtrée par scopes** — lister un endpoint et le scope qui l'ouvre est de la
reconnaissance. URI parsées strictement : percent-decoding **avant** validation, `..`/`/`/`\` refusés.
ETag déterministe dans les metadata.

**Tool** (`mcp/tools.py`) : `query_semantic_model` seul, JSON Schema **fermé**
(`additionalProperties: false` à tous les niveaux, enum d'opérateurs close). `mode`/`view_name` sont
**absents** du schéma, pas seulement rejetés. L'enforcement est **serveur** (`set(arguments) - allowed`),
jamais l'annotation read-only, qu'un client peut ignorer. Le schéma annoncé dérive des limites de
l'instance : il ne promet jamais plus que ce que le service accorde.

**Auth** (`mcp/auth.py`) : stdio = identité et scopes **statiques** issus de la config locale, ce que
prétend la requête est ignoré. HTTP = bearer validé par un **vérificateur injecté** — on ne fabrique ni
ne signe de token, il n'y a pas de serveur d'autorisation ici. Audience, issuer, resource et expiry
vérifiés, expiry **sans tolérance** et en UTC timezone-aware. Credentials **par requête**, jamais dans
un singleton : isolation prouvée sous threads. Aucun détail du vérificateur ne franchit la frontière.
Identité de trace `omit` par défaut ; `hmac` **sans secret omet** plutôt que de hacher sans clé.

**CLI** : `skifer mcp serve --transport stdio|http --config <fichier>`. Un bind **non-loopback**
est une **erreur au démarrage**, pas un warning, et HTTP exige une configuration d'auth complète.
Health = constante figée, sans donnée métier. Aucun secret dans les logs ni dans les erreurs de config,
diagnostics YAML compris.

### Adaptive Gold supervisé (Plan 29 — feature 8)

L'usage réel de la couche sémantique alimente des **propositions** d'optimisation Gold/MV.
Rien n'est jamais déployé : le moteur ne touche pas `schemas/`, n'appelle jamais `engine.run_*`,
ne crée aucune MV et n'exécute aucune commande git.

```text
SemanticEvidence ──▶ UsageEventStore ──▶ PatternAggregator ──▶ RecommendationEngine
                                                                      │
                                                       OptimizationProposal (preuves + règle + version)
                                                                      │ ProposalGenerator
                                            .skifer_proposals/<id>/{pipeline.yaml, draft, proposal.json}
                                                                      │ skifer adaptive accept
                                                        schéma possédé par un humain → PR → déploiement
                                                                      │ skifer adaptive evaluate
                                                        improved | regressed | inconclusive
```

**Événements sans donnée sensible.** `usage_event_from_evidence()` ne recopie jamais la preuve :
il la sérialise pour valider l'allowlist puis reconstruit un événement champ par champ. Aucune
question, aucun SQL, aucune valeur de filtre — la forme d'un filtre est `colonne:opérateur`, jamais
`colonne:opérateur:valeur`. Le fingerprint est versionné (`sha256:v1:…`) et insensible à l'ordre non
sémantique : deux requêtes identiques aux permutations près partagent un fingerprint.

**Agrégation déterministe.** Partition **stricte** par environnement, classe de consommateur et hash
de définition de modèle — deux environnements ne se mélangent jamais dans un même agrégat. Les
événements `failed` sont comptés séparément des succès. Horloge injectée et obligatoire, itération
sur clés triées : le même jeu d'événements produit le même résultat sous n'importe quel
`PYTHONHASHSEED`.

**Règles explicables, jamais un modèle.** Registry **statique** et versionné (`frequent_aggregate`,
`repeated_join_path`, `missing_dimension`, `unused_generated_asset`) — pas de plugin arbitraire, pas
de ML en v1. Le score est une composition de seuils nommés : chaque raison cite le seuil, la valeur
observée et le verdict. Une règle qui ne conclut pas produit un `RecommendationRefusal` portant ses
**contre-indications**, pas un silence. Garde-fous : sources certifiées, cardinalités sûres (la
détection de fanout est **partagée** avec `SemanticPlanner` via `find_unsafe_fanout()`, pas
réimplémentée), pas de SQL brut ni de règle Python non compilable.

**Artefacts validés avant d'être montrés.** `ProposalGenerator` écrit dans un répertoire de staging,
fait passer le pipeline par `load_schema` **et** le draft sémantique par `SemanticValidator`, et ne
publie qu'ensuite — une proposition visible est une proposition qui charge. `proposal_id` est dérivé
du contenu (`proposal:v1:<sha256>`), et les chemins sont enregistrés **relatifs** à la racine des
propositions : un chemin absolu épinglerait l'artefact à un checkout, y écrirait le nom d'utilisateur
et ferait diverger deux générations identiques.

**Décision humaine.** `skifer adaptive list|show|diff|accept|reject|evaluate`. `accept` refuse
d'écraser une sortie existante — la garantie est au niveau syscall (`os.O_CREAT | os.O_EXCL`), sans
course entre le test et l'écriture — et revalide les hashes de source : une définition qui a bougé
passe `stale` et n'est pas acceptable. Codes de sortie : `0` succès · `1` erreur technique ·
`2` usage · `3` proposition périmée · `4` conflit d'état ou sortie existante · `5` régression mesurée.

**Évaluation des résultats.** `skifer adaptive evaluate` compare la fenêtre avant livraison à la
fenêtre après, sur la partition exacte dont la proposition est issue — **reconstruite depuis ses
propres événements de preuve, jamais devinée**. Fenêtres semi-ouvertes : aucun événement compté deux
fois. Sous les seuils de données minimales, le résultat est `inconclusive` avec la fenêtre et le
seuil fautifs ; preuves purgées par la rétention → `inconclusive: evidence_unavailable`, pas une
exception. Une régression sur **l'un** des deux axes (percentile de durée, taux d'échec) l'emporte
sur une amélioration de l'autre. Un référentiel à zéro se compare à zéro directement — la formule
multiplicative déclarait « régressées » deux fenêtres identiques à 0 ms, soit exactement les requêtes
qu'une optimisation a rendues trop rapides pour être mesurées. **Une régression ne produit qu'une
demande de revue humaine** : le module ne contient ni rollback, ni drop, ni subprocess, et un test le
vérifie au niveau source — la garantie est que la capacité est absente, pas seulement inutilisée.


### Capacités gouvernées & write-back (Plan 29 — feature 9)

Une capacité permet à un agent de déclencher une action sur un système **externe** — la seule surface
non-read-only du framework. Le LLM choisit un `capability_id` et remplit un schéma d'entrée fermé ;
**il ne décide jamais** de la policy, des préconditions, de l'approbation, des credentials ni de
l'idempotence.

```text
catalogue YAML lazy → CapabilityRegistry → PreconditionEvaluator → AutonomyStateMachine
                                                                   → CredentialBroker (JIT injecté)
                                                                   → GovernedExecutor → historique append-only
```

**Le document ne peut jamais nommer du Python.** `executor` et chaque `rule` de précondition sont des
noms plats résolus contre un registre explicite en processus ; tout ce qui ressemble à un chemin
d'import est refusé, et les modules ne contiennent ni `importlib`, ni `eval`, ni résolution dynamique
— vérifié au niveau source.

**Schéma d'entrée fermé et borné.** `additionalProperties: false` à tous les niveaux, `maxLength` /
`maxItems` / `minimum` / `maximum` obligatoires, refus de `$ref`, `allOf`, `anyOf`, `oneOf`, `not`,
`patternProperties`. La profondeur est bornée (8 niveaux) : une profondeur non bornée fait planter le
validateur au lieu de répondre, et **un document qui fait planter le validateur n'a jamais été validé**.

**Décisions fail-closed.** Une règle retourne un `PreconditionOutcome` typé dont le `reason_code` suit
une grammaire fermée : une phrase, un document récupéré ou une réponse de modèle ne peut pas devenir
une décision — elle devient `UNKNOWN`. Une règle qui lève devient `UNKNOWN` avec le seul nom de classe.
**`UNKNOWN` ne devient jamais `ALLOW`.** Le hash d'état est calculé par l'évaluateur, jamais par la
règle : l'attestation n'est pas falsifiable par l'attesté. Recheck systématique juste avant exécution.

**Autonomie : toujours le côté le plus strict.** Le mode effectif est le plus restrictif entre
l'`approval` déclaré et `capability_autonomy` de l'environnement (`shadow` par défaut) ; une capacité
`irreversible` n'atteint jamais `guarded`. En `shadow`, rien ne s'exécute, aucun credential n'est pris,
et un executor ne tourne que s'il a **déclaré** son support du dry-run à l'enregistrement.

**Une approbation lie une requête exacte.** `ApprovalRecord` porte l'acteur, la raison, une fenêtre de
validité plafonnée à 4h (appliquée) et deux hashes — requête et rapport de préconditions. Changer un
caractère d'un argument l'invalide. Le hash de préconditions couvre les règles, leurs verdicts et
l'état observé, **jamais l'horloge murale** : le rapport est réévalué avant exécution, donc y hacher le
temps rendait toute approbation invalidable — défaut qu'une horloge de test fixe avait masqué.

**Credentials JIT, jamais stockés.** Le provider est **injecté** : Skifer ne fabrique, ne
signe et ne renouvelle rien, et n'est pas un serveur d'autorisation. Le courtier demande exactement les
scopes déclarés, **refuse** un TTL au-dessus du plafond au lieu de le rogner, et vérifie la réponse du
provider — scopes en trop, sujet différent ou durée plus longue sont rejetés. Le secret n'est
accessible que par `reveal()` ; `repr`, `str`, `logging` et `json` le rédigent, et `pickle` **lève**.

**Exécution idempotente, compensation auditée.** Identité = hash (version, entrée normalisée, sujet).
`GovernedExecutor` consulte le journal d'abord, écrit l'événement `EXECUTING` **avant** l'appel externe
— seule chose qui rend une réponse perdue récupérable — et rejoue le résultat enregistré pour un
doublon. Une réponse perdue n'est **jamais** rejouée en aveugle. La compensation est un run auditée à
part entière, jamais un rollback ; une compensation échouée reste `COMPENSATING`. Un credential
renvoyé par un executor est rédigé du résultat stocké **et** du résultat retourné à l'identique, pour
qu'un rejeu reste identique au premier appel.

**Sur MCP, un agent ne peut pas s'auto-approuver.** Découverte filtrée par scope et mode ; un tool
invisible rend la **même** erreur qu'un tool inconnu. `approval`, `subject`, `mode`, `scopes`, `lease`
sont **absents du schéma**, pas seulement rejetés. Aucun tool n'accorde d'approbation. Les annotations
MCP sont indicatives ; l'enforcement est serveur. Enveloppe versionnée : `proposed` | `pending` |
`executed` | `refused`, avec des **codes** de raison seulement.

**Harness d'évaluation.** `CapabilityHarness` rejoue un jeu adverse (allow, deny, unknown, approbation
périmée, état modifié, doublon, timeout, réponse perdue, échec de compensation, injection de prompt)
contre les vrais composants et mesure précision, taux d'escalade et effets de bord dupliqués — comptés
sur le **journal du système externe**, jamais sur ce que le framework croit avoir fait.

### Couche applicative locale gouvernée (Plan 31 — features 1–7)

`services/` est la couche applicative indépendante du transport : projet, règles, gouvernance,
qualité, sémantique, agents et exécution reçoivent tous un `RequestContext` et exigent l'un des scopes
nommés de `NAMED_SCOPES`. `LocalIdentity` dérive le sujet de l'OS et accorde l'ensemble local statique,
jamais une autorité fournie par la requête ; `certification_override` en reste exclu. Les DTO sont
sérialisés champ par champ. L'index de métadonnées (`DatasetRecord`, SQLite/Delta) est alimenté sans
Spark par `skifer index` et expose dictionnaire, lineage amont/aval et impact entre pipelines. Les
hooks d'indexation et d'incident branchés sur la publication restent **non bloquants**.

La gouvernance YAML porte la taxonomie ordonnée `public|internal|confidential|restricted|pii`, sa
propagation par lineage, un owner structuré (`team`, `steward`, `domain`, `contact`) et le cycle de vie
du contrat (`status`, `reviewers`, dates d'effet, `sla`, `security`). La canonicalisation est en v2 :
`sla` et `security` participent au hash ; `status`, `reviewers`, `effective_from` et `effective_until`
n'y participent pas. ODCS 3.1 est importable par `skifer contract import`; `diff_contracts()` marque
les suppressions, retypages, durcissements de champ, baisses de classification, redéfinitions de
grain, baisses de sécurité et relâchements SLA — la règle étant que ce qui ne peut pas être montré
sûr compte comme cassant. Tout attribut qui change le hash d'identité est visible du diff, à
l'exception déclarée du bloc `semantic:` ; un test échoue si ce n'est plus vrai.

Une quarantaine ouvre les incidents critiques ; une publication rétablie résout les incidents ouverts.
Le routage couvre le propriétaire du dataset et les propriétaires aval, avec webhook générique,
Slack, e-mail, Microsoft Teams et Google Chat. Les alertes d'incident ne contiennent **aucune valeur de
donnée**. La divulgation de preuves reste fail-closed : toute colonne placée dans
`EvidencePolicy.sensitive_columns` (la surface prévue pour `pii`/`restricted`) garde sa valeur de
filtre rédigée, même quand les autres valeurs ont été explicitement demandées.

`ExecutionService` gère une session lazy et un unique job actif par projet ; `job_id == run_id`, et
`ResultView` borne et sérialise le résultat, le rapport de qualité et la décision de publication.
L'extra `[api]` ajoute une API FastAPI loopback dont les routes correspondent aux services : chaque
route métier déclare exactement son scope et `api/routes/` n'importe jamais le moteur. CLI :
`skifer api serve|openapi`, `skifer incidents`, et `skifer audit` (audit de couverture Spark-free,
avec seuil CI optionnel).

### Filter operators (canonical names — SQL abbreviations are aliases)
`equals`, `not_equals`, `greater_than`, `less_than`, `greater_than_equal`, `less_than_equal`,  
`in`, `between`, `not_between`, `not_in`, `contains`, `not_contains`, `starts_with`, `ends_with`,  
`is_null`, `is_not_null`, `like`, `not_like`, `sql`

### `select_final` operations

`calc:arithmetic` and `bool:true|false` are value operations.
`cast:type`, `upper`, `lower`, `trim`, `round:N`, `abs`, `length`, `to_date:fmt`,  
`ceil`,  
`nvl:val`, `coalesce:val`, `lit:val`, `expr:sql`, `split:sep,idx`, `substring:start,len`,  
`when:op:val`, `then:...`, `else:...`

### Smart Sandbox
In interactive (non-prod, non-job) mode, source tables auto-resolve to `schema_XXXX.table`.  
Missing tables are shallow-cloned from the main schema (Databricks) or CTAS'd (local).  
Cache file `.skifer_user` must be in `.gitignore`.

```yaml
sandbox:
  missing_table: copy   # copy (default) | error
```

### RuleRegistry & rule kinds
```python
@RuleRegistry.register_rule()                      # kind="projection" (default)
def flag_high_value(df):
    return {"is_high_value": F.when(F.col("amount") >= 1000, 1).otherwise(0)}

@RuleRegistry.register_rule(kind="transform")      # escape hatch: df -> df
def custom_logic(df):
    return df.withColumn(...)

RuleRegistry.list_rules()    # list registered rules
RuleRegistry.list_loaders()  # list registered loaders
```
- `projection` rules return `dict[str, Column]`; consecutive ones are **fused into a single `select()`** by RulePlanner/RuleExecutor (avoids O(N²) Catalyst plan growth).
- `aggregation` rules sharing the same `groupBy` keys (via `agg_keys` attribute) are fused into one `groupBy().agg()`.
- `transform` rules run sequentially, never fused (opaque to the planner).
- Rules must be imported before calling any `engine.run_*` method.
- `engine.explain_rules(schema_dict)` prints a static redundancy report (OVERWRITE, SHARED_READ, DUPLICATE_EXPR, PHOTON_BREAKING, COMPLEXITY_HIGH) without executing anything.

### Governance
Authoring is strict by default: absent or boolean `allow_raw_sql: false` rejects `expr:`, the
`sql` filter operator, legacy custom SQL checks, loader `filter_expr`, and free-text MV schedules
before any namespace, sandbox clone, read, staging write, table write, or DDL. Only boolean
`allow_raw_sql: true` on the operator-controlled environment restores legacy syntax, with one
warning per affected run; it grants no connector capability. Inventory with `skifer lint [--json]`
and follow `docs/strict_authoring.md`.

### QueryResolver (agentic layer)
Builds SQL **only from names defined in semantic YAML models** — never raw SQL. Unknown names raise `SemanticQueryError` with Levenshtein suggestions.

### SemanticEngine
Catalog-first, lazy-loading: only `semantic_catalog.yaml` loads at startup; model YAMLs load on-demand and cache. Never pre-load all models.

### Project analyzer (`skifer analyze`) — Plan 43

Turns existing SQL (scripts, Databricks/Jupyter notebooks, `system.query.history`) into first-draft
Skifer pipeline YAML, shared rule stubs and partials/intermediate-table splits — **deterministic
first**: every structural decision comes from `sqlglot`-parsing the statement against the closed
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
across the corpus (fingerprinted the same `sha256:v1:` way as `adaptive/models.py`) and promotes them
to shared `RuleRegistry` rule stubs; a file without the `project_analyzer` managed-file marker is
never overwritten. `--enrich` (optional, needs a configured LLM provider) adds human-readable names
and descriptions only — never structure, the same allowlist-rejection discipline as
`SemanticBuilder.build_from_projection()`. `analyze parity` runs a draft into a disposable table and
compares it to the legacy table it is meant to replace, proof on real data rather than just on SQL
text. A construct this package cannot safely translate is always a named residue in the report,
never a silent drop or a guess.

### Metric candidates (Plan 44)

Une question que le catalogue sémantique ne couvre pas peut recevoir une réponse **non certifiée**
(`candidate_fallback: off|shadow|on` par environnement, `off` par défaut = comportement GenBI
inchangé à l'octet). `MetricCandidateAgent` fait proposer au LLM un `schema_dict` dans la grammaire
du pipeline — **jamais de SQL exécuté** —, le valide contre l'index de connaissance et le graphe de
domaine, le compile par `compile_select`, borne l'exécution et garde la métrique comme
**candidate** (fingerprint aux valeurs de filtre paramétrées : même besoin = même candidate). Le
fallback ne se déclenche jamais sur un refus de policy. `skifer candidates validate` juge cohérence,
fréquence (demandeurs comptés par pseudonyme HMAC, sans secret pas de comptage) et stabilité ;
niveau 1 = vue + metric view dans `<schema>_candidates`, tag `certification = CANDIDATE` ; niveau 2
= drafts `O_EXCL` sous `.drafts/` pour une PR humaine, certifiée par `semantic sync --promote`
(événement `certified`). Toute la logique d'arbitrage est dans `CandidateService` ; CLI et notebook
ne font que l'appeler. Historique de certification append-only. Drift = observation seule. Index de
connaissance : BM25 sans dépendance, dense/hybride via `[knowledge-embeddings]` ; D7 :
`knowledge_search_mode: null` → `hybrid` si `knowledge_embedding_model` est posé, `bm25` sinon.
Voir `docs/metric_candidates.md`.

### Tests
- `tests/parity/` exécute 24 cas sur Spark DataFrame, Spark SQL et DuckDB SQL, plus 8 pins de divergence ; toute promotion DuckDB exige un cas vert, avec une condition identique au motif de la matrice si nécessaire.
- LLM calls are always mocked; no live cluster, API key or network is needed.
- Spark, however, is **not** mocked everywhere: 246 tests run a real local Delta session
  (the `spark` fixture in `tests/conftest.py`, plus the examples), the other ~2200 use
  doubles. A test that builds a `F.col(...)` needs the fixture even when it only asserts
  a raised error — omitting it makes the test pass only next to its neighbours.
- The Spark-free tests run in ~27s, the whole suite in ~158s.
- One test file per module: `tests/test_<module>.py`.
- `examples/` is a deliverable, not illustration: `tests/test_examples.py` executes every
  `run.py` in a subprocess. Changing behaviour an example shows means updating the example.

### Totaux de contrôle certifiés (Plan 51.16)

Sur DuckDB et Spark, une entité attendue absente de la sortie place le run en
quarantaine. `skifer certification totals DATASET` lit les totaux du dernier run
promu avec `control_totals:read`, accordé à l’opérateur local.
`skifer certification verify DATASET --observed FICHIER.json` exige `contracts:read`
et rend le dataset, la date du certificat et le verdict. Codes de sortie :
0 (totaux ou `complete`), 3 (`partial`), 1 (erreur), 2 (usage).

## Development plans

When working in **plan mode** (designing an implementation before coding), always follow this workflow:

1. **Explore** the codebase to build a complete inventory of files and coupling points affected.
2. **Design** a phased plan with clear dependency ordering between phases.
3. **Write the plan** to `docs/roadmap/<feature>_plan.md` — this is the source of truth for implementation.
4. **Commit the plan** on the working branch before any code change.
5. **Wait for explicit user validation** before starting implementation.
6. **Implement phase by phase**, running `pytest tests/ -x --tb=short` after each phase.
7. **Each phase = one commit** with a descriptive message referencing the plan.

Plan documents live in `docs/roadmap/` and follow the naming convention `<NN>_<feature>_plan.md`.
The plan must include: context, phased steps with files to create/modify, risk assessment, verification strategy.

**Active plans:**

| Plan | Branch | Status |
|---|---|---|
| [Multi-plateforme](docs/roadmap/01_multi_plateforme_plan.md) | `multi_plateforme` | Abandonné — remplacé par le Plan 26 (produit Spark/Databricks uniquement) |
| [Prérequis GUI (Plan 11)](docs/roadmap/11_gui_framework_prerequisites_plan.md) | `feat/gui-client-planning` | Implémenté — PR en cours |
| [Stabilisation pré-prod (Plan 12)](docs/roadmap/12_stabilisation_preproduction_plan.md) | `main` | **Caduc.** Le plan patche `core/operations.py` et `backends/sql_base.py`, supprimés par l'aplatissement du Plan 26. Son objet — une injection SQL par interpolation dans les filtres Spark — est résolu et testé : plus aucun `F.expr(f"…")` interpolé dans `spark_backend.py`, et `sql_literal("O'Brien") == "'O''Brien'"` est épinglé. À archiver ou à réécrire contre le code actuel. |
| [Rule Engine Optimization (Plan 13)](docs/roadmap/13_rule_engine_optimization_plan.md) | `stabilize-and-fix` (mergé via PR #18) | Implémenté |
| [Sources externes déclaratives (Plan 14)](docs/roadmap/14_external_sources_plan.md) | `feat/external-sources` (mergé via PR #21) | Implémenté |
| [Sanitize modules restants (Plan 15)](docs/roadmap/15_sanitize_remaining_modules_plan.md) | `sanitize_code` (mergé via PRs #22/#23) | Implémenté |
| [JDBC sink (Plan 16)](docs/roadmap/16_jdbc_sink_plan.md) | mergé via PRs #25–#28 | Implémenté |
| [Optimisation core : fail-fast, IR, refactor engine (Plan 17)](docs/roadmap/17_core_optimization_plan.md) | mergé via PR #29 | Partiellement implémenté (lots 0, 1, 2.1–2.2) — reste repris dans le Plan 18 |
| [Suite optimisation core : reste plan 17 + correctifs revue (Plan 18)](docs/roadmap/18_core_optimization_followup_plan.md) | mergé via PR #30 | Implémenté |
| [MLflow Serving & Databricks deployment (Plan 19)](docs/roadmap/19_mlflow_serving_plan.md) | `feat/mlflow-serving` | **Implémenté** — les 6 phases sont sur le disque : `DatabricksProvider`, `serving/` + `_response_serializer.py`, `SkiferChatModel`, `scripts/deploy_to_databricks.py`, 43 tests, `CLAUDE.md`/`AGENTS.md` à jour. Le point 6.3 (entrées CHANGELOG) est sans objet : le package est arrivé dans le commit de release initial v2.0.0, où commence l'historique. Le 6.4 (`docs/databricks_deployment.md`) est marqué hors scope par le plan lui-même. |
| [Workflow multi-agents Claude/Codex/Antigravity (Plan 20)](docs/roadmap/20_multi_agent_workflow_plan.md) | `chore/multi-agent-workflow` | Protocole v1 validé (1er rodage OK ; review = Antigravity) |
| [Orchestration autonome + sous-tâches/routage modèle (Plan 22)](docs/roadmap/22_autonomous_orchestration_plan.md) | mergé `main` | Implémenté — Modèle B validé sur 3 cycles (between/not_between/ceil) |
| [Opérateur de filtre `between` (Plan 23)](docs/roadmap/23_filter_between_plan.md) | mergé via PR #44 | Implémenté |
| [Opérateur de filtre `not_between` (Plan 24)](docs/roadmap/24_filter_not_between_plan.md) | mergé via PR #45 | Implémenté |
| [Sous-transformations YAML `partials:` (Plan 25)](docs/roadmap/25_yaml_schema_partials_plan.md) | `feat/yaml-schema-partials` | Implémenté (phases 25.1–25.5) |
| [Recentrage Databricks : aplatissement Spark-only (Plan 26)](docs/roadmap/26_databricks_refocus_plan.md) | mergé via PR #52 | Implémenté |
| [Tables streaming — Structured Streaming natif (Plan 27)](docs/roadmap/27_streaming_tables_plan.md) | mergé via PR #53 | Implémenté (phases 27.0–27.6) |
| [Materialized views — SQL natif compilé + agrégations déclaratives (Plan 28)](docs/roadmap/28_materialized_views_plan.md) | mergé via PR #54 | Implémenté (phases 28.0–28.6) |
| [Agent-ready semantic layer — programme 10 features / 53 slices (Plan 29)](docs/roadmap/29_agent_ready_semantic_layer_program.md) | Toutes mergées : features 1/2/3 (PR #56), 0 (#57), 6 (#58), 4 (#59), 5 (#60), 7 (#62), 8 (#63), 9 (#64) | **53/53 slices — programme complet.** Les 10 features sont implémentées. Plans par feature : [`docs/roadmap/29_agent_ready_semantic_layer/`](docs/roadmap/29_agent_ready_semantic_layer/README.md) |
| [Scénario de développement de la bibliothèque (Plan 31)](docs/roadmap/31_lib_development_scenario.md) | `feat/plan31-f6-api`, empilée sur f1..f5/f7 | **Implémenté.** Les 7 features sont livrées : services, registre de métadonnées, gouvernance YAML, incidents/alertes, exécution async, API locale et audit de couverture. |
| [Refonte doc d'appropriation (Plan 33)](docs/roadmap/33_documentation_onboarding_plan.md) | mergé via PR #65 | Implémenté (phases A–D) — parcours d'onboarding exécutable, `examples/` testés, gouvernance transverse, site sans artefact interne |
| [Un exemple parlant par feature (Plan 34)](docs/roadmap/34_examples_per_feature_plan.md) | mergé via PR #68 | Implémenté (phases 0–6) — 18 exemples sous `examples/`, tous exécutés par la suite, chacun atteignable depuis la doc ; 3 défauts du code livré trouvés en les écrivant |
| [Câblage de la gouvernance : alertes et classification stricte (Plan 35)](docs/roadmap/35_governance_wiring_plan.md) | mergé via PR #2 | Implémenté (35.0–35.5) — registre des définitions de contrat, routage d'alertes à la publication, propagation de classification fail-closed |
| [Émetteur OpenLineage (Plan 36)](docs/roadmap/36_openlineage_emitter_plan.md) | mergé via PR #3 | Implémenté (36.0–36.4) — événements `RunEvent` allowlistés, émetteurs NoOp/InMemory/HTTP, émission best-effort à la publication et à l'écriture batch |
| [Durcissement best-effort et injection de paramètres (Plan 37)](docs/roadmap/37_best_effort_hardening_plan.md) | `fix/plan37-best-effort-hardening` (PR #4) | Implémenté (37.0–37.4) — chemins best-effort jamais bloquants sous `-W error`, `\` préservé à l'injection, exemples portables Windows |
| [Lineage du tracker : agrégats, jointures, intermédiaires (Plan 38)](docs/roadmap/38_tracker_lineage_plan.md) | — | **Pas encore un plan ; un point livré.** Le document ne contenait rien (ni fichier, ni branche, ni commit — lien mort) ; il porte désormais le **comportement mesuré**. Deux fail-open sont **fermés** : `aggregate:` produit maintenant du lineage, et l'arête d'une règle porte le nom publié par `select_final` plutôt que le nom interne de la règle — dans les deux cas, une colonne `pii` ne perd plus sa classification en chemin et `mode="strict"` peut l'attraper. Restent quatre points, qui demandent des décisions de conception : comment représenter un doute, si le tracker peut lire un schéma, comment séparer la condition de jointure du flux, et **si une source qualifiée (`ord.id`) est exécutable** — elle ne l'est aujourd'hui sur aucun moteur alors qu'elle est le seul remède à l'attribution par défaut et qu'`examples/23_openlineage` l'emploie ; un garde-fou épingle les deux moteurs ensemble en attendant. |
| [Skifer derrière un superviseur Genie (Plan 41)](docs/roadmap/41_genie_supervisor_plan.md) | `feat/plan41-genie-supervisor` | **Implémenté et vérifié en live (41.1–41.9)** — `SkiferResponsesAgent` (MLflow 3), Connect serverless, store de certification par catalogue, tags UC, `log_agent`, runbook `docs/databricks_supervisor.md`. Le superviseur n'accepte pas un endpoint de serving directement (pas de `tool_type` pour ça) ; contournement par fonction SQL UC + `ai_query`, documenté et testé. Bug `build_hub`/`config_manager` trouvé et corrigé en 3.0.2. |
| [Couche sémantique en metric views pour Genie (Plan 42)](docs/roadmap/42_metric_views_plan.md) | `feat/plan42-metric-views` | Implémenté (42.0–42.5) — `metric_views.py`, `SemanticEngine.publish_metric_views`, `skifer semantic metric-views`, page `docs/genie_metric_views.md`. Reste 42.6 (demo_sts bascule sur Skifer, hors dépôt) et la vérification live de `publish_metric_views` lui-même sur le workspace (42.0 n'a vérifié que le DDL brut). |
| [Project analyzer : du SQL existant aux pipelines Skifer (Plan 43)](docs/roadmap/43_project_analyzer_plan.md) | `feat/plan43-project-analyzer` | **Implémenté — 43.0 à 43.8 sont tous faits.** Corpus synthétique + parser + inventaire (43.0), `where:`/`where_groups:` post-jointure (43.1), mapper déterministe SQL → schema_dict + oracle de round-trip par `compile_select` + rapport + `skifer analyze --dry-run` (43.2), DAG de dépendances + découpage CTE/sous-requêtes en partials/tables intermédiaires/inline + `skifer analyze --dry-run --split` (43.3), fingerprints structurels + détection de motifs récurrents (règles partagées, divergences jamais arbitrées, sous-seuil jamais silencieux) + émission validée de drafts/stubs + `skifer analyze --emit [--out] [--min-occurrences] [--min-scripts] [--strict]` (43.4), run de parité données `ParityRunner`/`compare_tables` (table jetable, jamais la cible réelle ni la legacy) + `skifer analyze parity <draft.yaml> --against <fqn> --target-layer <layer> [--key col,…]` (43.5, `--target-layer` ajouté au-delà de l'esquisse du plan — requis par `run_process_to_table`) : 7/8 statements du corpus vérifient (05 et 07 résolus par le découpage), le 8e (`LAG()`) reste honnêtement bloqué ; sur le même corpus, `--emit` promeut `country` en règle partagée, trouve la divergence `net_margin`, et écrit 7 drafts + 1 stub. Les deux tests Spark de 43.5, initialement vérifiés par relecture seulement (pas de JRE local), ont depuis été réellement exécutés (JRE local installé) : la relecture avait raté un `filter:` mal placé dans un fixture de test (corrigé — aucun défaut côté `ParityRunner`/`compare_tables`), suite complète désormais verte avec Spark. Enrichissement LLM contraint optionnel (43.6) : `--enrich` sur `--emit` propose noms/docstrings de règles, descriptions de drafts et regroupements de fingerprints via JSON fermé (allowlist par clé, nom de règle proposé purement consultatif, jamais utilisé pour renommer) — additif au rapport JSON uniquement, no-op silencieux sans provider ; le corps de règle pour un fragment `needs_curation` reste un scope cut assumé (pas de fragment sûr isolable sans travail côté mapper). Front-ends notebooks (43.7, premier sous-point) : `skifer analyze` lit aussi un export Databricks `.py` (cellules `# MAGIC %sql` + appels `spark.sql(...)` littéraux scannés par `ast`) et un `.ipynb` (`%%sql` + `spark.sql(...)`), chaque statement gardant son origine fichier/cellule/ligne (`::cell:N` pour un ipynb, même convention de suffixe que 43.3) ; une f-string ou un argument non littéral est un `ExtractionResidue` nommé, jamais interpolé. Historique de requêtes (43.7, second sous-point) : `skifer analyze history --warehouse-id ID --days N` lit `system.query.history` via l'API Statement Execution du SDK Databricks, ne sélectionne jamais de colonne auteur/résultat, dédoublonne par fingerprint de contenu. Doc (43.8) : `docs/project_analyzer.md` (parcours guidé complet sur l'exemple 24), entrée `mkdocs.yml`, arborescence `analyzer/` et section prose dans `CLAUDE.md`/`AGENTS.md`. **Plan clos.** |
| [Metric candidates : répondre hors du semantic layer, puis certifier (Plan 44)](docs/roadmap/44_metric_candidates_plan.md) | mergé via PR #55 (plan) puis #33, #35, #36, #39, #41, #43, #44, #45, #46, #47, #53 (S00–S10) — `b4b3fe0` | **Implémenté** (S00–S10). R1 levé en live ; D7 tranché le 29 octobre 2026 (hybride e5-small si un modèle est configuré, BM25 sinon). Exemple `examples/25_metric_candidates/`, page `docs/metric_candidates.md`. |
| [Skifer multi-plateforme : cœur SQL-first, connecteurs, découpe (Plan 46)](docs/roadmap/46_multi_platform_plan.md) | `feat/plan46-multi-platform` (plan), `feat/plan46-46.0-foundations` | **Implémenté (46.0–46.7).** Écarts : 46.6 a été livré sans run d'intégration Snowflake réel ; la suite du découpage des wheels relève du Plan 47. |
| [Frontières des wheels, contrat de connecteur partagé, durcissement du compilateur (Plan 47)](docs/roadmap/47_wheel_boundaries_plan.md) | PRs [#60](https://github.com/morzu117/skifer/pull/60), [#61](https://github.com/morzu117/skifer/pull/61), [#62](https://github.com/morzu117/skifer/pull/62), puis `feat/plan47-d-docs` | **Implémenté (47.0–47.21).** Durcissement du compilateur, contrat/orchestration/kit de conformité v1 partagés, frontières des wheels par rôle et plateforme, puis documentation synchronisée. Connecteurs : `skifer-duckdb` PR #1 et `skifer-snowflake` PR #1. |
| [Skifer sur Microsoft Fabric : cible T-SQL, connecteur `skifer-fabric`, moteur sur Lakehouse (Plan 48)](docs/roadmap/48_fabric_plan.md) | `feat/plan48-a-core-tsql` (lot A), `feat/plan48-b-connector` (lot B local) | **Lot A implémenté ; lot B implémenté hors ligne dans le dépôt local `skifer-fabric`, non poussé et non publié.** Les lots C et D restent bloqués par l'accès Fabric ; aucun Warehouse réel n'a été exécuté et D4 interdit la publication avant 48.9. |
| [Skifer agnostique de la plateforme : même contrat pour Databricks, composition neutre, gouvernance portable (Plan 49)](docs/roadmap/49_platform_agnostic_plan.md) | `feat/plan49-m3` | 49.0–49.12 implémentés. M0 corrige les contrôles existants, M1 qualifie le warehouse (PR #75 ouverte), M2 livre la liaison opérateur et la CLI (PR #76 ouverte). M3 et sa clôture documentaire sont sur `feat/plan49-m3`. Le pilote 49.11 est dans `skifer-duckdb`, branche poussée `feat/plan49-49.11-certified`, en attente de PR. |
| [Écrire un projet Skifer : no-SQL strict, point d'entrée unique, kit pour l'IA et l'humain (Plan 50)](docs/roadmap/50_authoring_kit_plan.md) | `docs/plan50-usage-kit` (plan, empilée sur le Plan 49) | **Proposé le 4 décembre 2026 ; décisions D1 – D7 arbitrées les 4 et 5 décembre — plan clos, aucun code écrit ; premier point : 50.1.** Cadrage arrêté : no-SQL strict par défaut dans la bibliothèque, `sql:` sémantique intact, aucune cible nouvelle. 12 points en quatre jalons : J1 premier exemple public corrigé et mesure de base des agents ; J2 politique du langage centralisée, check déclaratif `custom_checks[].violations`, contrôle statique des règles, `skifer lint`, puis bascule du défaut ; J3 `open_project()` / `run_from_yaml()` / `preview()` sur la liaison de 49.7, la plateforme étant désignée par une variable non commitée `SKIFER_PROVIDER` et un bloc `providers:` de `config.yaml` ; J4 `skifer guide`, `skifer init` et campagne Claude Code + Codex. J1 et J2 ne dépendent d'aucun point du Plan 49. Élaboré en binôme Claude + Codex `gpt-6.2-astra`. |
| [Liaison Atlas ↔ Skifer : contrat d'export, sens protégé par le moteur, certification liée à la définition (Plan 51)](docs/roadmap/51_atlas_liaison_plan.md) | `docs/plan51-atlas-liaison` | **Proposé le 9 décembre 2026, relu par le lab (PASS), décisions D1 – D9 arbitrées (recommandations retenues).** Aucun code ; implémentation par une chaîne séparée. |

## Key files

| File | Purpose |
|---|---|
| `config.yaml` | Runtime env config (catalog names, env priority, sandbox options, default `params`) |
| `semantic_catalog.yaml` | Index of all semantic models (auto-updated by SemanticBuilder) |
| `CHANGELOG.md` | Release notes — always update `[Unreleased]` section |
| `pyproject.toml` | Build config + optional dep groups |
| `.skifer_user` | Auto-generated user suffix cache — add to `.gitignore` |
| `docs/roadmap/*_plan.md` | Development plans — source of truth for implementation |

## gstack

Use /browse from gstack for all web browsing. Never use mcp__claude-in-chrome__* tools.
Available skills: /office-hours, /plan-ceo-review, /plan-eng-review, /plan-design-review,
/design-consultation, /design-shotgun, /design-html, /review, /ship, /land-and-deploy,
/canary, /benchmark, /browse, /open-gstack-browser, /qa, /qa-only, /design-review,
/setup-browser-cookies, /setup-deploy, /retro, /investigate,
/document-release, /document-generate, /codex, /cso, /autoplan, /pair-agent, /careful, /freeze,
/guard, /unfreeze, /gstack-upgrade, /learn.

**Memory and code index (aid).** Phase pages, cross-project lessons and the structural
index go through the local `aid` daemon: MCP tools `memory_*` / `index_*` for the main
agent, the `aid mem …` and `codegraph` CLIs otherwise. The « Chaîne agent » block below,
rendered by `/sync`, is the reference for how to call them and when.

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
