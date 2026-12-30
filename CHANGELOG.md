# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).


## [Unreleased]

### Documentation

- Plan 51.10–51.14 — The acceptance runbook replays the historical view path with `--construction view` and adds step 8: a variant export, the gabarit causes table, the four demo KPIs exported as strict pipelines and the two-compiler comparison on the published DuckDB file, plus the read-only Fabric probe. Plan 51 tracking marks 51.10–51.14 delivered.
- Plan 51.17 — The acceptance runbook now ends with Atlas checking the served table against its Skifer certificate (`atlas certificate check`): certified, covered and complete, then expired and partial. Example 29 accepts `ATLAS_EXPORT` (replay a fresh `atlas export`) and `RECETTE_DUCKDB` (keep the published DuckDB file); without them its run is unchanged.
- Plan 51 — Added a runnable DuckDB example for the Atlas export and a two-repository acceptance runbook covering fiscal revenue, audience publication, last scores, query-time completeness and provenance. The example reads January under the published revenue certificate, then verifies refusal before SQL after changing the delivered view and updating its manifest hash.
- Plan 49.12 — Documented warehouse qualification, governed reads and certified publication guarantees by surface, and synchronized the package maps and Plan 49 status.

### Breaking

- Plan 49.7 (part B, D5) — API sessions use the operator’s startup configuration. Alternate `config_path` and request-supplied `force_env` now return HTTP 400. Semantic queries and Spark jobs share the active binding and certification store. `DELETE /session` closes the binding.

- Plan 49.4 (part A, R2) — when a catalog qualifies the table, the direct semantic engine constructor accepts a short-key certificate only if promotion history confirms the exact physical target. Third-party stores without promotion history must key certificates by the fully qualified table name.
- Plan 49.6 (part A) — Direct users of `pip install skifer-databricks` who use workspace helpers, Unity Catalog mirroring, query history or metric views must install `pip install 'skifer-databricks[services]'`. The bare distribution now installs the SQL DB-API driver and language core. Existing `skifer[databricks]` and serving installations retain their helpers.
  Governed calls that need a missing platform module now name `skifer-databricks` and give the install command for metric views or serving. Packaging tests check that serving includes every services requirement verbatim.
- Plan 50.7 (part B) — every engine entry (process-to-table, materialized view, split, union, streaming, preloaded DataFrames) checks the authoring policy before any effect (no namespace, clone, read, staging or DDL on refusal); a waiver never grants a capability to a target; migration guide in `docs/strict_authoring.md`.
- Plan 50.7 (part A) — strict authoring by default: only `allow_raw_sql: true` (boolean) on the operator's environment, or `allow_raw_sql=True` on a pure function, restores the legacy behaviour, with a warning per run that actually uses author SQL; run `skifer lint` to inventory what breaks and migrate those gates.

### Changed
- Releases now go through a version PR. Publication requires a successful SSH-signed VPS verdict for the merged commit on `main`.
- Plan 51 — Refreshed the revenue fixture from Atlas `2ff1870` and pinned `skifer-duckdb` to `c86de9e` so the recette example reads the promoted certificate’s `run_id` and verifies completeness decisions against the published table.
- (Plan 51.6 B, tests and fixtures) Replaced the reconstructed revenue fixture with the six DuckDB files from Atlas `contrat-moteur` at `d3a57c3`. The project extension supplies the segment join. Tests retain the revenue and headcount expectations and exercise R1–R15 against the export.
- (Plan 51.9 B) The synthetic skifer-atlas#270 fixture now computes each ticker’s last daily score from raw cycles with a compiled YAML pipeline and an explicit `cycle_id` tiebreaker. DuckDB reproduces the six reference rows and both daily metrics.
- (Plan 51.4 A) Broadened `atlas-export/v1` to accept non-monetary KPIs without entity currencies, empty date-column lists for views without calendar date comparisons, and calendars without a grain or join relation for definitions without a temporal node. A single-entity KPI can append its entity dimension after the output grouping columns. Previously valid exports remain valid.
- (Plan 51.8 B) Atlas `combine_results` totals in queries and semantic views return NULL when a group lacks an expected entity or any raw metric value is NULL. A single entity `in` filter selects the expected subset. Grouping by entity or pinning it with `eq` retains per-entity aggregation.
- (Plan 51.8 A) Atlas models must link their export through `metadata.atlas_manifest`. The engine checks R8–R10 on load. Group by the entity dimension or pin it with `eq` when querying a `union_rows` metric.
- (Plan 51.8 A) Metric view publication now refuses Atlas metrics and all `non_additive` metrics. Migrate consumers of existing metric views to governed semantic queries or semantic views at the permitted grain, then retire the old metric views.
- (Plan 51.8 A, re-dev 1) The Atlas manifest loader also enforces the closed shape of `last_value` (relation, `order_by` identifier, `as_of: period_end`) instead of accepting any value.
- (Plan 51.8 B, re-dev 1) An empty `in` filter on the entity dimension of a `combine_results` metric is refused before SQL instead of compiling to an always-false predicate.
- (Plan 51.7) Atlas-delivered semantic models require explicit metric additivity at load time. `non_additive` metrics are now refused above their declared grain even without a join; migrate by grouping at the grain, pinning every grain dimension with `eq`, or materialising the metric at the target grain.
- (Plan 51.7, re-dev 1) A `non_additive` metric whose declared grain names an undeclared entity, or a key column exposed by no dimension, is refused with its own message instead of matching a homonym dimension.
- (Plan 51.5) Atlas calendar manifests now point to one hashed engine calendar file; declared-grain calendars enforce complete contiguous periods and the timezone of the dimension actually bounded (including joined models), with timestamp period bounds rendered on the date part, while historical calendar and semantic-model v1 acceptance remain compatible.
- Plan 49.10 (part A, re-dev 1) — The certified publication kit probes uncommitted replacement visibility, recovery and independent writer conflicts. Spark requires external writer serialization, checks validation ownership and enforces the original predecessor on replay.
- Plan 50.16 (re-dev 1) — Script lint checks SQL clues to avoid flagging prose and recognizes concatenations and bytes literals.
- Plan 50.16 — Projects that previously passed `skifer lint` can now receive `script.raw_sql` errors for SQL statement strings in Python helpers or scripts and for string predicates in `.filter()` or `.where()`. These findings are warnings only when every declared environment enables the raw SQL waiver.
- Plan 50.14 — The generated orders notebook runs from a clean project copy. Opening a DuckDB or Spark binding prepares its missing source table from the packaged CSV and reuses an existing table.
- Plan 50.9 (part B, re-dev 5) — The generated Spark factory uses the public `skifer.services.binding.open_spark_binding(config_path)` API. Run `skifer init --update` to refresh an unmodified starter.
- Plan 50.9 (part B, re-dev 4) — Generated projects declare Spark and DuckDB. The orders notebook reads a source prepared from the packaged CSV through a bronze YAML pipeline on Spark or the Python relation API on DuckDB.
- Plan 50.10 — The public quick start uses the installed authoring kit to prepare, edit and publish orders locally on DuckDB. Example 28 runs the generated pipeline on the same input with local Spark and DuckDB.
- Plan 50.9 (part B, re-dev 2) — `open_project()` opens the nearest ancestor project (including the current directory). Explicit roots retain their meaning. Provider factories in the trusted project take precedence over installed modules without changing `sys.path`. The generated orders notebook again uses the §5.2 example directly.
- Plan 49.8 (part B) — Candidate validation, arbitration, reference sets, evaluation and drift use the project binding and resolved stage.
- Plan 49.8 (part A) — `knowledge sync` opens the operator-selected project binding and indexes semantic models on SQLite without Spark. Requests for unavailable Unity Catalog access or Delta storage fail before the knowledge store is opened.
- Plan 50.8 (part B) — SQL project runs select overwrite or append through the keyword-only `mode` argument. Spark checks every declared rule module belongs to the project before importing any of them.
- Plan 49.7 (part A, D5) — Factory failures discard the original exception. Closed bindings reject fresh connector method lookups. Document operator control of the startup root, serialized operations and the lifetime of nested resources.
- Plan 49.6 (part C, D4) — Qualified warehouse reads, ordinary views and 39 three-way parity cases on a real SQL warehouse. Append and overwrite remain refused because the caller-transaction conformance check failed on its default Delta marker table.
- Plan 49.6 (part B) — Document caller ownership of warehouse result cursors and reject semicolons in view names before execution.
- Plan 49.4 (part B) — connectors publish ordinary semantic views using their own DDL. Metric view publication requires the Databricks dialect, including dry runs.
  Ordinary view publication validates the view name, target schema and catalog before model resolution or certification lookup. Hyphenated Unity Catalog names remain supported.
- Plan 49.4 (part A) — the semantic engine infers the connector SQL dialect and rejects conflicting overrides.
- Plan 49.3 (part A) — CI exercises candidate wheels with the pinned DuckDB connector, checks semantic evidence and publishes a fingerprint manifest.
- Plan 50.13 (part B, analyzer) — simple arithmetic projections translate to verified `calc:` operations. The emission report identifies divergent formulas for the same output.
  Divisions marked typed by the source dialect require curation.
- Plan 50.12 (D8) — the three filter forms (compact string, entry, mapping) now give the same result: filter values are rendered as text literals and compared in the column's type, on compiled SQL and the Spark DataFrame path; materialized views whose entry-form filter carries a YAML number are recreated once.
- Plan 50.5 (part B) — the builder and rule snippets never produce author SQL; `write_pipeline`/`write_rule` validate against the project environment's `allow_raw_sql` before writing; candidate restrictions cannot be relaxed.

### Fixed

- Issue #83 — A filter whose YAML value is a number with a decimal point (`{operator: greater_than, value: 9.5}`) is compared numerically again on compiled SQL and the DataFrame path. Sent as text since Plan 50.12, the bound was rounded to an integer column's type: on 9, 10 and 11, `> 9.5` kept only 11 on DuckDB. Integers, booleans and strings, including the compact form `qty:greater_than:9.5`, still compare as text. On a text column, quote a decimal value. The definition hash of a materialized view with such a filter changes once.
- Plan 51.13 A/A′ — Certified DuckDB publication accepts a direct DATE-to-DATE field cast feeding fiscal or civil periods. Skifer checks the source type before writing and reports the verified identity as `cast:date_identity`.

- Certified Spark publication creates its `_skifer_staging` and `_skifer_quarantine` schemas in the catalog of the published table. They were created in the session's current catalog, so publishing to another Unity Catalog catalog failed with `SCHEMA_NOT_FOUND`.

- Parallel tasks can make their first certified publication into a catalog that has no registry yet. Each task tried to create the same registry table, and the losers failed with `TABLE_OR_VIEW_ALREADY_EXISTS`. The certification, incident and semantic usage tables are now created before the first write, and a lost creation race is ignored once the table exists.

- Incidents recorded at the same moment by parallel tasks no longer get lost on Delta. The second write failed with `ConcurrentAppendException`, and the publication only logged a warning. The store now reads the current state again and retries. The write itself also refuses to open a second incident for a check that already has one, or to change a resolved incident.

- Derived metric division casts the aggregate numerator to floating point, including on Fabric. Fanout checks cover every component.

- Certified dependencies require the source reader’s table resolver. Spark checks the physical read target before provisioning its sandbox.

- Checked joins reject a required check with no one-side and count only fully non-null join keys on Spark and SQL targets.

- Plan 51.16 — Control-total verification now checks every expected entity and limits each subject to five comparisons per dataset and promoted run in the service process. The API rejects bodies over 64 KiB before JSON decoding and rejects observations with excess entries.
- (Plan 51.9 B) The output projector preserves the declared entity when `select_final` uses an `add_columns` result. Projecting such a column previously raised a `TypeError`.

- Plan 51.8 (part C, re-dev 1) — `SemanticEngine` now matches environment keys case-insensitively for certification and view creation. Previously, a key such as `PROD` could be ignored, silently defaulting certification to `off` and views to `semantic_views`. After upgrading, a policy declared under an uppercase or mixed-case key takes effect, so `enforce` can deny previously accepted queries. Views use the schema configured under that key.

- Plan 51.8 (part C, re-dev 2) — A blank YAML environment block such as `local:` is read as an empty block by `ConfigurationManager` and `SemanticEngine`, without rewriting the loaded configuration. It previously failed with an `AttributeError` or `TypeError` during environment detection or Group output validation.

- Plan 49.9 — Null, volume and violation counts accept integral driver types and whole-valued decimals, returning a Python `int`.

- Plan 49.9 — An empty aggregate response previously counted as zero for `NullCheck` and `VolumeCheck`. Both now report `ERROR` for malformed scalar results. An empty table still yields a valid zero count.

- Plan 50.9 (part B) — Notebook project discovery recognizes Skifer configuration keys and respects repository and home-directory boundaries. Local factory lookup validates each module segment before constructing a path.

- Plan 50.9 part B — the generated orders notebook opens its project databases from subdirectories and the DuckDB factory names the install command when the connector is missing.

- Plan 50.9 (part A) — `skifer.authoring.pipeline_schema_json()` generates the pipeline schema on demand on all platforms. The installed guide links to the public documentation on GitHub.

- Plan 49.8 (part B) — Level 1 promotion requires the Databricks dialect for Unity Catalog tags even when metric view publication is disabled.

- Plan 49.8 (part B) — Level 1 checks ordinary view and requested Unity Catalog services before measuring stability or publishing. A missing capability leaves the candidate, catalog and index intact. Historical `knowledge sync --config` resolves local artifacts against the specified project.

- Plan 49.7 (part B, re-dev 1) — Pipeline writes reserve startup filenames across case variants and file aliases. Closing or expiring a session immediately revokes the binding while an active job drains. Session-backed quarantine and incident reads materialize before releasing the binding.
- Plan 49.4 (part A) — semantic queries, certification checks and agent evidence use the same connector-resolved table identities. Historical short-key registry entries require a matching recorded target when a catalog qualifies the table.
- Plan 49.4 (part A, re-dev 1) — the connector resolves explicit dependencies, including candidate sources, before certification lookup and rejects malformed `resolve_fqn` results.
- **Plan 49.2** — `sink.type: delta` now requires a connector-guaranteed Delta
  write for the requested mode and destination; remove `sink` to publish a native table.
- **Plan 49.1 re-dev 1** — legacy revalidation records nothing unless the
  supplied definition and staging identity match the append-only run identity.
- **Plan 49.1** — certified publication refuses to promote a run whose validation
  is incomplete; legacy runs are revalidated from staging only when the exact
  check specification is supplied.
- **Plan 49.0** — `SemanticEngine.create_view()` rechecks certification on every
  dataset of the compiled plan and refuses a persistent view that would capture
  a consumer row policy.
- Plan 50.7 (part A re-dev 1) — legacy author SQL emits one correctly counted warning per public run; dialect-capability refusals, materialized-view legacy coverage, and private loader-argument validation are restored.
- Plan 50.6 (re-dev 1) — `skifer lint` converts every pipeline, policy, Python-analysis, and unreadable-notebook failure into a diagnostic and localizes partial violations from structured policy metadata.
- Plan 50.3 (part B re-dev 1) — legacy observability custom checks require only `sql` in the published JSON Schema, matching `parse_schema`.
- **Plan 50.3 (part A re-dev 1) — legacy `custom_checks[].sql` entries remain
  valid without a `name`, and strict raw-SQL refusal is propagated by monitors.**
- **Plan 50.2 (part B re-dev 1) — structured `cron` schedules now reject every
  foreign key, with regression coverage for literal safety and canonical rendering.**
- **Plan 50.2 (part A re-dev 1) — strict authoring now preserves author-visible
  YAML operation paths when checking parsed IR, with full gate-equivalence coverage.**
- **Plan 50.0 — post-campaign grader fixes.** Regrading uses clean project copies and value-based comparisons without rerunning agents.
- **Plan 50.0 — campaign pilot harness fixes.** Claude Code keeps its `aid` authentication while
  both trial agents start without MCP servers, and Python prose/docstrings no longer trigger the
  authored-SQL detector.
- **Plan 50.1 — the public quick start now runs as shown.** The README, getting started guide,
  and example 01 document `setup_notebook` and that `run_from_yaml` returns the `run_id`; projection
  rule examples now return `dict[str, Column]`.

### Added

- Plan 51.13 A′ — Pipeline `calendar_period` supports the built-in Atlas `civil` calendar at day, ISO week, month, quarter and year grain. Civil pipeline exports require no calendar artifact.

- Plan 51.14 A — `compile_export` binds the delivered model to the compiled bridge only through a single unaliased reference and re-parses the assembled statement, instead of trusting a positional splice.

- Plan 51.14 A — Added offline Atlas export compilation with join prechecks, grain-level KPI SQL and installed Skifer/SQLGlot versions. Fabric renders simple composite left/inner join projections with explicit predicates.

- Plan 51.13 A — Added strict pipeline `calendar_period` mapping on Spark and compiled SQL, with validated fiscal calendars included in definition hashes.

- Plan 51.12C — Aggregate-first derived semantic metrics inherit component service checks and attest their definitions. Atlas verifies expressions under R16.

- Plan 51.12B — Verify versioned source products before reads and record promoted dependencies in the downstream contract.

- Plan 51.12A — Composite join keys and optional cardinality checks on resolved batch sources before publication.

- Plan 51.16 — Certified DuckDB and Spark publications quarantine the stage if any entity declared in `contract.completeness` is missing. The local API and CLI read per-entity totals from the last promotion with `control_totals:read`. Readers with `contracts:read` can submit observed counts and receive a `complete` or `partial` verdict.

- Plan 51.15 — Certified Atlas publications bind the verified export, build level, target dialect and execution engine version to the stored contract. `skifer.observability.get_certified_provenance(store, dataset)` reads the attested Atlas commit, exporter, KPI definitions, artifacts and engine version from the latest promotion. Queries recheck the export digest before SQL and report `PROVENANCE_CHANGED` on drift or malformed provenance, including older digest-only records. Evidence names each certified source’s build level and target.

- Plan 51.6 C — Projects can add foreign entities and joins to a delivered semantic model in a sibling `<stem>.extend.yaml`. The engine reloads edited extensions on model access, and `skifer semantic validate --schema` checks the extension with its model and any supplied join targets.

- (Plan 51.6 A) `skifer atlas check-export DIR [--json]` validates the packaged `atlas-export/v1` schema and checks cross-file rules R1–R15 for Atlas CI. With `--json`, the report is `{"valid", "error", "violations"}`: `error` names a technical failure (unreadable file, schema violation, missing extra) so a CI reading stdout can tell it from a rule violation.
- (Plan 51.9 C2) Atlas semantic queries apply the certification policy to open or underfilled periods in the selected entity and time scope. Warning evidence identifies affected pairs while row counts stay private.

- (Plan 51.9 C1) Certified publication records private row counts by expected entity and observed period from the optional `contract.completeness` block. The Atlas export fixture checks the bridge against the manifest with R15.

- (Plan 51.9 B) Atlas manifest metrics can declare a positive rank `k` and `direction` in `last_value`, defaulting to 1 and `desc`. Export rule R14 checks the model relation, pipeline build path, rank and first ordering pair against the model pipeline’s `keep_rank`.

- Plan 51.9 A — `keep_rank` selects row `k` per entity with a declared tiebreak before projection or aggregation. Spark DataFrame and all four SQL targets implement the operation. Fabric follows T-SQL partition equality for trailing spaces.

- (Plan 51.4 B) Added the second Atlas contract fixture from skifer-atlas#270. In-memory DuckDB tests check daily last-score averages and distinct ticker counts against the author’s expected values, and verify that unsafe aggregations fail before SQL execution.

- (Plan 51.8 C) `SemanticEngine.publish_group_output` publishes an Atlas query to one table per declared audience on a single provider. The engine checks entity entitlements and all source relations before overwrite. Operators grant read access to each audience table.

- (Plan 51.3) Added the strict `atlas-export/v1` schema, reconstructed manifest and calendar fixture, with cross-file rules R1–R13 proven by isolated mutations, including timezone comparisons anywhere in a view and case-folded artifact-path uniqueness, plus documented integration guarantees.

- Plan 49.10 (part B, D6) — `publish_certified` validates extracted pipeline checks before staging, records complete validation evidence and returns the promotion or quarantine outcome. Spark uses its historical monitor and connector publishers can use the portable null and volume checks. After staging, publication failures trigger idempotent cleanup and propagate the original exception. The publisher now validates the caller's certification store before reading the predecessor or staging the run.

- Plan 49.10 (part A, D6/D7) — The governed wheel adds the optional `CertifiedPublisher` protocol, its reusable publication conformance suite and the explicitly non-atomic historical Spark adapter.

- Plan 49.9 — Connector evaluation and pre-staging contract validation for `NullCheck` and `VolumeCheck`, with Spark and DuckDB parity coverage.
- Plan 50.15 — `skifer lint` warns when a provider recorded by `skifer init` is missing from `config.yaml`. Selecting an unknown provider lists the declared provider keys in sorted order.

- Plan 50.9 — Run the CLI with `python -m skifer` when the `skifer` console script is outside your `PATH`.

- Plan 50.11 part A (D7) — The authoring harness freezes the Plan 50 wheels and pinned DuckDB connector, initializes fresh B projects, and pairs tasks 1 and 3 with instruction-free controls. Both conditions use A’s client invocation and record guide invocations in a per-trial journal at the evaluated Python entry points.

- Plan 50.9 part B (D6) — `skifer init [DIR]` creates an offline starter project. `--update` preserves project instructions and editor associations and reports managed-file conflicts before writing.

- Plan 50.9 (part A) — `skifer guide` prints the installed version and offline authoring guide. The wheel also ships the pipeline JSON Schema and shared agent instructions.

- Plan 50.8 (part B, D1) — Publish and preview from the same notebook on local Spark and DuckDB. Project runs return their run ID and physical destination. Spark projects can declare their rule modules in configuration.

- Plan 50.8 (part A, D1) — notebooks can open an operator-selected project with `open_project()` and preview up to 1,000 rows from its resolved destination.

- Plan 49.7 (part A, D5) — Python callers can open an operator-selected binding outside HTTP, resolve destinations and use bounded connector reads. Closing a binding invalidates its operations and releases owned resources.
- Plan 49.6 (part B) — Added `DatabricksWarehouseConnector` for borrowed SQL warehouse DB-API connections. Bounded reads, catalog inspection and ordinary view DDL are tested offline. Table publication is refused pending live qualification.
- Plan 49.5 (D3) — `preflight` and the offline `skifer capabilities` command report portable action refusals, per-call conditional capability acceptances, rendered SQL and pending destination checks.
- Plan 49.3 (part B) — byte-exact Databricks SQL baselines, three-route column order and type checks, duplicate and NULL multiplicity, and a pytest guard for live surface qualification.
- Plan 50.13 (part A, D9/D10) — `calc:`, a closed arithmetic grammar (numbers, columns, + - * /, parentheses, unary minus) parsed and re-rendered by Skifer, and `bool:true|false`; neither is author SQL.
- Plan 50.6 — `skifer lint [ROOT] [--json]`: a strict inventory of author SQL (pipelines, partials, rules, scripts, notebook cells) and portability warnings, without importing or running the project; exit 0/1/2.
- Plan 50.4 (part B) — with `allow_raw_sql: false`, a selected rule or loader whose static verdict is `rule.raw_sql` or `rule.unverifiable` is refused before any read, partials included (default unchanged).
- Plan 50.4 (part A) — static rule policy (`skifer.core.rule_policy`): three verdicts
  (compliant, `rule.raw_sql`, `rule.unverifiable`) without importing project code;
  measurement published before any refusal.
- **Plan 50.3 (part B) — the published JSON Schema covers `observability`;
  connector publication refuses observability checks it cannot evaluate; the engine
  warns, before writing, about declared checks that will not run without a monitor.**
- **Plan 50.3 (part A) — declarative `observability.custom_checks[].violations`
  (filter grammar, AND) with inclusive `max_violations`, counted and
  quarantine-marked with one predicate; malformed scalars are `ERROR`; explicit
  `allow_raw_sql=` switch for the legacy custom SQL check (default unchanged).**
- **Plan 50.2 (part B) — structured MV `schedule` ({every, unit} / {cron, timezone})
  with a canonical definition hash, and a declarative `filter` for
  `load_generic_explode_union` applied before the explode.**
- **Plan 50.2 (part A) — shared authoring policy (`skifer.core.authoring_policy`) with
  localized `authoring.raw_sql` issues; opt-in through `allow_raw_sql=` on the loader,
  compiler, and runtime, with the default unchanged.**
- **Plan 50.0 (part B) — authoring campaign runner, frozen condition template, and evaluation
  protocol.** Installed-wheel preparation, no-effect dry runs, isolated agent trials, archives,
  and threshold reports make condition A reproducible (aucune campagne jouée).
- **Plan 50.0 (part A) — authoring evaluation cases and grader.** Six deterministic
  public/holdout authoring cases, pure frozen oracles, static no-SQL checks, isolated local
  execution, and reference/adversarial fixtures provide measurement tooling without changing
  the library.
- **Plan 48.17 (partial) — document the offline Microsoft Fabric target.** The new
  integration page distinguishes the three Fabric surfaces, the closed T-SQL render guard,
  its matrix with no `Supported` capability, and the unpublished local `skifer-fabric`
  connector. It also records transit-table publication and the open H1–H15 assumptions.
  Example 27 compiles bracket-quoted T-SQL, reports motivated conditions, and exercises two
  named refusals without a driver or connection. Nothing has run against a Warehouse, and
  the connector stays unpublished until the real 48.9 run passes.
- Plan 48.3: make the connector conformance kit prove declared read-only and
  partial-write capabilities, with an overridable fixture seeding hook; refusals
  now preserve known target schemas and caller transactions, append-only
  connectors exercise every write branch, and capability-dependent behavior
  flags and view checks preserve existing connector verdicts.
  Connectors may override caller transaction statements for platform-specific SQL.
  Refusals are inspected inside the caller transaction before rollback, and every
  connector declaring overwrite must preserve a seeded target and its schema when
  the source query fails.
- **Plan 48.2 — Fabric capabilities now carry motivated T-SQL boundaries.** The
  Fabric column explicitly refuses non-portable raw Spark SQL, split, date parsing,
  first/last aggregates, and Spark backslash LIKE semantics; it records reviewed
  conditions for casts, trailing-space comparisons and distinct counts, integer
  aggregate overflow, text and numeric semantics, approximate distinct counts,
  LIKE patterns, substrings, and every join shape. The 24-case probe now confronts
  the capability report with compilation, and direct render-guard tests cover six
  `to_date` forms and indexed splits. No capability is promoted to `Supported`
  before execution on a Fabric Warehouse; HAVING over a measure alias remains an
  explicitly tested guard-only refusal pending a rewrite-or-refuse decision.

### Tests

- Plan 50.11 part A (D7) — Deterministic authoring checks cover hidden-data errors, Spark fallback on a SQL binding, provider-dependent notebook or YAML selection, and human instruction preservation. B and its control support a fake-client selfcheck. Historical A verdicts can be regraded into a separate directory.

### Changed
- Plan 50.5 (part A) — `skifer analyze` no longer emits author SQL: an untranslatable expression is a blocking `needs_curation` residue naming the expected column, generated rule stubs are Column rules or inert, every written draft passes the strict authoring policy, and the round-trip oracle takes its policy as an argument.
- **DuckDB 2 connector compatibility.** The reference connector now consumes every
  command result before reusing its connection, as required by DuckDB 2, while the
  development dependency supports the tested `>=1.5.6,<3` range.
- **DuckDB 2 rounding divergence is explicit.** `op:round` is now `Conditional` on
  DuckDB: executed parity remains green for `DECIMAL`, while DuckDB 2 rounds the
  binary `DOUBLE` value `2.675` to `2.67` where Spark rounds its decimal
  representation to `2.68`. The version-aware divergence pin also documents that
  DuckDB 1.5.x still returns `2.68`; the supported range is `>=1.5.6,<3`.
- **Connector conformance checks remain active under optimized Python.** The shared
  runner-independent kit now uses explicit `AssertionError` checks instead of
  `assert` statements, so faulty connectors are still rejected under `python -O`,
  with actual and expected values included in equality failure diagnostics.
- **Connector publication now refuses sink target overrides.** `publish()` rejects
  `sink.schema` and `sink.table` before compilation or any connector call because
  its explicit FQN is authoritative, and rejects non-mapping sink declarations;
  use `SkiferEngine` when YAML controls the target.
- **Agentic chart exports now use bounded row reads.** `GenBIAgent` plots at most
  10,000 rows by default (configurable with `chart_row_limit`), marks truncated
  chart titles, persists the truncation state in session history, and avoids reading
  chart rows when Matplotlib is unavailable.
- **Plan 47 follow-up — bounded row reads reject duplicate column names.**
  `RowsContract` and its conformance kit now require `fetch_rows()` to raise
  `ValueError` before reading results whose platform-returned column names contain
  exact duplicates, preventing silent data loss when rows are converted to dictionaries.
  The Spark connector and DuckDB reference connector implement the check. External
  connectors (`skifer-duckdb` and `skifer-snowflake`) must implement this requirement
  to continue passing the conformance kit; their updates will follow.
- **Plan 47 follow-up — legacy batch write semantics are explicit.**
  `SparkBackend.write_table()` now refuses every mode except `overwrite` instead of
  silently ignoring it. Its legacy empty-result behavior is retained and documented:
  the write is skipped with a logged warning and an existing target keeps its rows,
  unlike contract-v1 `SparkConnector` publication, which publishes the empty result.
- **Plan 46.7 — migration note for the four wheels published in 4.2.0.** The 4.2.0
  release introduced `skifer-core` for the Spark-free SQL language and connector
  contracts, `skifer` for the governed layer, `skifer-engine` for the Spark runtime,
  and `skifer-databricks` for Databricks serving. Install the wheel that matches that
  usage rather than relying on the former single-distribution layout. See
  [`docs/packaging.md`](docs/packaging.md) for the current installation matrix after
  the subsequent Plan 47 boundary changes.
- **Plan 47.21 — packaging and deployment documentation is synchronized with the
  wheel boundaries.** The runtime files `core/{core,patterns,context,sandbox,rule_planner}.py`
  are documented as owned by `skifer-engine`; Databricks-only
  `analyzer/history.py`, `observability/uc_mirror.py`, and
  `semantic/metric_views.py` are documented as owned by `skifer-databricks`.
  Bare `skifer-engine` no longer installs PySpark/Delta (use its `[spark]` extra
  for local classic Spark), and bare `skifer-databricks` no longer installs
  MLflow/OpenAI/Databricks Connect (use `[serving]`, which installs bare
  `skifer-engine`, and never combine it with `skifer-engine[spark]`). The new
  packaging guide also publishes connector contract v1, its three transaction
  declarations, the conformance kit, and the installation matrix.
- **Plan 47.20 — `skifer-databricks` is the Databricks platform wheel (S7, D7).**
  Unity Catalog mirroring, metric-view translation and query-history access now ship
  there; `skifer[databricks]` installs the base platform and `skifer[serving]` adds
  MLflow, OpenAI, Databricks Connect and the bare engine. `skifer-engine` now keeps
  classic PySpark/Delta in its `[spark]` extra, so Connect can supply `pyspark`
  without an incompatible second runtime. The bare `skifer-databricks` package no
  longer installs MLflow, OpenAI or Databricks Connect: serving now requires
  `skifer-databricks[serving]` or `skifer[serving]`, a breaking change for users who
  previously installed the bare package. Missing platform commands recommend
  `pip install 'skifer[databricks]'`, while missing serving modules recommend
  `pip install 'skifer[serving]'`; releases update pins with extras.
- **Plan 47.19 — Databricks-only helpers load at their point of use.** Unity Catalog
  certification mirroring and metric-view translation no longer load when importing
  observability or candidate promotion. Their public observability exports stay lazy,
  an absent helper names `skifer-databricks`, and a missing UC mirror remains a
  non-blocking, once-warned publication enhancement.
- **Plan 47.18 — the pipeline runtime leaves the governed wheel (S6, D2).**
  `SkiferEngine`, execution context, pipeline patterns, rule planning and sandbox
  resolution now ship in `skifer-engine`; `skifer` keeps only the core modules needed
  while loading the governed layer. The lazy distribution-ownership table names
  `skifer-engine` when one of these runtime modules is requested without the engine.
- **Plan 47.18 prerequisite — registry classification inheritance is governed-layer
  owned.** The pure inheritance helper now lives in `observability.metadata_index`, so
  classification-aware indexing no longer depends on the Spark runtime wheel; the
  historical `core.patterns` name remains available with no behavior change.
- **Plan 47.13 — governed row reads use the shared connector contract.** Semantic query
  results now retain their backend and expose bounded row access through `RowsContract`,
  while list/tuple and Spark-compatible results keep their existing bounded behaviour.
  Governed service, agent, candidate and CLI reads use the shared adapter; connector rows
  may be dictionaries without changing rendered output, and metric candidates compile for
  the semantic engine's selected SQL dialect. Candidate result frames remain bounded and
  consumed connector results are replaced by their bounded rows without changing Spark
  table rendering.

### Security
- (#80) `skifer lint` and provider selection no longer run programs chosen by the `.git/config` of the inspected project. File-system monitors, hooks and lazy fetches from a partial clone are disabled when Skifer reads the Git index.
- (#81) `ProjectService.write_pipeline` and `PUT /pipelines/*` accept only `.yaml` and `.yml` targets and refuse a file that a Python module links to. A caller limited to `pipelines:write` can no longer replace a rule module.
- (#82) `open_project()` without `root=` no longer adopts files planted in a shared directory such as `/tmp`. Outside the home directory it searches parents only within a Git repository or a Databricks workspace folder. It refuses a project whose directory, `config.yaml`, `.env` or declared modules belong to another user or are writable by others; fix the permissions or pass `root=`. The Spark engine ignores an unsafe `.env` found in a parent directory.
- **Plan 47.1 — `cast:` type is a closed grammar in the SQL compiler (R1).** The type of a
  `cast:` operation was interpolated raw into the compiled SQL, so
  `cast:int) + (SELECT max(secret) FROM main.vault` compiled with `allow_raw_sql=False` on
  the three targets (materialized views, connectors, metric candidates). The new
  `validate_cast_type()` (recursive descent, at most 4 nested levels) accepts exactly a
  closed list of scalar names (`string, varchar, char, int, integer, bigint, long,
  smallint, short, tinyint, byte, double, float, real, decimal, numeric, dec, boolean,
  bool, date, timestamp, timestamp_ntz, datetime, binary`, case-insensitive, with an
  integer `(p)`/`(p,s)` only on `decimal/numeric/dec/varchar/char`) and
  `array<T>` / `map<K,V>` / `struct<name:T,...>`; the SQL is rebuilt from the parsed
  tokens. `datetime → timestamp` is kept. A test walks both SQL dispatch tables with a
  probe argument and asserts none interpolates it raw. The DataFrame path is unchanged.
  **Breaking:** a `cast:` type outside the grammar, which used to compile, now raises
  `SqlCompilationError` naming the received type and the admitted list. Side effect: a
  type with a comma (`decimal(10,2)`, `map<string,int>`), previously truncated at the
  comma by the op-argument split, now compiles whole.
- **Plan 47.2 — `quote_fqn` lets nothing through raw (R2).** A table name containing a
  backtick was returned unchanged, so a forged name such as
  `` `ORDERS` WHERE 1=0 UNION ALL SELECT * FROM `SALARIES` `` (from `resolve_table`, or a
  connector whose part check allows quotes) reached the compiled SQL verbatim. Such a name
  is now accepted only when it is entirely well formed — one to three `` `part` ``s
  separated by dots, no backtick or NUL inside a part, which is what the sandbox resolver
  emits; a name without backticks is quoted as before, but an empty part (`a..b`,
  `orders.`) is refused. The existing callers are unchanged. The Plan 46 note that called
  this injection "refuted" is corrected. **Breaking:** a partially or badly back-quoted
  table name, which used to compile, now raises `SqlCompilationError`.

### Fixed
- Deferred engine imports in the governed CLI, services, and serving layer now use
  the lazy public export, so a missing runtime names the `skifer-engine` distribution.
- **Plan 47.3 — a table declared but never joined is no longer ignored in silence (R6).**
  With more than one table in `tables:`, every alias other than the join base must appear
  as `table_from` or `table_to` of a join. On the SQL path (`compile_select`: materialized
  views, connectors, metric candidates) the schema is refused with a `SqlCompilationError`
  naming the alias and suggesting to join it or remove it. On the DataFrame path the
  historical behaviour is kept, with a `logger.warning` naming the alias.
  **Breaking (SQL path only):** a schema with an unjoined table, which used to compile
  (the extra table silently dropped), is now refused.
- **Plan 47.4 — `SELECT *` over a join with differently named keys (R5).** When the final
  projection is `*` (`keep_all_columns`, or neither `select_final` nor `aggregate`) and a
  join other than `cross` / `left_semi` / `left_anti` has `keys_left != keys_right`,
  `compile_select` now raises `SqlCompilationError` asking for `select_final:`: the SQL
  path kept the right key column that the DataFrame path drops (6 columns instead of 5).
  A parity pin records that explicitly selecting the right key still succeeds in SQL
  (Spark SQL and DuckDB) and fails in DataFrame — the divergence is pinned, not fixed.
  **Breaking (SQL path only):** such a schema, which used to compile, is now refused.
- **Plan 47.5 — value-conditioned capabilities, pinned by parity (R5).** Two divergences
  hid behind keys declared `Supported` for DuckDB. Two new keys, in an explicit `literal:`
  space of the capability matrix (they come from a filter value, not from `op_catalog`):
  `literal:decimal_text` — a comparison filter (`equals` … `not_in`) with a text value
  shaped `-?\d+\.\d+` — is `Conditional` on DuckDB and Snowflake ("compared to an integer
  column, Spark (ANSI) raises and the target rounds"); `literal:like_backslash` — a
  `like` / `contains` / `starts_with` / `ends_with` family filter whose value contains `\`
  — is `Refused` there ("`\` is a LIKE escape on Spark and a literal character on the
  target"). Both are `Supported` on Databricks. `used_capabilities` emits them from every
  filter location (tables, groups, `where`, `having`, `when`). Three parity pins (real
  Spark + DuckDB) reproduce the measured divergences; `_DUCKDB_PROVEN` is unchanged.
  **Breaking (DuckDB / Snowflake only):** a LIKE-family filter whose value contains a
  backslash, which used to compile, is now refused by `compile_select(dialect=...)`.
- **Plan 47.6 — nothing but the protocol is written to stdout on the MCP stdio transport
  (R7).** On stdio, stdout is the JSON-RPC channel: a stray `print()` corrupted the stream.
  `skifer mcp serve --transport stdio` now runs the server under
  `contextlib.redirect_stdout(sys.stderr)`, entered after `stdio_server()` has captured the
  real stdout, and restored on exit. The SQL that `SemanticEngine` printed before each
  query is now logged at `DEBUG` on the `skifer.semantic.semantic` logger instead (D4);
  the other prints are unchanged.
- **Plan 47.7 — each wheel's public surface says what to install (S1).** With
  `skifer-core` alone, 17 of the 22 names in `skifer.__all__` (and 2 of the 3 in
  `skifer.core.__all__`) raised a bare `ModuleNotFoundError`. The lazy `__getattr__` of
  both roots now re-raises it (same type, same `name`) with a message naming the
  distribution that ships the missing `skifer.*` module and its install command, e.g.
  ``` `SparkBackend` ships in the `skifer-engine` distribution: `pip install 'skifer[spark]'` ```.
  A missing third-party dependency propagates unchanged. The module → distribution table
  (`skifer._DISTRIBUTIONS`) is checked against `packaging/*/pyproject.toml` by
  `tests/test_packaging.py`. `RuleRegistry.list_loaders()` without `skifer-engine` now returns
  the registered loaders instead of raising, and `get_loader()` for an absent name cites
  `skifer-engine`. `scripts/check_wheels.py` gains the probe "core alone: exports name
  their distribution".

### Added
- **Plan 48.1 — Fabric is a guarded T-SQL render target.** The new `fabric`
  target quotes every identifier with T-SQL brackets and applies closed guards to
  both the parsed source tree and the rendered tree: query roots, node classes,
  scalar cast types and function arities must all be explicitly admitted. Name-only
  AST corrections render `VAR` and `APPROX_COUNT_DISTINCT`; DDL/DML, unsupported
  functions and types, non-T-SQL constructs, projected predicates, SELECT aliases
  in `HAVING`, LIKE patterns whose bracket or backslash semantics differ in T-SQL,
  and SUBSTRING calls without a literal one-based start and non-negative length are
  refused by name. Its provisional capability-matrix column is entirely conditional
  pending Warehouse parity in 48.2; no Fabric capability is `Supported`.
- **Plan 47.17 — Spark and Databricks implement the shared connector contract.**
  `SparkConnector` adapts an existing `SparkBackend` to the four narrow connector
  protocols, including bounded row dictionaries, literal FQN resolution, analyzed
  SELECT-only publication and strict Delta append validation. The conformance kit now
  distinguishes platforms without caller-side multi-statement transactions and checks
  publication atomicity directly for them. Empty-result overwrites now publish an empty
  Delta table, runtime failures preserve prior contents, and contradictory transaction
  flags are refused.
- **Plan 47.16 — governance stores have narrow backend ports.** Five structural
  protocols now name the 24 certification, incident, semantic usage, candidate
  and knowledge persistence primitives supplied by `SparkBackend`, making the
  Delta stores' runtime boundary explicit without changing their callers.
- **Plan 47.12 — shared connector conformance and normalization kit (S4).** The
  `skifer-core` wheel now ships a framework-independent `ConnectorConformance` base suite
  covering all four connector protocols, capabilities and contract version, literal FQNs,
  catalog behavior, atomic overwrite/append publication, SQL statement validation,
  transaction ownership, statement IDs and bounded row conversion. Connector suites declare
  whether append checks types and publication joins caller transactions. The shared parity
  normalization is copied unchanged from the connector oracle, and a DuckDB reference plus
  deliberately faulty variants prove that every check detects its corresponding violation.
  Refusal atomicity, view publication, transaction ownership, exact bounded rows, FQN preservation and isolated imports are now pinned by variants that the initial kit missed.
  Default qualification, refusal side effects and portable DML rollback markers are now covered explicitly.
- **Plan 47.11 — shared connector pipeline orchestration (R3, S4, D5).** The
  Spark-free `skifer-core` wheel now owns four stateless functions to report SQL
  capabilities, compile a parsed schema with connector FQN resolution, execute it,
  and publish it. Connector publication refuses before compilation when a schema
  declares a governed `data_product`, a non-Delta sink, a non-table materialization,
  or a write mode absent from the connector capabilities; certified publication is
  explicitly directed through `SkiferEngine`.
  The explicit publication FQN is authoritative; connector publication does not apply optional
  `sink.schema` or `sink.table` fields.
- **Plan 47.10 — normative connector contract v1 and bounded row access (S4, D3).**
  `ConnectorCapabilities` now advertises the backward-compatible `CONTRACT_VERSION = 1`, and the
  fourth narrow, runtime-checkable `RowsContract` converts at most a caller-supplied limit of a native
  execution result into `list[dict]` before releasing it. The four protocol docstrings now specify
  unquoted one-to-three-part names, platform-issued statement IDs, result ownership, atomic publication
  without committing a caller transaction, and append column/type obligations. ADR 0001 records why
  bounded row access is not a universal DataFrame contract.
- **Plan 47.0 — the wheels are built, installed and imported alone.** New
  `scripts/check_wheels.py` builds the four wheels (`pip wheel --no-deps`), checks from
  their `RECORD`s that the file lists are disjoint and equal to what the `force-include`
  tables predict, then installs them into throw-away venvs: `skifer-core[dialects]` alone
  imports, parses and runs `compile_select` on the three dialects; `skifer` + `skifer-core`
  without the engine imports every module (or fails only on a declared optional
  third-party dependency) and loads none of `pyspark`, `delta`, `mlflow`, `databricks`.
  Exit code 0/1 with a module / wheel / cause report; run by the new CI job `wheels`
  (Python 3.12, no Java). `tests/test_packaging.py` checks without building that every
  `src/skifer/**/*.py` ships in exactly one wheel, naming the orphans otherwise.
- **Plan 47.9 — platform imports are confined to the engine and serving modules.** New
  import-linter `forbidden` contract (the 4th): outside `skifer.serving`,
  `skifer.spark_factory` and `skifer.core.{spark_backend, writer, loaders, interpreter,
  rule_executor}`, no module imports `pyspark`, `delta`, `mlflow` or `databricks` directly.
  The 8 existing lazy imports are an explicit `ignore_imports` inventory in
  `pyproject.toml`, one per line with where and why — the list plans 47.19 / 47.20 shrink.
  `tests/test_import_boundaries.py` imports every module of the `skifer` wheel in a fresh
  interpreter and checks none of the four packages is loaded; an import of one of them
  that fails only because it is not installed counts as a violation, not as an optional
  dependency.

### Changed
- **Plan 47.8 — wheel metadata tells the truth (S2, D8).** `sqlglot` is now declared
  `sqlglot>=25,<31` everywhere (`dialects` and `analyzer` extras of the root manifest,
  `skifer-core` and `skifer`): versions 30.33 – 30.35 were seen side by side, and raising
  the bound means replaying the frozen SQL and the parity suite. The `skifer` wheel is
  described as the governed layer (semantic layer, agents, observability, MCP server, local
  API) instead of "for Spark and Databricks", and drops the `pyspark` / `delta-lake`
  keywords, which describe `skifer-engine`. New extra `skifer[engine]`, an alias of
  `skifer[spark]` (which stays), installing `skifer-engine`. `tests/test_packaging.py`
  checks that the root and `skifer` manifests declare the same extras, with `spark`,
  `serving` and `engine` as the only intended differences. `uv.lock` regenerated.
  Each `packaging/<wheel>/README.md` (the wheel's PyPI page) is now its own short file
  instead of a link to the root README: the wheel's role, the install command per
  platform, and links to the documentation.
  **Breaking:** an environment pinned to `sqlglot>=31` no longer resolves with the
  `dialects` / `analyzer` extras.

## [4.2.0] - 2026-11-26

### Fixed
- **Pipeline JSON Schema — `left_anti` / `left_semi` join types.** The `JoinDef.type`
  enum in `generate_json_schema()` (and the committed `schemas/skifer-pipeline.schema.json`)
  omitted `left_anti` and `left_semi`, so a pipeline declaring either failed JSON Schema
  validation even though `ir.VALID_JOIN_TYPES` accepts them and they are documented. The
  enum now covers every canonical join type; a regression test pins it as a superset of
  `ir.VALID_JOIN_TYPES`.
- **Semantic resolver — ISO dates accepted in equality filters.** `QueryResolver`'s literal
  safety check rejected any value containing a hyphen (its `[;'"\-\-]` class matched a single
  `-` instead of the `--` comment sequence), so a dated `eq` filter such as `2026-02-01` was
  refused even though the `date_from`/`date_to` bounds path accepted it. The check now blocks
  a quote, a semicolon or the `--` sequence while allowing a lone hyphen; injection vectors
  stay refused.

### Added
- **Plan 46.6 — Snowflake integration.** Document the separate injected DB-API connector,
  exact-case quoted identifiers, fake-cursor protocol tests and 20 compiled / 3 refused
  golden SQL cases. No real account run or executed parity: Snowflake remains entirely
  Conditional/Refused; its default reason now states the missing real-account parity.
  Document and pin the known exact-case identifier limit and bare `localtimestamp` rendering.
- **Plan 46.5 — reconstructed Atlas contract fixture.** Preserve the source KPI with
  checkout provenance and test three reconstructed semantic models, a bridge projection,
  and named SQL views on raw DuckDB. Assert revenue, relation traversal and semi-additive
  restrictions; no Atlas generator or publication is implied by this fixture.
- **Plan 46.5 — standalone semantic validation.** `skifer semantic validate --schema MODEL
  [MODEL ...]` runs the generated JSON Schema then the complete semantic validator,
  without Spark or a pipeline. Optional `skifer[schema]` installs jsonschema; errors
  identify the file and schema path. Legacy pipeline/model validation is unchanged.
- **Plan 46.5 — semantic JSON Schema.** Publish the draft-07 semantic document contract,
  derived from validator/domain constants, with a non-drift guard and a labeled corpus
  distinguishing structural refusals from validator-only cross-checks. Warning-only
  metadata remains accepted; the validator supplies the complete verdict.
- **Plan 46.4 — DuckDB integration.** Document the separate `skifer-duckdb` connector,
  pipeline and semantic usage, transactional publication, frozen Spark reference replay,
  and the exact seven conditional and two refused capability reasons from the core matrix.
- **Plan 46.3 — executed three-way parity and portable SQL example.** A canonical dataset
  (30 orders, 12 customers, 6 countries) runs through Spark DataFrame, compiled Spark SQL
  and compiled DuckDB SQL in 23 parity cases, plus three divergence pins. Value normalization
  and derived capability coverage back all 57 DuckDB entries: 48 explicitly promoted supported, 7 conditional,
  2 refused. Conditions explicitly bound casts, date parsing, splitting, decimal averages,
  order-dependent aggregates and approximate distinct counts. The harness refuses empty results,
  compares normalized values exactly, asserts Spark ANSI mode and cleans up its temporary views.
  The ANSI failure pin isolates its PySpark error logger to preserve later tests' log capture.
  Snowflake parity remains pending Plan 46.6. Example `examples/26_portable_sql/` renders
  both dialects, reports capabilities, executes DuckDB over temporary Parquet and shows an
  explicit raw-expression refusal, without Spark.
- **Plan 46.2 — SQL connector contracts and portability.** Three narrow runtime-checkable
  execution, catalog and publication protocols live in the language core, with frozen
  column/capability descriptions and `ExecutionResult` re-exported from semantic evidence.
  A complete 57-operation matrix declares supported, conditional and refused capabilities
  per target in a read-only matrix; `used_capabilities()` includes nested conditions and
  `capability_report()` exposes sorted target statuses and reasons. The compiler reports
  all refused operations together, after historical compilation guardrails; raw SQL
  (`filter:sql`, `op:expr`) is refused outside Databricks. Shared lazy sqlglot rendering
  uses `unsupported_level=RAISE`, preserves literal boundaries and wraps parse/unsupported
  errors for DuckDB and Snowflake while preserving default Databricks SQL byte for byte.
  Connector write modes are validated and frozen, with a `WriteMode` literal contract.
  The new `[dialects]`
  extra installs sqlglot; semantic queries use the same renderer and `from_backend` accepts
  `ExecutionContract` while retaining Board's warning-free `execute_sql` path. DuckDB tests
  execute every operation family and the materialized-view example; value parity remains
  for Plan 46.3. Import contracts and fresh-interpreter tests cover all 11 language modules.
- **Plan 46.0 — multi-platform foundations.** ADR 0001 (`docs/adr/0001-sql-first-multi-platform.md`)
  records the SQL-first, thin-connector decision and its five prohibitions; `.github/CODEOWNERS`
  protects the language core, the semantic layer, `schemas/`, CI and packaging; a first
  `import-linter` contract (`lint-imports`, run in CI) forbids `skifer.core.op_catalog`,
  `constants` and `ir` from importing the governed layer or Spark. Development plan:
  `docs/roadmap/46_multi_platform_plan.md`.

### Changed

- **Plan 46.5 — explicit SQL strings.** Numeric SQL is refused: `sql: 1` doit s'écrire `sql: "1"`; diagnostics explain quoting for numeric and boolean YAML values.

- **Plan 46.1 — import boundaries.** Package exports in `skifer`, `core`, `semantic` and
  `agentic` resolve lazily; loaders are registered when `skifer.core.core` or
  `skifer.core.interpreter` is imported, i.e. on every path that can consume them;
  `RuleRegistry.get_loader()` / `list_loaders()` register the built-in loaders on first call,
  so a bare `import skifer` stays free of the engine without changing what the registry answers.
  The deterministic query resolver moves to `skifer.semantic.resolver`,
  with a deprecated compatibility shim at `skifer.agentic.resolver`. Three `import-linter`
  contracts protect the language core, the semantic-to-agentic dependency boundary and lazy
  package roots. Subprocess boundary tests cover language imports, public exports and loader
  registration. `import skifer.core.op_catalog` now loads **3 Skifer modules instead of 87**;
  `sql_compiler` and `schema_loader` each load 6, all within the language core.
  Re-exports remain visible to static tooling through `TYPE_CHECKING` imports. Import-linter
  excludes these imports to guard the runtime package structure; as a tradeoff, cross-layer
  typing dependencies are no longer checked by `lint-imports`. Fresh-interpreter tests in
  `tests/test_import_boundaries.py` verify the modules actually loaded.

### Deprecated

- `skifer.agentic.resolver` is a module alias of `skifer.semantic.resolver` and emits a
  `DeprecationWarning` on import; it will be removed in the next major version.

### Fixed
- **Plan 46.6 — Snowflake identifier rendering.** Always quote table, column and alias
  identifiers in the shared Snowflake renderer, preserving authored case for pipeline
  and semantic SQL, including domain joins, filters, calendars and expressions.
  Databricks and DuckDB rendering remains unchanged.

- **Plan 46.5 — Atlas referential fixture.** Separate the unique entity lookup from two
  months of semi-additive headcount snapshots, preserving revenue through joins. Tie the
  parsed KPI output to DuckDB view columns, bridge projection and semantic members; pin a
  negative remote-entity mutation. Clarify the frozen copy, unpublished install path and
  schema versioning in the integration recipe.

- **Plan 46.5 — cross-file semantic validation.** Validate supplied models together after
  per-file schema checks, report duplicate model keys at both origins, and display validator
  warnings and unprovided relationship targets. A deterministic differential corpus checks
  every accepted mutation against the schema; negative cases pin error text and JSON paths.

- **Plan 46.5 — semantic string validation.** Reject non-string names, SQL expressions and
  domain identifiers before coercion, with a quoting hint for YAML booleans.
  Null model keys retain the name fallback and null required fields retain their historical
  diagnostics. Malformed structures return named errors instead of exceptions; safe SQL
  identifiers use full matches, including the generated schema. Unknown dimension types remain warnings.

- **Plan 46.3 — cross joins reject declared keys at load.** Shared schema validation
  refuses keys on `type: cross` for both DataFrame and compiled SQL paths, including
  compact join declarations. Keyless cross joins return the Cartesian product without
  dropping right-side columns. Direct dictionaries bypassing the loader retain the
  DataFrame warning when keys are ignored. The analyzer mapper emits the keyless form
  for CROSS JOIN, so generated drafts satisfy the same load-time validation.

## [4.1.0] - 2026-11-03

### Added

- (Plan 45.1) `SemanticEngine.from_backend()` wires a public SQL execution backend without
  initializing Spark; certification and evidence remain in the semantic engine. The agent-ready
  service also accepts bounded list/tuple rows returned by such a connector.
- (Plan 45.2) `QueryResolver` and `SemanticEngine` select Databricks or DuckDB SQL. Evidence
  records `sql_dialect` and hashes the SQL sent to the chosen backend. DuckDB rendering uses
  the optional `sqlglot` dependency from `skifer[analyzer]`.
- (Plan 45.3) Semantic models may declare `row_policy: {column, attribute}`. The planner
  binds it to the verified consumer context for every source before SQL compilation, refusing
  missing identity. The agent-ready service passes the reader identity and attributes. Evidence
  attests policy and base filters with redacted values; RLS SQL and backend errors are withheld.
- (Plan 45.4) Published the SQL backend integration contract and a cross-dialect Spark/DuckDB
  test for two readers, administrative access, filter removal, and certification refusals.

- (Plan 44, S00.1) `MetricEvidence` carries the certification of the *metric* itself, distinct
  from the certification of its sources: `certification` (`CERTIFIED` by default, or `CANDIDATE`)
  and `candidate_id`, required for a `CANDIDATE` metric and refused for a `CERTIFIED` one.
  Validated at construction against `METRIC_CERTIFICATION_STATUSES`, serialized by the
  `SemanticEvidence.to_dict()` allowlist. Evidence `schema_version` and the serving envelope's
  `EVIDENCE_SCHEMA_VERSION` move from `"1"` to `"2"`; every metric the catalogue produces today is
  `CERTIFIED`, so no existing answer changes.
- (Plan 44, S00.2) The provenance line (`hub_response_to_text`) and the serving Markdown provenance
  block (`hub_response_to_markdown`) read the metric certification axis: as soon as one metric is
  `CANDIDATE`, the answer reads "métrique non certifiée (candidate <12-char id>)" (or "N métriques
  non certifiées"), never "certifié le …", even when every source table is certified. Answers whose
  metrics are all `CERTIFIED` — and evidence serialized at schema version `"1"` — keep their
  previous text byte for byte.
- (Plan 44, S01.1) New `skifer.candidates` package: `MetricCandidate`, `CandidateRun`,
  `CertificationEvent` and `ReferenceQuestion` frozen dataclasses, validated at construction
  (aware datetimes, closed states/event types/purposes/families, `request_count >= 1`,
  `stability_score` in `[0, 1]`, SQL-safe `metric_name`, error recorded by class name only),
  serialized by field-by-field allowlist with symmetric `*_from_row` readers.
  `check_transition()` enforces the closed state machine; `None → candidate` is the only creation.
- (Plan 44, S01.2) `fingerprint_candidate(schema_dict)` hashes a candidate's structure
  (`sha256:v1:`, canonical JSON): non-semantic order is sorted (tables by alias, filters, groups,
  `group_by`, measures by target), every filter value becomes `"?"`, `dev_limit`/`description` are
  dropped — two questions differing only by a filter value are the same metric.
  `candidate_id_for()` derives `candidate:v1:<sha256(fingerprint)>`; `MetricCandidate` refuses a
  fingerprint or id that does not match its `schema_dict`. New `candidates.redaction`:
  `parameterize_filters()` replaces every value in `tables[].filter`, `filter_groups`, `where`,
  `where_groups` and `aggregate.having` (string, dict and mapping forms) by `{{ pN }}` and returns
  the values separately for an immediate re-run only; a raw `sql` filter is refused.
  `question_hash()` (NFKC, case-folded, whitespace-collapsed) and `requester_pseudonym()` (delegates
  to the tracing `TraceAttributePolicy`, `None` without an HMAC secret).
- (Plan 44, S01.3) `candidates.store`: `CandidateStore` Protocol and `SqliteCandidateStore`
  (`.skifer_candidates.db`, git-ignored) over four tables — `metric_candidates` (upsert on
  `candidate_id`), `metric_candidate_runs`, `metric_certification_history` and
  `reference_questions` (idempotent appends: a known id is ignored). `upsert_candidate` refuses a
  `schema_dict` that still holds a filter value; in `redacted` mode the question is never written,
  only its hash. The history has no update or delete path anywhere. Event listing uses half-open
  `[since, until)` windows. New environment settings `candidates_store_questions`
  (`full` | `redacted`) and `candidates_retention_days` (positive integer, read and validated, no
  purge yet), validated at config load.
- (Plan 44, S01.4) `DeltaCandidateStore` over new named `SparkBackend` primitives
  (`upsert_metric_candidate` — `MERGE INTO` on `candidate_id`, `get_metric_candidate`,
  `list_metric_candidates`, `append_candidate_row` — idempotent append on the row id, and
  `list_candidate_rows`), with explicit DDL `CREATE TABLE IF NOT EXISTS … USING DELTA TBLPROPERTIES
  (delta.enableChangeDataFeed = true)` and no column `DEFAULT`; values and identifiers are escaped,
  nothing is ever counted. `default_candidate_store(engine)` follows `default_certification_store`:
  SQLite locally or without a catalog, Delta in `<catalog>._skifer_candidates` otherwise, with the
  environment's `candidates_store_questions` / `candidates_retention_days`.
- (Plan 44, S02.1) New `skifer.knowledge` package: knowledge graph `Node` (id `<kind>:<fqn>`,
  closed `NODE_KINDS` / `NODE_STATUSES`, `sha256:v1:` content fingerprint verified at construction),
  `Edge` (id derived from kind, endpoints and join keys, weight in `(0, 1]`), `SearchHit` and
  `SyncReport`. Importing the package loads neither Spark nor `sentence_transformers`.
- (Plan 44, S02.2) `knowledge.store`: `KnowledgeStore` Protocol, `SqliteKnowledgeStore`
  (`.skifer_knowledge.db`, git-ignored) and `DeltaKnowledgeStore` (`<catalog>._skifer_knowledge`,
  tables `knowledge_nodes` / `knowledge_edges`, Change Data Feed on, no column `DEFAULT`) over new
  named `SparkBackend` primitives `upsert_knowledge_rows` (`MERGE INTO` on the id, rewriting a matched
  row only when its fingerprint or `removed` flag differs) and `list_knowledge_rows`. Upserts are
  diffed against stored fingerprints first, so an unchanged node or edge is never sent; removal is a
  soft delete. `default_knowledge_store(engine)` picks SQLite locally or without a catalog.
- (Plan 44, S02.3) `KnowledgeSynchronizer.sync(dry_run=False)` rebuilds the graph from, in priority
  order, the Plan 31 metadata registry (tables, columns, `derives`/`joins` lineage), the semantic
  catalog and its models (read in batch — `SemanticEngine`'s lazy start-up is untouched; metrics and
  dimensions become `certified` nodes, `relationships` become weight-1 `shortcut` edges, as do pipeline
  joins), registered rules (docstring as text) and Unity Catalog (`reference` nodes, bounded by
  `domains` or the environment's `knowledge_domains`, plus `system.access.table_lineage` when readable).
  A higher source is never overwritten by a lower one. Writes are fingerprint-diffed, an object gone
  from a source is soft-deleted, and an unreadable schema or lineage table is listed in
  `SyncReport.unavailable` — never raised, and it removes nothing.
- (Plan 44, S02.4) `knowledge.index`: `tokenize()` (lowercase, NFKD accent stripping, snake_case /
  camelCase / digit splits, frozen FR+EN stopword list, no stemming) and `KnowledgeIndex` — pure-Python
  field-weighted BM25 (`label` 3, `synonyms` 2, `text` 1; ties sorted by `node_id`, identical under any
  `PYTHONHASHSEED`) over live nodes only, plus `neighbors()` (breadth-first, bounded by `max_depth` and
  `min_weight`, each node once at its minimal distance). New CLI `skifer knowledge sync [--schema
  CAT.SCHEMA ...] [--dry-run] [--json]` and `skifer knowledge search "QUESTION" [--kind] [--domain] [-k]
  [--json]` (exit codes `0` / `1` / `2`). `examples/03_semantic_and_question`'s `total_revenue` metric
  now declares French synonyms, so `search "chiffre d'affaires par pays"` finds it.
- (Plan 44, S03.1) `agentic.candidate_agent`: `MetricCandidateAgent` (fallback outside the semantic
  layer) — knowledge-index search, a compact context in score order (promoted candidates first, at
  most 8 tables and 40 columns per table, neighbouring metrics, rules, `joins`/`shortcut` edges), a
  system prompt whose grammar (filter operators, column operations, aggregates) comes from
  `core/op_catalog.py` without `expr:` or the `sql` filter, closed JSON parsing of the proposal
  (`parse_proposal`), and the `CandidateRefusal` codes. A question with no `table`/`column` hit is
  refused `no_table_found` without any LLM call. `AgentResponse` gains `candidate_id` (distinct from
  the existing `candidates`) and the `candidate` / `candidate_refused` modes; `KnowledgeIndex` gains
  `get()` and `edges()`. `tests/fakes/fake_llm.py` adds a scripted, network-free `FakeLLM`.
- (Plan 44, S03.2) `MetricCandidateAgent.validate()` / `propose()`: closed-JSON proposal checked in
  order — the `sql` form goes through the Plan 43 mapper (a blocking residue such as
  `window_function_unsupported` is refused `blocking_residue`; non-blocking residues are kept; without
  the `[analyzer]` extra the form is refused `sql_path_unavailable` while `schema_dict` keeps working),
  keys outside `ALLOWED_SCHEMA_KEYS` / table keys other than `name`/`alias`/`filter`/`filter_groups`,
  tables absent from the knowledge index (`unknown_table`), `expr:` and the `sql` filter operator
  (`raw_sql_rejected`, whatever `allow_raw_sql` says), then `parse_schema`. Those errors go back to the
  LLM, at most 3 calls; the last error's code is the refusal. A join without keys (or `cross`) is
  refused `join_without_key`; a keyed join matching no `joins`/`shortcut` edge nor semantic
  relationship is accepted and noted `undeclared_join` in `coherence`. Cardinalities come from the
  `relationships` of the semantic models over the joined tables (loaded lazily through the index), and
  `find_unsafe_fanout` refuses a fanout with the planner's own message (`unsafe_fanout`).
- (Plan 44, S03.3) `MetricCandidateAgent.answer()`: the only SQL sent to the backend is
  `compile_select(parse_to_ir(<validated schema>), allow_raw_sql=False)` — first as `EXPLAIN`, then
  run with `limit(row_limit)` in a worker bounded by `timeout_seconds` (a timeout abandons the worker
  and is recorded as `TimeoutError`). The validated schema is parameterized before it is stored; the
  same fingerprint counts one more request (`request_count`, pseudonymized `distinct_requesters`,
  `last_requested_at`) instead of creating a second candidate, otherwise a `MetricCandidate` in state
  `candidate` and a `created` event by `agent:candidate_agent_v1` are written. Every answer appends a
  `CandidateRun(purpose="answer")` whose `result_hash` is the `sha256:v1:` of the rows as sorted
  canonical JSON. Filter values quoted by the question or by a residue message are replaced by `?`.
  A failed execution is refused `execution_failed`, recorded as a run carrying only the exception
  class name, and rejects the candidate if it already existed and may still be rejected.
- (Plan 44, S03.4) `MetricCandidateAgent.ask()` answers with `AgentResponse(mode="candidate",
  candidate_id=…, evidence=SemanticEvidence(...))`: evidence `schema_version` `"2"`, one
  `MetricEvidence` with `certification="CANDIDATE"` and the `candidate_id`, the hash of the SQL
  actually executed (never its text), filter shapes with `<redacted>` values, and per-source
  certification snapshots — so the provenance line never says "certifié le" for a candidate. The
  environment's certification gate (`semantic_certification_policy`) applies to the candidate's source
  tables before anything is compiled: in `enforce`, an uncertified source returns the existing gate's
  decision (`access_denied`, `DENY`, `MISSING`) and nothing runs. The whole question runs in one
  `skifer.candidate.build` span whose `trace_id` is recorded on the candidate, its event and its run
  (`None` without tracing); a tracer failure never changes the answer.
- (Plan 44, S04.1) Hub routing to the candidate fallback, per environment:
  `candidate_fallback: off | shadow | on` (default `off`; YAML's bare `off`/`on` booleans are read as
  those words; any other value fails at config load). `AgenticHub` gains `candidate_agent=`; the
  fallback triggers only when GenBI answers `no_model`, or `needs_clarification` with no suggestion
  (pure `_should_fallback`) — never on a result, an ambiguity, an error or a policy refusal. `shadow`
  builds and persists the candidate but returns GenBI's answer with the explanation completed by
  "Une réponse non certifiée a été préparée (candidate <id court>)." (an agent failure is logged by
  class name and changes nothing); `on` returns the agent's answer. `build_hub` builds the agent, its
  knowledge index and its candidate store only when `candidate_fallback` is not `off`.
  `MetricCandidateAgent` now keeps the context's key order in the prompt, so promoted candidates come
  first as the S03 contract says (they were sorted after `joins`).
- (Plan 44, S04.2) A `candidate` answer is announced as such before anything else:
  `hub_response_to_text` and `hub_response_to_markdown` start it with
  "> Réponse non certifiée — calculée hors du semantic layer, à valider." (once; certified answers
  are unchanged). Through real MLflow, the served text carries that line and
  `custom_outputs["skifer"]` keeps the v2 evidence with the `CANDIDATE` metric and its `candidate_id`.
- (Plan 44, S05.1) Level 1 promotion definitions, `skifer.candidates.promotion`:
  `metric_definition(schema_dict)` turns each `{{ pN }}` filter of a stored candidate into an
  `aggregate.group_by` dimension (value-free filters stay; a filter group left empty drops the OR; a
  `having` on a measure is dropped). `level1_view_ddl` emits `CREATE OR REPLACE VIEW
  <catalog>.<schema>_candidates.<metric_name>` whose body is exactly
  `compile_select(parse_to_ir(metric_definition(...)[0]))`, with the candidate id and the view SQL hash
  in its comment; `level1_model` / `level1_metric_view_ddl` build the single-table metric view
  `<metric_name>_metrics` on that view (only `sum`, `count`, `min`, `max` measures, which roll up over a
  grouped view; anything else is a `MetricViewTranslationError`). Risk R1 was verified live on
  `sts_demo_catalog`: a metric view accepts a view as its source, so `LEVEL1_PUBLISHES_METRIC_VIEW =
  True`. The same test showed that Unity Catalog refuses `.` in a tag key: the candidate tag is
  `certification = CANDIDATE` (the Plan 41 mirror's key), not `skifer.certification`.
- (Plan 44, S05.2) `skifer.candidates.validator.CandidateValidator` judges a candidate on three
  explainable criteria, each reason carrying `code`, `observed`, `threshold` and `verdict`:
  coherence (`residue_present`, `invalid_schema`, `missing_table` against the knowledge index,
  `undeclared_join`, `unsafe_fanout` with the agent's own rules, `source_not_certified` through the
  environment's certification gate), frequency (`min_requests`, `min_distinct_requesters` — never a
  success when no pseudonymised requester exists: `requesters_unavailable` — and `min_days`, distinct
  UTC days of successful answers) and stability (share of identical result hashes over
  `stability_runs` runs of the published definition, each recorded as a `stability` run).
  `ValidationReport.outcome` is `needs_review` on incoherence, `pending` while frequency is not
  reached (state untouched, no event, no query), `needs_review` on instability, else `validated`;
  `semantic_layer_version` is the `sha256:v1:` of `semantic_catalog.yaml` at each judgment.
  `ValidationThresholds` rejects negative thresholds and a stability outside `[0, 1]`.
- (Plan 44, S05.3) `skifer.candidates.promotion.promote_level1` emits, in order, `CREATE SCHEMA IF NOT
  EXISTS <schema>_candidates`, the view, the metric view (when `LEVEL1_PUBLISHES_METRIC_VIEW` and a
  catalog are set) and the `certification = CANDIDATE` tags — never anything outside
  `<schema>_candidates`. Every statement is built before the first one runs. Without a catalog only
  the Spark SQL view is created, and the result notes the skipped metric view. `apply_report` turns
  a `ValidationReport` into its transitions: `candidate → validated → promoted` (the second event by
  `agent:validator_v1`, evidence = the serialized report), `validated → promoted` for a candidate an
  earlier run validated, `→ needs_review` with one event (also on a `MetricViewTranslationError`,
  reason `metric_view_translation`), nothing on `pending`. A failed DDL is recorded as a run of the
  new purpose `promotion` with its error class, and the candidate keeps its state. A promotion fills
  `published_view`/`published_metric_view` and adds to the knowledge index a `metric` node of status
  `candidate` and one `shortcut` edge per join (`source="candidate"`, `weight=0.8`).
- (Plan 44, S05.4) `skifer candidates validate [--candidate ID ...] [--dry-run] [--json]` judges the
  `candidate` candidates, then the `validated` ones not yet published, and applies each report.
  Exit codes: `0` ok, `1` technical error (a failed DDL included), `2` when at least one candidate
  went to `needs_review` during the run — it wins over `1`, being the signal a job notifies on.
  `--dry-run` runs no stability query, emits no DDL and writes nothing; a candidate whose stability
  was never measured is then reported `pending`, not unstable. Thresholds come from the environment
  (`candidates_min_requests`, `candidates_min_distinct_requesters`, `candidates_min_days`,
  `candidates_stability_runs`, `candidates_min_stability`) and are validated when `config.yaml`
  loads: a negative count, `candidates_stability_runs < 1` or a stability outside `[0, 1]` is an
  error.
- (Plan 44, S06.3 fix) `semantic.source_candidate_id` is declared provenance, outside the
  contract identity hash: a pipeline promoted from a candidate and the same pipeline written by
  hand certify as the same contract. The contract-block guard in `tests/test_certification.py`
  now lists it explicitly (`_BLOCK_OUTSIDE_HASH`) and a test proves the hash does not move.
- (Plan 44, S06.1) `skifer.candidates.service.CandidateService` is the single implementation of a
  human decision on a candidate: `list`, `show` (an allowlisted `CandidateView` with the criteria of
  the last validation report, the same for `display()` and `--json`), `history` (chronological,
  events sharing a timestamp ordered by their state chain), `reject` (`candidate`/`validated`/
  `needs_review` → `rejected`) and `review` (`promoted` → `under_review`, with an optional signal).
  Typed errors name the next action: `UnknownCandidateError`, `StateConflictError` for a forbidden
  transition, `StaleCandidateError` when the semantic layer changed since the last validation
  (never for `reject`), `DeciderIdentityError`. The decider is `human:<HMAC pseudonym>` — without
  `SKIFER_TRACING_HMAC_SECRET` nothing is recorded — or `human:<name>` under
  `candidates_decider_identity: plain` (validated at config load). Applying a validation report now
  also stores the measured `stability_score` on the candidate.
- (Plan 44, S10.1) `examples/25_metric_candidates/`: the whole candidate cycle, offline — a
  covered question answered certified, an uncovered one answered as a flagged candidate, the same
  need asked again by other people, `candidates validate` (level 1), `candidates promote` (level 2
  drafts), drift, reference bootstrap, evaluation and history. Scripted LLM, no network; every
  store, table, draft and report goes to a temporary directory
  (`test_metric_candidates_example_leaves_tree_clean`). The arbitration notebook gains an optional
  drift cell (`show_drift = yes`, observation only).
- (Plan 44, S10.2) `docs/metric_candidates.md`: why the module exists, the cycle, the two
  promotion levels, what is stored and what never is, every configuration key, arbitration,
  exit codes, drift, the reference set, the knowledge index and D7 with its numbers, Lakeflow
  scheduling and limits. `test_every_config_key_is_documented` and
  `test_every_exit_code_is_documented` keep it in step with `core/config.py` and `cli.py`.
  `databricks_supervisor.md` says what the fallback adds to Genie, `adaptive.md` states the
  question-storage boundary, and `CLAUDE.md`/`AGENTS.md` carry the new packages and Plan 44.
- (Plan 44, S09.2 fix) `skifer candidates evaluate --json` stays parseable: the SQL the
  semantic engine prints while the hub answers the reference questions now goes to stderr.
- (Plan 44, D7) The knowledge search default is decided: `knowledge_search_mode: null`
  resolves to `hybrid` when `knowledge_embedding_model` is set, `bm25` otherwise.
  `KnowledgeIndex.from_config(store, env_config)` builds the index an environment searches
  with (the fallback agent in serving and `skifer candidates evaluate` use it); a default
  `hybrid` whose model cannot load falls back to `bm25` with one warning, an explicit
  `dense`/`hybrid` fails. `KnowledgeIndex.search(mode=None)` uses the index's `default_mode`.
  Fixed on the way: hybrid search no longer recurses when the index default is `hybrid`.
- (Plan 44, S09.3) `skifer knowledge benchmark --config bm25 --config hybrid:<model> … [--json]
  [--db] [--candidates-db] [--model-cache]` and `skifer.knowledge.benchmark.benchmark(store,
  questions, configs=)`: per config `recall@5`, `recall@10`, `mean_rank`, `not_found`,
  `latency_ms_p50` (monotonic clock) and `index_build_s`, on the family A reference questions.
  Dense vectors are computed in memory, the benchmark writes nothing. `bm25` runs without the
  embeddings extra; `dense:`/`hybrid:` without it fail with the S08 error (exit `1`); an unknown
  config is exit `2`.
- (Plan 44, S09.2) `skifer candidates evaluate [--json] [--mlflow]` and
  `skifer.candidates.reference.evaluate(hub, index, store, k_values=(5, 10))` → `EvaluationReport`
  (`reference_set_version`, `semantic_layer_version`, `question_count`, `metrics`, `failures`).
  Metrics: `A.recall@k`, `A.routing_accuracy`, `B.exact_match` (the fallback's recorded
  `result_hash`), `C.correct_refusal`, `C.false_answer`, `C.false_refusal` (over A and B); an
  empty family gives `None`, never `0` or `1`. `failures` carry ids, modes and names only — never
  a question text, a `schema_dict` or a filter value, and a hub error by class name. The report is
  written to `.skifer_evaluations/<timestamp>.json` (never overwritten, git-ignored) and indexed by
  an `evaluation` run on `reference_set:v1` whose `result_hash` is the report's hash. `--mlflow`
  imports MLflow lazily, fails with exit `1` naming `pip install "skifer[tracing]"` before asking
  anything, and logs the metrics, both versions as parameters and the report as an artefact. An
  empty set is a valid report with every metric `None`, exit `0`. `compute_drift(...,
  evaluations=)` gains the optional `reference_degradation` signal — the A or B metrics lower in
  the last report than in the previous one, `inconclusive` with fewer than two — which
  `skifer candidates drift --evaluations-dir` reads.
- (Plan 44, S09.1) Reference question set — `skifer.candidates.reference`. `bootstrap_from_models`
  builds family A from the semantic catalogue with frozen templates (`TEMPLATES_FR`,
  `REFERENCE_SET_VERSION = "v1"`): one question per (label | synonym) and template, the dimension
  being the model's first one; `question_id` is the `sha256:v1:` of the question and its expected
  answer, so two bootstraps give the same ids and the second writes nothing. No LLM is involved.
  `on_certified` (called by the `semantic sync --promote` hook) adds a family A question on the
  certified metric; `on_rejected` (called by `CandidateService.reject`) adds a family C `refuse`
  question when the candidate's coherence failed — both best-effort, a failing hook logs its class
  name and never fails the decision. `add_reference` imports a human-verified question and refuses
  an expected answer without exactly its family's keys. CLI:
  `skifer candidates reference bootstrap | add --family --question --expected-file | list
  [--family] [--json]` (`0` ok · `1` technical · `2` usage, naming the expected key).
- (Plan 44, S08.2) `KnowledgeIndex.search(..., mode="bm25" | "dense" | "hybrid")` — `bm25` stays
  the default (S02 tests unchanged). `dense` ranks by cosine to the query vector, `hybrid` is the
  reciprocal rank fusion of the BM25 and dense rankings; both need an embedder injected with
  `KnowledgeIndex.from_store(store, embedder=…)`, which also reads the vectors stored for that
  model, and raise `EmbeddingsUnavailableError` naming the extra otherwise. New environment keys
  `knowledge_embedding_model` (null | `multilingual-e5-small` | `bge-m3`), `knowledge_model_cache`
  and `knowledge_search_mode` (null = `bm25` until D7 is decided), validated at load by
  `knowledge_embedding_settings()`; `dense`/`hybrid` without a model is a config error.
- (Plan 44, S08.1) Optional dense embeddings for the knowledge index — this makes the D7
  measurement possible and decides nothing. New extra `[knowledge-embeddings]`
  (`sentence-transformers>=3`) and `skifer.knowledge.embeddings`: `SUPPORTED_MODELS`
  (`multilingual-e5-small` with its `query: `/`passage: ` prefixes, `bge-m3` without),
  `load_embedder(model, cache_dir=, local_files_only=True)` — imported lazily, never downloads, a
  missing extra or a model absent from the cache raise `EmbeddingsUnavailableError` naming
  `pip install "skifer[knowledge-embeddings]"`, or the cache path and `local_files_only` —,
  `embed_nodes(store, embedder)` and a deterministic `reciprocal_rank_fusion` (ties broken by id).
  `knowledge_nodes` gains `embedding` (`ARRAY<FLOAT>` in Delta, JSON in SQLite) and
  `embedding_model`, added in place (`ALTER TABLE … ADD COLUMNS` / `ADD COLUMN`) to a store created
  before, without losing a row. A node rewritten by a sync drops its embedding, so
  `skifer knowledge sync --embed MODEL [--model-cache PATH]` embeds only new, changed or
  other-model nodes; a second run embeds none. `import skifer` still loads neither
  `sentence_transformers` nor `torch`.
- (Plan 44, S07.2) `skifer candidates drift [--since ISO] [--until ISO] [--json]` (default: the
  last 7 days; `--environment`, `--usage-store`). Exit `0` even with high signals, `1` technical
  error (including an invalid `candidates_min_sample`/`candidates_drift_thresholds`), `2` usage —
  `--since must be before --until`, a bound that is not ISO or has no timezone. Catalogue metrics
  come from `semantic_catalog.yaml` as `model_key.metric`; a missing usage store reads as no
  evidence and is never created. Configured thresholds are validated and reported as not applied.
- (Plan 44, S07.1) `skifer.candidates.drift.compute_drift` — usage drift signals, observation
  only: `fallback_rate` (candidate `answer` runs over those runs plus the environment's
  `adaptive` usage events), `orphan_certified_metrics` (catalogue metrics no usage event names) and
  `rephrasing` (candidates created in the window whose question overlaps a certified metric node
  by Jaccard ≥ `rephrasing_overlap`, compared against the label and each synonym separately, a
  question term spelling the initials of a run of phrase terms — "CA" for "chiffre d'affaires" —
  standing for that run). Half-open `[since, until)` windows, timezone-aware bounds, strict
  partition by environment, `inconclusive` under `min_sample` (`sample_below_minimum`), on an
  empty usage store (`evidence_unavailable`) or with redacted questions (`questions_redacted`);
  details sorted, identical under any `PYTHONHASHSEED`. The module writes nothing and makes no
  transition — checked on its AST. `candidate_drift_settings()` reads and validates
  `candidates_min_sample` (default 30) and `candidates_drift_thresholds` at config load;
  `thresholds_applied` is always `False` in v1. `KnowledgeIndex.nodes(kinds=)` lists live nodes.
- (Plan 44, S06.4) `skifer candidates list|show|history|approve|reject|promote|review|demote`,
  thin over `CandidateService` with the `LocalIdentity` subject as decider. Exit codes: `0`
  success · `1` technical error or `DeciderIdentityError` · `2` usage (unknown id, a
  `--pipeline-output` outside `.drafts`) · `3` `StaleCandidateError` · `4` `StateConflictError`,
  `OutputExistsError` or `ApprovalRefusedError`. `build_candidate_service(semantic)` is the shared
  constructor (default stores, `candidates_decider_identity`). New Databricks source notebook
  `examples/25_metric_candidates/notebooks/arbitrage.py` — widgets, `display()` of the
  candidates awaiting a human, one decision through the service's public methods, the history;
  a `CandidateError` is printed, never raised. It takes a `models_dir` widget, made absolute,
  because `SemanticEngine` resolves a relative one against the installed package. Run end to end
  in the suite with `tests/fakes/fake_dbutils.py`.
- (Plan 44, S06.4) `skifer candidates … --json` stays parseable: the engine start-up and the
  decision's DDL print to stderr, as `candidates validate` already did for its schema warning.
- (Plan 44, S06.2) `CandidateService` gains the decisions that publish or retire a metric.
  `approve` revalidates coherence and publishes at level 1 by human decision: only
  `residue_present` and `undeclared_join` may be waived (recorded under `evidence.waived`); a
  missing table, an uncertified source, an unsafe fanout or an invalid schema raise
  `ApprovalRefusedError` before any DDL. `promote` (level 2) leaves the state unchanged and writes
  two managed drafts — the pipeline (default `schemas/.drafts/candidates/<name>.yaml`, refused
  outside a `.drafts` segment) built on `metric_definition`, with `data_product`, `contract`
  (`grain` = `group_by`), a `semantic` seed carrying `source_candidate_id`, a `candidates.<name>`
  delta sink and `_generated_by: metric_candidates`; and the semantic model under
  `semantic_models/.drafts/` — after the staged pipeline loaded and its projection passed
  `SemanticValidator`. Both files are created with `O_EXCL`: if either exists, even when it
  appears after the check, neither is kept (`OutputExistsError`). Converted filters are returned
  as `filters_to_dimensions`. `demote` drops the metric view then the view (`DROP VIEW IF
  EXISTS`), clears the published names, retires the index entries, and with `replaced_by` (a
  candidate id or `model:<model>.<metric>`) records a symmetric `replaced` event.
- (Plan 44, S06.3) The pipeline `semantic:` seed accepts an optional `source_candidate_id`
  (`candidate:v1:<64 hex>`, validated at load), kept on `ParsedSemanticSeed` and copied into the
  managed draft's `metadata` — absent otherwise, so a pipeline that never was a candidate keeps the
  same draft byte for byte. When `skifer semantic sync --promote` writes such a model, it appends a
  `certified` event to the candidate's history (`decided_by="system:semantic_sync_promote"`, the
  recomputed `semantic_layer_version`). Best-effort: an absent store, an unknown candidate or any
  failure logs a WARNING on `skifer.candidates` with the error class only, never fails the promotion.

### Fixed

- Post-Plan-43 documentation sync: `docs/index.md` still said "Eighteen runnable examples" (24
  exist now); `docs/getting_started.md`'s "Where to go next" table stopped at example 18 and never
  listed examples 19–24 (`rule_optimizer`, `builder_and_orchestration`, `hub_routing`,
  `quality_agent`, `openlineage`, `project_analyzer`), a pre-existing gap unrelated to Plan 43 that
  made those six examples unreachable from that one navigation table (they were still reachable
  elsewhere, so `tests/test_examples.py`'s reachability test never caught it); top-level `README.md`
  never mentioned the project analyzer at all, unlike comparably major features (Governed
  Capabilities, Supervised Adaptive Gold) which each get their own section there. Added a "Project
  Analyzer" `README.md` section and `Key Capabilities` bullet, six new rows to the
  `getting_started.md` table, and corrected the example count in `docs/index.md`. `mkdocs build
  --strict` and the full test suite (including `tests/test_docs_navigation.py`) pass with no new
  failures.

## [4.0.0] - 2026-10-27

### Added

- New optional extra `pip install -e ".[analyzer]"` (`sqlglot>=25`) and a `skifer.analyzer` package —
  the deterministic front-end of the project analyzer (Plan 43 — 43.0), which turns existing SQL
  into a first draft of Skifer pipeline YAML. `frontends.split_sql_file()` splits a `.sql` file into
  statements on top-level `;` without needing `sqlglot` (tracks single-quoted string literals with
  Spark/Databricks's `\'` escape convention, `--` line comments and `/* ... */` block comments), so
  the core package reports *where* a statement starts even without the optional dependency installed.
  `parser.parse_script()` lazily imports `sqlglot` (dialect `databricks` by default) to parse each
  statement, raising `AnalyzerDependencyError` with an install hint if it's missing and
  `StatementParseError` naming the offending file/line on a bad statement — `skifer` and
  `skifer.analyzer` themselves import cleanly without `sqlglot` on the path.
  `inventory.inventory_corpus()` walks the parsed AST and reports a raw node-type inventory (join
  types, scalar functions, aggregates, window functions, subqueries, CTEs, unions, `CASE`
  expressions, `GROUP BY`/`HAVING`) — the coverage baseline the mapper (43.2) will be measured
  against, with no translation to the Skifer grammar yet. New CLI command
  `skifer analyze <path-or-glob>... --inventory [--dialect DIALECT]` prints it. New synthetic SQL
  corpus under `examples/24_project_analyzer/legacy_sql/` (8 scripts) exercising every pattern the
  plan requires: a recurring expression across 3+ scripts, two business-logic variants of the same
  metric, a literal-variant divergence, a CTE reused by both branches of a `UNION ALL`, a scalar
  subquery repeated byte-for-byte across two scripts, a base-table `WHERE` vs. a post-join `WHERE`
  on an outer-joined table, a `ROW_NUMBER()`/`WHERE rn = 1` dedup, a `LAG()` window residue, and an
  apostrophe literal escaped the way Spark/Databricks SQL actually parses it (`\'`, not sqlglot's
  ANSI-only `''` convention — see the project analyzer plan's risk table for the parsing divergence
  this surfaced between `sqlglot`'s `databricks` dialect and real Spark/Databricks engine behavior).

- New top-level `where:` / `where_groups:` post-join filter block (Plan 43 — 43.1). Unlike a
  table-level `filter:`/`filter_groups:`, which runs before the join, `where`/`where_groups` runs
  after every join and before `business_rules`, on the already-joined DataFrame — the only way to
  express a predicate that collapses an outer join back to an inner join on that condition (e.g.
  `LEFT JOIN refunds WHERE refunds.status = 'APPROVED'`), which a pre-join `filter:` cannot do.
  Same grammar as table-level filters (string list, `column:operator:value`, or dict mapping),
  `where_groups:` is an OR-of-ANDs like `filter_groups:`. Columns are **not** alias-qualified (no
  `alias.column` form — rename upstream via `fields:` to disambiguate). Compiled into the `WHERE`
  clause of `compile_select()`'s generated SQL (participates in a materialized view's definition
  hash) and applied via `SparkBackend.build_filter()` in the DataFrame pipeline. Validated at
  load time: requires at least one table, operators validated against the same catalog as
  table-level filters (aliases resolved at IR-parsing time, same as `filter:`).

- Deterministic SQL -> Skifer schema mapper, round-trip oracle and report (Plan 43 — 43.2), in a
  new `skifer.analyzer.mapper`/`roundtrip`/`report` modules. `map_statement()` turns one parsed SQL
  statement into a Skifer schema draft with no LLM involved: FROM/JOIN (compact and composite equi-
  join keys, join-type mapping, non-equi joins rejected), WHERE (push-down to table-level `filter:`/
  `filter_groups:` vs. the post-join `where:`/`where_groups:` per the outer-join-nullability rule,
  one bounded OR-of-ANDs group, `IS (NOT) NULL`/`IN`/`BETWEEN`/`LIKE` and their negations, a non-
  blocking residue flagging `NOT IN`'s NULL tri-valued-logic pitfall), `SELECT` (bare columns,
  literals, scalar op chains, N-branch `CASE WHEN`, an `expr:` fallback for anything else — non-
  blocking per D7), `SELECT DISTINCT` (-> `quality_checks.drop_duplicates_on` on the single source
  table), `GROUP BY`/`HAVING` (-> the declarative `aggregate:` block, `COUNT(*)`/`COUNT(DISTINCT)`
  special-cased), and the `ROW_NUMBER() OVER (...) ... WHERE rn = 1` dedup pattern (->
  `preprocess.qualify`). CTEs, `UNION`/`UNION ALL`, subqueries anywhere outside that one recognized
  dedup shape, and other window functions are out of this module's scope and mark the statement
  `needs_curation` (not emitted) with a named, non-crashing reason — the DAG/splitting work of 43.3
  is what resolves them. `roundtrip.verify()` is the oracle: it compiles the mapped draft back to
  SQL through the same Spark-free `parse_schema -> parse_to_ir -> compile_select` path the
  materialized-view compiler uses and compares it structurally against the source (output column
  names/expressions, base tables, join signatures, and the WHERE predicate as a DNF of qualifier-
  stripped conjuncts, tolerant of push-down placement and of cosmetic paren/operand-order
  differences) — `verified`, `divergent`, `unverified` (a construct `compile_select` itself refuses,
  e.g. `preprocess.qualify` or `drop_duplicates_on`, reported with the compiler's own reason, never a
  crash), or `skipped` (`needs_curation`, not emitted). `report.build_report()` ties both together
  into an `AnalysisReport` (exit code `0` only when every statement mapped, verified and carries no
  residue; `2` otherwise), serialized by an explicit field-by-field allowlist — never `asdict` — the
  same discipline `semantic/evidence.py` uses. New CLI flags on `skifer analyze`: `--dry-run` prints
  the report (`--format md`, the default, or `--format json`) and exits with its code; writes nothing
  to disk. Against the 43.0 synthetic corpus: 5/8 statements map and verify cleanly, 3/8
  (CTE-reuse-across-branches, scalar-subquery reuse, a `UNION ALL`) are `needs_curation`, resolved by
  43.3's DAG/splitting work.
  Four real bugs found and fixed while building this against hand-written statements beyond the
  corpus (none of which the corpus itself exercised): a CTE's `WITH` clause went undetected because
  sqlglot suffixes an arg key colliding with a Python keyword (`with_`, not `with`), so a `WITH ...
  SELECT` statement was silently mapped as if the CTE's name were a real physical table, dropping the
  CTE's own filter and source table entirely; `NOT LIKE` parses as `Like(negate=True)` rather than
  `Not(Like(...))` (unlike `NOT IN`/`NOT BETWEEN`/`IS NOT NULL`, which do wrap in `Not`), so the
  mapper silently dropped the negation and mapped it as a plain `LIKE`; the `ROW_NUMBER()=1` dedup
  pattern re-ran the generic WHERE mapper on its own already-consumed predicate, adding a spurious
  `filter: [rn:equals:1]` referencing a column that no longer exists post-dedup; and a parenthesized
  AND branch inside an OR (`(a = 1 AND b = 2) OR c = 3`) wasn't recognized as mappable because the
  flattening walk didn't see through the wrapping `Paren` node.
  Also documents (and works around, oracle-side only) a `sqlglot`-`databricks`-dialect-specific
  limitation: `compile_select()` emits ANSI-standard doubled-quote (`''`) apostrophe escaping, which
  this sqlglot version's `databricks` dialect misparses as implicit string concatenation rather than
  one escaped literal (real Spark/Databricks supports `''` correctly) — the oracle rewrites it to a
  backslash escape before its own internal re-parse so this sqlglot-only quirk doesn't read as a
  false divergence; the compiled SQL returned to the caller is untouched and remains valid.

- Corpus-wide dependency graph and CTE/subquery splitter (Plan 43 — 43.3), in new
  `skifer.analyzer.dag`/`splitter` modules. `dag.build_dag()` builds a materialized-table (CREATE/
  INSERT target) graph, resolving CTE/temp-view names away to the real base tables they ultimately
  read; a cycle raises `DagCycleError` naming the exact cycle. `dag.infer_layer()` assigns
  bronze/silver/gold from a target's own schema-name segment (`bronze`/`silver`/`gold`/`stg`/
  `staging`/`dwh`/`mart`, exact segment match, never a substring) when present, else zero in-degree
  -> bronze, an aggregate or an exclusively-external consumer -> gold, else silver — always with a
  `(layer, reason)` pair. `splitter.split_corpus()` classifies every script-level CTE/subquery,
  deterministically and without an LLM: read by several branches of the *same* script with the same
  WHERE predicate -> one shared `partials:` child; several branches with *different* predicates ->
  one partial per branch, each keeping only its own predicate; the same definition (qualifier-
  stripped canonical SQL) recurring across *different* scripts -> one proposed Silver intermediate
  table, every consuming script rewritten to read it (deduplicated once per corpus, not once per
  consuming script); read exactly once -> inlined as a literal derived-table subquery in its one
  consumer. A recurring scalar subquery (`(SELECT FUNC(col) FROM table)`, one aggregate over one un-
  joined/un-grouped/un-filtered source) shared across statements becomes its own grand-total
  intermediate table (`add_columns: [[literal:1, _group]]` + `aggregate:` — Skifer's single-row-
  without-a-real-key idiom) with consumers rewritten to a `CROSS JOIN`. `report.build_split_report()`
  ties both together: a `## Découpage` Markdown section (or the JSON equivalent) with a `graph LR`
  Mermaid rendering of the materialized-table DAG and, per partial/intermediate table, its readers
  (detected from the final mapped `tables:` of every `main` unit, not a name-match heuristic) and
  whether it independently maps and round-trip verifies — a corpus cycle is reported, never raised,
  past this function. New CLI flag `skifer analyze --dry-run --split` appends this section (`--format
  json` adds a `"split"` key); without it, output is unchanged. Against the 43.0 corpus: statements 05
  and 07 (previously `needs_curation`) now fully resolve to `verified` once their shared CTE/subquery
  is split out; 08 partially resolves — `monthly` and `latest_snapshot` correctly classify as a shared
  partial and an inlined CTE respectively, and the one remaining `LAG()` branch still surfaces its own
  precise `window_function_unsupported` residue instead of one opaque blocking reason for the whole
  statement.
  Two real, pre-existing 43.2 mapper bugs found and fixed while exercising statements the splitter
  newly makes reachable (neither was caught by 43.2's own tests, since neither shape existed in the
  corpus before splitting produced it): a `ROW_NUMBER()=1` dedup `FROM` combined with another `JOIN`
  in the same body silently discarded that join (`return tables, [], set(), True` short-circuited
  before the join loop ran) instead of surfacing a residue — now an explicit, blocking
  `qualify_dedup_with_join_unsupported`; and `CROSS JOIN` was never recognized as its own join kind,
  misclassifying the synthesized intermediate-table `CROSS JOIN` as `non_equi_join_unsupported` (a
  `CROSS JOIN` carries no `ON`/`USING` to satisfy the equi-join check it fell through to).
  Deliberately out of scope for this slice, to be picked up by 43.4 (fingerprints/shared rules/
  emission): `metadata.layer_reason` is not yet threaded onto `SplitUnit` itself (`infer_layer()`
  works and is tested standalone); nothing is written to `schemas/.drafts/` yet — `--split` only
  reports.

- Structural fingerprinting, recurring-pattern detection and validated emission (Plan 43 — 43.4),
  in new `skifer.analyzer.fingerprint`/`patterns`/`emitter` modules, plus a new `skifer analyze
  --emit` CLI mode. `fingerprint.expression_fingerprint()` hashes a `sha256:v1:…` canonical
  rendering of one scalar expression (column qualifiers stripped, literals optionally abstracted
  to a typed `STRLIT`/`NUMLIT` placeholder, commutative `+`/`*` operands sorted by their own
  canonical text) — insensitive to `PYTHONHASHSEED` and to cosmetic operand order, never to the
  original AST object identity; `fingerprint.subquery_fingerprint()` does the same for a `SELECT`
  by `(tables, filters, projection)`. `patterns.find_patterns()` collects every recognized scalar
  expression (`CASE`, `COALESCE`, `UPPER`/`LOWER`/`TRIM`/`CAST`, arithmetic over columns/literals —
  a bare column or constant is a passthrough, not a pattern) from every `SELECT` in the corpus and
  classifies it against named, explainable `PatternThresholds` (`min_occurrences=3`,
  `min_scripts=2`, same discipline as `adaptive/recommender.py`): a shape recurring often enough
  becomes a `SharedRuleCandidate` (`is_parameterized` when only its literals vary across
  occurrences); the same output alias computed by two or more structurally different formulas
  becomes a `DivergenceFinding` — both named side by side, never arbitrated (D7); anything
  recurring but short of the threshold is still reported as `BelowThresholdCandidate`, never
  silently dropped. Grouping abstracts literal *values*, never column *identity* — two expressions
  over different columns that merely share an operator shape stay independent singletons and are
  reported nowhere, so unrelated business concepts are never merged into one bogus rule.
  `emitter.emit_corpus()` stages, validates (`parse_schema` for a draft, `ast.parse` +
  `RuleAnalyzer.analyze_source` for a rule stub) and publishes drafts under
  `<out_dir>/schemas/.drafts/…` and shared-rule stubs (always a `F.expr("<fragment>")` body in this
  slice) under `<out_dir>/rules/_generated/…`, atomically (same tempfile-plus-`os.replace` pattern
  as `write_yaml_atomic`). Every artifact carries a `_generated_by: project_analyzer` marker and a
  source hash: re-emitting against an unchanged corpus is a byte-for-byte no-op (`unchanged`), a
  file that exists without the marker is never overwritten (`refused_exists` — presumed
  hand-edited), and a draft whose wiring would reference a `partials:` name is skipped rather than
  rewired (deferred — no statement in the 43.0 corpus needs it). A new `dry_run=True` mode stages
  and validates everything without reading or writing `out_dir` at all, so a caller can learn
  whether a residue exists before a single byte is touched. New CLI flags on `skifer analyze`:
  `--emit [--out DIR] [--min-occurrences N] [--min-scripts N] [--strict]`. `--out` defaults to the
  current directory (the project root); without `--strict`, residues are reported but whatever
  validates is still written (exit `2`); with `--strict`, a dry preflight decides every skipped-unit
  and failed-validation residue *before* any write, so a strict refusal (exit `2`) touches zero
  files — only a target file that already exists without the marker can't be known without reading
  the real `--out`, so that one is still checked during the real write and reported with its own
  exit code (`4`) regardless of `--strict`. Against the 43.0 corpus: `country`
  (`UPPER(TRIM(country))`, 3 occurrences across 3 scripts) promotes to a shared rule wired into
  `stg_customers`/`orders_enriched`'s `business_rules:`; `discount` (`COALESCE(discount, 0)`, 2
  occurrences) stays below threshold; `net_margin` (two different formulas in
  `06_gold_margin_v1.sql`/`07_gold_margin_v2.sql`) is a divergence; 7 drafts and 1 rule stub are
  written, 5 units skipped (3 partials not yet rewired, plus `05_silver_customers_geo.sql` and
  `08_kpi_monthly.sql`, whose bare `SELECT`s have no materialized target to draft). New example
  `examples/24_project_analyzer/` (`README.md` + `run.py`) runs `--dry-run`, `--dry-run --split`
  and `--emit` end to end against the corpus, Spark-free.

- Data-level parity run (Plan 43 — 43.5), in a new `skifer.analyzer.parity` module plus a new
  `skifer analyze parity` CLI subcommand — the first part of the project analyzer that touches
  Spark: proof on real data before a cutover, instead of trusting the SQL mapping alone.
  `ParityRunner(engine).run(draft_schema_dict, target_layer, against=fqn, key=[...])` runs the
  draft via `engine.run_process_to_table()` into a disposable `_skifer_parity_<uuid>` table —
  never the draft's own eventual target, never the legacy table itself — then drops it once
  compared, even on failure. `compare_tables()` measures row counts, columns (names and declared
  types), a `sha256:v1:…` hash of rows sorted by the declared key (or by every common column when
  none is given), and, with a key, a per-column count of rows that differ among matched keys (via
  a full outer join on the key, never on a positional zip). `ParityReport.to_dict()` is an explicit
  field-by-field allowlist, the same discipline as `SemanticEvidence.to_dict()` and the incident
  alert payload in `observability/alerts.py`: no field on the dataclass can hold a raw cell value —
  only counts, booleans, hashes and column names, so the report is safe to paste into a ticket.
  `skifer analyze parity <draft.yaml> --against <fqn> --target-layer <layer> [--key col,…]
  [--config PATH]` — exit `0` identical, `5` a measured discrepancy, `1` a technical error.
  `--target-layer` is a necessary addition beyond the plan's own abbreviated CLI sketch:
  `run_process_to_table()` requires it explicitly (same as every other engine caller — there is no
  existing convention in this codebase for inferring it from a bare schema dict), and it is only
  ever used to resolve the disposable table's sandboxed schema, never the draft's real target.
  `analyze_parser`'s existing `paths` positional is `nargs="+"` and greedy, so nesting a subparser
  under it for `parity` would have swallowed the first legacy-SQL path as a command name instead —
  breaking every existing flat `skifer analyze <paths>…` invocation. `skifer analyze parity …` is
  instead intercepted in `main()` before argparse ever sees it and routed to its own parser, so the
  flat `analyze` parser is untouched byte-for-byte. New tests in `tests/test_analyzer_parity.py`
  (`ParityReport`/`ColumnDifference`/the row-hash helper are pure Python and need no Spark; two
  Spark-fixture tests prove a faithful draft reports `identical=True` against a legacy table built
  from the same rows, and a draft with a wrongly-pushed filter is caught via `rows_only_in_legacy`)
  and `tests/test_cli.py` (the new subcommand's argument wiring and exit codes, with the engine and
  `ParityRunner` both mocked). The two Spark-fixture tests in `test_analyzer_parity.py` could not be
  executed on this machine — no local JRE, the same pre-existing gap already noted for the rest of
  the Spark-backed suite — so they are verified by inspection only; every Spark-free test above,
  `ruff check src/`, and the full non-Spark suite (no new failures beyond that same pre-existing
  JRE gap) all pass.

- Constrained, optional LLM enrichment of the project analyzer's output (Plan 43 — 43.6), in a new
  `skifer.analyzer.llm_enrichment` module wired to a new `--enrich` flag on `skifer analyze --emit`.
  `enrich(report, draft_output_columns, provider=…)` proposes, per `SharedRuleCandidate`, an advisory
  rule name and a one-sentence docstring from its canonical, qualifier-stripped expression shape
  alone (never a table name, join condition or filter value); per draft, a one-sentence description
  from its `select_final` output column names alone (new `emitter.list_draft_output_columns()`, a
  small additive export reusing the existing internal draft collection); and fingerprint-grouping
  proposals across candidates, never auto-applied. Every LLM response is parsed as closed JSON —
  any key outside that call's allowlist rejects the whole response with a named reason, mirroring
  `SemanticBuilder.build_from_projection()`'s own `_ALLOWED_NEW_METRIC_KEYS` discipline — and a
  proposed rule name is validated against `^[A-Za-z_][A-Za-z0-9_]*$` but never used to rename the
  generated function or its `business_rules:` wiring: renaming there would cross from naming into
  structure, which an LLM never decides in this codebase. `--enrich` adds an `"enrichment"` key to
  the existing `--emit` JSON report; it changes nothing written to `--out` in this slice, and with no
  LLM provider configured it is a silent no-op (empty result, report otherwise unchanged, exit code
  unaffected) — the existing `emit_corpus()` call path and its own tests are untouched. **Scope cut,
  stated plainly:** a `needs_curation` fragment's proposed rule body (the plan's third 43.6 bullet)
  is not enriched in this slice — the mapper (43.2) records only an abstract residue message for
  such a fragment, not an isolated, qualifier-stripped expression node the way `fingerprint.py`
  produces for a scalar expression, and sending the statement's full SQL text instead would leak
  exactly the table names, join conditions and literal values this module exists to keep away from
  the LLM; deferred rather than guessed at. New `tests/test_analyzer_llm_enrichment.py` (a
  `FakeProvider` stands in for `LLMProvider`, fully Spark-free, no mocked network call needed) and
  new assertions in `tests/test_cli.py` for the `--enrich` wiring. `ruff check src/` and the full
  non-Spark suite pass with no new failures beyond the same pre-existing JRE gap.

- Notebook front-ends for the project analyzer (Plan 43 — 43.7, first sub-point): `skifer analyze`
  now also accepts a Databricks `.py` notebook export or a Jupyter `.ipynb` notebook, dispatching on
  extension to a new `parser.parse_notebook()` that reuses the exact same sqlglot parsing as
  `parse_script()`. `frontends.split_py_notebook()` splits a `.py` export on its `# COMMAND
  ----------` cell separator, recognizes a `%sql` magic cell (every line prefixed `# MAGIC`) and
  feeds its content through a newly extracted `split_sql_text()` (the text-based core
  `split_sql_file()` already had, now reusable with a `line_offset` so a reported line stays
  relative to the real file, not the cell); any other magic (`%md`, `%scala`, `%r`, `%sh`, `%run`)
  has no embedded SQL this front-end extracts and is skipped, not reported — a residue is for a
  recurring pattern this package could not translate, not every cell in a different language.
  `frontends.split_ipynb_notebook()` does the same for a `.ipynb`'s `%%sql`-magic code cells, tagging
  each statement's `source_path` as `<path>::cell:<index>` — the same `::`-suffix convention 43.3's
  splitter already uses for a synthetic statement, so "distinct scripts" counting elsewhere in the
  analyzer still groups every cell under the one real notebook file. A plain Python cell (no `%sql`
  magic) is scanned by new `frontends.extract_spark_sql_calls()` for a `spark.sql(...)` call via the
  standard library's `ast` module: only a single positional literal string argument is accepted: an
  f-string, a variable, string concatenation or a keyword argument is reported as a new
  `ExtractionResidue` (never interpolated, never guessed at — the same "report, never silently drop"
  discipline the mapper already applies to a construct it cannot map). `run_analyze_command` and
  `_run_analyze_emit`'s fresh re-parse step both dispatch through a new `_parse_source_file()` helper
  that resolves a notebook statement's real file (stripping the `::cell:N` suffix) before re-parsing
  — `--dry-run`, `--emit` and `--inventory` all work unchanged on a notebook path, exactly as they do
  on a `.sql` file. New `tests/test_analyzer_frontends.py` and new `TestParseNotebook` tests in
  `tests/test_analyzer_parser.py`; `ruff check src/` and the full non-Spark suite pass with no new
  failures beyond the pre-existing JRE gap. The query-history sub-point of 43.7 (Databricks SDK,
  `system.query.history`) is tracked separately, as the plan itself calls it out as its own
  sub-point.

- Query-history front-end for the project analyzer (Plan 43 — 43.7, second sub-point): new
  `analyzer/history.py` and `skifer analyze history --warehouse-id ID --days N [--schema CAT.SCHEMA]
  [--profile NAME]`, feeding `system.query.history` statement text through the exact same
  `--inventory`/`--dry-run`/`--emit` pipeline a `.sql` file or notebook already goes through.
  `fetch_query_history()` runs a single `SELECT statement_id, statement_text, start_time FROM
  system.query.history WHERE start_time >= current_timestamp() - INTERVAL N DAYS` through the
  Databricks SDK's Statement Execution API (the same SDK surface
  `SparkBackend.execute_sql_on_warehouse` already uses for a materialized view's DDL — Plan 28) and
  polls it to completion with a standalone copy of that poller's loop, not an import from
  `spark_backend.py`: that module imports `pyspark` at module level, which would make the analyzer
  package — deliberately Spark-free everywhere else — require a JRE just to fetch query text.
  **Never selects an author/user column**: the fetch statement reads only `statement_id`,
  `statement_text` and `start_time`, so there is no identity to omit from a later report — it is
  never read in the first place, a stronger guarantee than redacting it afterwards. **Never reads a
  query's result data**, only its text. `--schema`, when given, filters the *fetched statement text*
  (a case-insensitive substring check) rather than a `WHERE` clause pushed into
  `system.query.history`: `statement_text`/`start_time`/`statement_id` are that system table's
  documented stable columns, and this module does not assume a particular lineage-column name for
  which schema or table a statement touched, since that is not part of the same stable contract —
  a deliberately conservative choice over guessing at an unverified column name. Deduplication is by
  a versioned content fingerprint (`sha256:v1:`, whitespace- and case-normalized) over the statement
  text, the same discipline `fingerprint.py` already uses for a recurring expression (Plan 43 —
  43.4). `_run_analyze_emit`'s own fresh-reparse step (used by both the flat `skifer analyze` and
  this new subcommand) was changed to re-parse directly from each already-held `Statement.text`
  rather than re-reading the original file from disk — `Statement.text` is immutable (only the
  sqlglot AST is mutated in place by `split_corpus`/`map_statement`), so this gives the same fresh,
  unmutated AST without a second disk read, and, as a side effect, without assuming `source_path` is
  a real file at all; a query-history statement's `source_path` (`system.query.history::<id>`) never
  was one. `run_analyze_command`'s own `--inventory`/`--dry-run`/`--emit` dispatch was factored out
  into a shared `_run_analyze_modes()` so the new subcommand runs the identical mode logic rather
  than a parallel copy. New `tests/test_analyzer_history.py` (a fake Databricks SDK `WorkspaceClient`
  stands in — fetch, dedup, schema filter, author/result-column omission, and a PENDING→RUNNING→
  SUCCEEDED poll, all without a live workspace) and new CLI-level tests in `tests/test_cli.py`.
  `ruff check src/` and the full non-Spark suite pass with no new failures beyond the pre-existing
  JRE gap.

- Documentation for the project analyzer (Plan 43 — 43.8, closing the plan): new
  `docs/project_analyzer.md`, a full guided walkthrough against `examples/24_project_analyzer/`
  covering every mode (`--inventory`, `--dry-run`/`--split`, `--emit`, the notebook and
  `system.query.history` front-ends, `analyze parity`, `--enrich`), how to read the report and its
  exit codes, and the "the LLM never decides structure" rule in full — cross-linked with `core.md`'s
  own quick-reference section and added to `mkdocs.yml`'s nav under "Building pipelines". A stale
  line in `examples/24_project_analyzer/README.md` claiming DAG-aware partial wiring,
  fingerprint-sharing and LLM-assisted naming were still "ahead" was corrected — all three shipped in
  43.3/43.4/43.6, before this line was last touched. `CLAUDE.md`/`AGENTS.md` gained the `analyzer/`
  package listed under "Package structure" (every module, Plan 43 included, was undocumented there
  until now) and a prose "Project analyzer (`skifer analyze`) — Plan 43" section matching the style
  of every other feature section. `mkdocs build --strict` passes cleanly (verified via `uv run
  --extra docs`, since `[docs]` was not previously installed in this environment — a genuinely new
  check, not a rerun of a stale pass): the first attempt surfaced one real broken anchor link in the
  new page (`core.md`'s heading slug drops one hyphen that a naive guess from its Markdown text
  would keep), fixed before this entry. Closes Plan 43 — all of 43.0 through 43.8 are implemented.

### Fixed

- `tests/test_analyzer_parity.py::test_parity_runner_detects_a_wrongly_pushed_filter` (Plan 43 —
  43.5) put `filter:` on the draft schema dict's top level instead of inside its `tables:` entry —
  an invalid placement the loader silently ignores, so the draft ran unfiltered and the test's own
  assertions (`identical is False`, a dropped row) passed against an unfiltered result for the
  wrong reason. This test needs a real local Spark/Delta session and could not run on this machine
  until now (no local JRE — see the `docs: note the local JRE prerequisite` entry below); it was
  previously verified by inspection only, which missed the misplaced key. Installing a local JRE
  (Homebrew `openjdk@17`) made it possible to actually run this test for the first time, which
  surfaced the failure; fixed by moving `filter:` onto the table entry, where `schema_loader.py`
  actually reads it. No production code changed — this was a test-fixture bug, not a
  `ParityRunner`/`compare_tables` defect.

### Changed

- **Examples réécrits au minimum.** Les 23 `examples/*/run.py` sont des scripts plats (plus de
  `main()`, de garde `__main__`, d'assertions défensives ni de narration imprimée) : 2 356 → ~1 400
  lignes, sortie inchangée hormis quelques lignes de confirmation sans valeur (« Temporary … removed »),
  retirées aussi des README. La règle de l'exemple 05 vit dans `examples/05_rules_join_aggregate/rules.py`,
  que les exemples 11 et 21 chargent directement ; le YAML de l'exemple 23 est sorti dans
  `examples/23_openlineage/pipeline.yaml`.

## [3.1.2] - 2026-10-19

### Fixed

- `AgenticHub`'s LLM intent-classification fallback (free-form questions with no matching keyword)
  could route to `lineage`/`dictionary`/`quality`/`builder` even when that agent isn't configured in
  the hub, and `_dispatch` treated it as a hard `"Agent '<x>' non configure dans ce hub."` error
  instead of falling back to GenBI — on a hub exposing only GenBI, a free-form metrics question like
  "l'évolution mensuelle du CA des commandes" could be misrouted and fail outright. Fixed by
  restricting `_llm_classify_intent`'s candidate intents (and its system prompt's per-intent
  descriptions) to the agents actually configured on the hub, and by falling back to GenBI in
  `_dispatch` only when the intent came from that LLM fallback — an explicit keyword-detected
  request for an unconfigured agent still returns the "non configure" error as before.
- A failed Spark/Spark Connect query (e.g. an `AnalysisException`) leaked its full message —
  including the `JVM stacktrace:` marker and thousands of characters of `at org.apache.spark...`/
  `at com.databricks...` frames — into `AgentResponse.error`/`QualityResponse.error`, and from there
  into the Markdown rendered for Playground/the supervisor. Fixed by sanitizing the message at the
  point each agent builds its error response (new `agentic/_errors.py::sanitize_exception_message`),
  keeping only the readable prefix (error code, short message) up to the `JVM stacktrace:` marker (or
  the first stack-frame line when that marker is absent) and capping the result's length; the full
  original message is still available via `exc_info=True` logging. The Provenance block is unaffected
  — it reads only from `evidence`, never from `error`.

## [3.1.1] - 2026-10-19

### Fixed

- `SparkBackend._append_certification` (contract/run/check certification rows) relied on Spark's
  single-row schema inference, which fails with `CANNOT_DETERMINE_TYPE` as soon as one column is
  entirely `None` in that row — the case for every `STARTED` `RunEvent` (`target_fqn`/`staging_fqn`/
  `quarantine_fqn` all unset) on both Spark Connect and classic Spark. Certified publication could
  never write its first `STARTED` event, blocking the whole `data_product` pipeline before any Gold
  write. Fixed by giving each of the three certification tables (`contract_definitions`,
  `materialization_runs`, `check_results`) an explicit schema, the same pattern already used by
  `upsert_incident` and `append_semantic_usage_event`.

## [3.1.0] - 2026-10-16

### Changed

- `SkiferResponsesAgent` (Plan 41) répond en Markdown (`serving/_markdown_renderer.py`) : le Playground et le
  superviseur rendent le texte en Markdown, si bien que la réponse en texte brut y perdait son saut de ligne et
  affichait les flottants bruts (`total_revenue: 16200985.329999981`). Un KPI affiche désormais le `label` de la
  métrique (sinon sa `description` si elle est courte) et une valeur au format français (`16 200 985,33`), une
  ventilation devient un tableau Markdown de 30 lignes au plus — triée, puisque la requête n'a pas d'`ORDER BY` :
  un axe temporel dans l'ordre chronologique, toute autre ventilation par sa première mesure décroissante —, et la provenance est un bloc séparé qui explique
  le statut de certification (`NOT_EVALUATED` → « non évaluée (gate de certification désactivé) »). Les règles de
  divulgation ne changent pas : aucune valeur de filtre, le maillon le plus faible l'emporte. La CLI et l'API
  locale gardent le texte brut de `hub_response_to_text`.

### Fixed

- Gate de certification sémantique (Plan 29) : sur Databricks, un modèle dont la `table` est en deux parties
  (`gold.kpi_orders`) était toujours refusé `MISSING` en `warn`/`enforce`, même publié en mode certifié. Le
  resolver lit cette table dans le catalogue du moteur et la publication enregistre le run sous ce nom à trois
  parties (`sts_demo_catalog.gold.kpi_orders`), alors que le gate cherchait le nom nu. `SemanticEngine` cherche
  désormais d'abord sous le nom qualifié par le catalogue, puis sous le nom nu, et la certification garde le nom
  du modèle dans la preuve.
- `ContractExtractor` ne dérive plus de `FilterInvariantCheck` pour un filtre de source portant sur une colonne que
  la sortie ne publie pas (absente de `select_final` ou de `aggregate`). Le check s'évalue sur la table publiée :
  un filtre `status:in:completed,shipped` suivi d'un `select_final` sans `status` échouait en erreur SQL à chaque
  publication certifiée, avec une trace Spark complète dans les logs. Avec `keep_all_columns`, la sortie n'est
  pas connue et le check est conservé.

## [3.0.3] - 2026-10-16

### Added

- Workflow `Release` (`.github/workflows/release.yml`) et `scripts/release.py` réparé : la montée de version se
  lance à la demande (`gh workflow run release.yml -f bump=patch|minor|major`, avec `dry_run` possible). Il exige
  une CI verte sur `main`, met à jour `pyproject.toml`, `uv.lock`, `docs/install_databricks.md` et le
  `CHANGELOG.md`, pousse le commit `chore(release)` et le tag `vX.Y.Z`, puis déclenche la publication PyPI.
  `release.py` refusait de tourner depuis le passage à la publication de confiance (il cherchait des secrets
  `PYPI_API_TOKEN` qui n'existent plus). `CLAUDE.md` décrit la procédure.

### Fixed

- `SkiferResponsesAgent.predict()` (Plan 41.4) ne mettait pas de `id` au niveau racine de
  `ResponsesAgentResponse`. MLflow accepte ce champ comme optionnel (`None`, et le serialiseur
  l'omet alors de la réponse), mais le schéma strict de l'API Responses d'OpenAI l'exige : un
  client qui valide contre ce schéma rejette la réponse. Trouvé en validant la réponse en direct
  de l'endpoint `skifer-agent` sur le workspace (Plan 41.9) contre plusieurs schémas connus.
  `id=str(uuid4())` au niveau racine, en plus de celui déjà posé sur l'item de sortie.

## [3.0.2] - 2026-10-15

### Fixed

- `build_hub` (`serving/_agent_core.py`, Plan 41.4) construisait `SkiferEngine(config_manager=
  ConfigurationManager(config_path=config_path))` — un kwarg qui n'a jamais existé sur
  `SkiferEngine.__init__` (qui prend `config_path` directement). `log_agent` échouait donc à
  chaque appel réel avec `TypeError: unexpected keyword argument 'config_manager'`, masqué en CI
  car `tests/test_serving_agent_core.py` mocke entièrement `SkiferEngine`. Trouvé en déployant
  l'agent pour de vrai sur le workspace (41.9). `SkiferEngine(config_path=config_path)` ; le test
  de câblage vérifie maintenant ce kwarg précis pour empêcher une régression silencieuse.
- `SemanticValidator._check_metrics` refuse un `sql` de métrique qui commence déjà par un agrégat
  (`SUM(...)`, `COUNT(...)`, `AVG(...)`, `MIN(...)`, `MAX(...)`, insensible à la casse). `sql` est
  l'expression intérieure et `type` applique l'agrégat (`QueryResolver._build_metric_expr`) : un
  modèle où les deux se confondent produit `SUM(SUM(...))` et échoue à chaque requête, sans que la
  validation l'ait signalé. Mesuré sur un modèle généré par `SemanticBuilder` pour demo_sts.
- `SemanticBuilder._BUILDER_SYSTEM` dit maintenant explicitement que `sql` d'une métrique est non
  agrégé, et que `key` reprend exactement le modèle demandé plutôt qu'un gabarit
  `<model_name>.<split_value>` qui produisait des clés comme `sales.customers.customer_id` pour un
  modèle demandé sous `sales.customers`.

### Added

- `semantic/metric_views.py` (Plan 42.2) : traduit un modèle sémantique en *metric view* Unity
  Catalog — une vue que Genie sait interroger avec les dimensions et mesures de Skifer. Traduction
  pure (aucun Spark) ; l'expression d'une mesure est produite par `QueryResolver.aggregate_expression`
  — la même fonction qu'une requête sémantique exécute — pour qu'une mesure Genie et une métrique
  Skifer ne puissent pas calculer des chiffres différents sous le même nom. Périmètre v1 : modèles
  mono-table ; une métrique `semi_additive` ou un modèle avec des `relationships` est refusé
  (`MetricViewTranslationError`), leur sémantique dépendant de ce qu'une metric view ne respecte pas.
  `QueryResolver._build_metric_expr` est inchangé pour l'appelant (refactor pur).
- `SemanticEngine.publish_metric_views()` (Plan 42.3) : publie le catalogue (ou une sélection de
  modèles) en metric views, avec le même gate de certification par modèle que `create_view` (Plan
  29). Un modèle refusé — décertifié ou non traduisible — n'est pas publié et sa vue existante est
  supprimée (`DROP VIEW IF EXISTS`), sans bloquer la publication des autres modèles. Nouvelle clé
  d'environnement `semantic_metric_views_schema` (défaut `semantic`, suffixe sandbox en interactif,
  comme `semantic_views_schema`). `dry_run=True` n'exécute aucun DDL. `MetricViewReport` ne porte
  que des clés de modèle et du DDL — aucune valeur de donnée.
- `skifer semantic metric-views --catalog <c> [--schema semantic] [--models-dir …] [--model KEY]`
  (Plan 42.4) : affiche le DDL de chaque modèle sans Spark et sans gate de certification (traduction
  seule). Code de sortie `0` si tout se traduit, `1` si un modèle est refusé — sans empêcher
  l'affichage des autres.

## [3.0.1] - 2026-10-14

### Fixed

- `DatabricksProvider` falls back to the Databricks SDK credentials when `DATABRICKS_HOST` or
  `DATABRICKS_TOKEN` is not set. A notebook sets neither, so `log_agent` failed there on its first
  call to the chat endpoint, though the runbook runs it from a notebook. The SDK resolves the
  notebook's credentials or a `~/.databrickscfg` profile, and the authorization header is
  recomputed on each request, so a short-lived OAuth token is refreshed. Without any credential,
  the error names the two variables to set. An explicit `DATABRICKS_HOST` is kept.
- `DatabricksProvider` no longer fails on the Claude 5.5 endpoints, which answer 400 to any
  `temperature`. On a 400 that names `temperature`, the call is retried once without it and the
  provider stops sending it. Any other error is raised unchanged.
- `DatabricksProvider` reads the answer of a reasoning endpoint (`databricks-gpt-oss-*`), whose
  content is a list of reasoning and text parts: only the text parts are returned.

## [3.0.0] - 2026-10-14

### Added

- Added the runbook `docs/databricks_supervisor.md` (Plan 41.8): log the agent, serve it with
  Connect serverless, limit a Genie space to the tables tagged `CERTIFIED`, put both behind an
  Agent Bricks supervisor with routing descriptions, and the checks to run after each deployment.
  `scripts/deploy_to_databricks.py` now calls `log_agent` and takes `--llm-endpoint`; it still
  imported the removed `SkiferChatModel` and pinned PySpark and Delta into the endpoint. Whether the
  supervisor accepts a custom `ResponsesAgent` endpoint is not verified yet and the page says so.

- Added the `uc_certification_tags` environment option (Plan 41.7, default `false`). When `true`,
  a certified publication tags the promoted table in Unity Catalog through the existing
  `mirror_certification` (`certification`, `contract_version`, `definition_hash`,
  `skifer_owner`), so a Genie space can be limited to certified tables and Catalog Explorer shows
  the status. Nothing called `mirror_certification` until now. Only promotions are tagged: a
  quarantine leaves the table on its previous, still certified version. A tagging failure is a
  warning and never fails the publication. Tags are a snapshot at promotion: an expiry by
  `semantic_certification_max_age` is enforced by the semantic layer, not reflected in the tag.

- Added `skifer.serving.log_agent()` (Plan 41.6), which logs `SkiferResponsesAgent` with its
  `config` and `models_dir` artifacts, the LLM endpoint in `model_config` (the deployed endpoint
  then needs no `DATABRICKS_LLM_MODEL`), the endpoint and an optional SQL warehouse declared as
  resources, and `skifer[serving]` pinned to the installed version. An unknown installed version
  is refused rather than pinned as `==unknown`. Run it from a Databricks notebook: MLflow validates
  an agent by calling it while logging, so the hub is built and asked one question there —
  measured with MLflow 3.17, for an instance as well as for models-from-code.

- Added `tests/test_serving_mlflow_roundtrip.py` and a `serving` CI job that runs it (Plan 41.5):
  `SkiferResponsesAgent` is saved, loaded and called through real MLflow, with a hub that does not
  pickle, like a real one. It checks the Responses output, the evidence in `custom_outputs`, and
  that `scopes` sent in `custom_inputs` never reach the consumer context. Skipped without MLflow.
  `SkiferChatModel` shipped without such a test and could never be saved.

- Added `SkiferResponsesAgent` (`skifer.serving`), which serves the AgenticHub on Databricks Model
  Serving as an MLflow `ResponsesAgent` (Plan 41.4). The answer is a text output item and the
  evidence travels in `custom_outputs["skifer"]` (`schema_version` "1"), the field the Responses
  format provides for it. At pod start the hub gets Spark from Connect serverless (41.1), the
  environment's certification store (41.2) and the Databricks LLM (41.3). The request decisions
  live in `serving/_agent_core.py`, tested without MLflow. As before, `consumer_id`, `user_id` and
  `trace_id` are client-declared metadata and `scopes` is never filled from the request.

- Added Databricks Connect serverless to `get_spark_session()` (Plan 41.1). When
  `DATABRICKS_SERVERLESS_COMPUTE_ID` is set and no notebook session is active, the session comes
  from `DatabricksSession.builder.serverless()`, ahead of the cluster path. A Model Serving
  container has neither a cluster nor Java, so this is the only way an endpoint gets Spark. It
  never falls back to `local[*]`: there, the fallback would replace the real error (missing
  package, refused credentials) with a JVM one. A failed session raises an error that names
  `DATABRICKS_SERVERLESS_COMPUTE_ID` and `DATABRICKS_HOST` to check, with the cause.

- Added a guard that every `docs/roadmap/*_plan.md` link in `CLAUDE.md` and `AGENTS.md` resolves.
  Those tables are the map an agent reads before starting, and Plan 38 sat in it as "finalised, not
  started" while no file, no branch and no commit existed for it — nothing failed, because nothing
  looked. The guard also refuses to pass when a brief lists no plan at all, so it cannot go vacuous
  the way a link-checker does when the pattern stops matching.

- Added a drift guard on metadata persistence. `_record_to_json` serialises with `asdict`, so a
  field added to `DatasetRecord` is written automatically, while `_record_from_json` names every
  field by hand and would read the same field back as its default. The guard fails as soon as a
  field is left at its default in the round-trip fixture, which forces it to be exercised, and the
  round trip then catches a lossy read.

- Added drift guards on the coupling between `semantic sync`'s contract snapshot and the
  `ContractDiff` dimensions it checks. The snapshot is what defines the comparable surface, so the
  two lists have to match in both directions: storing an attribute without checking it makes it
  silently uncomparable, and checking one without storing it makes every contract that declares it
  drift on every sync. Measured — adding `grain_changed` to the check without snapshotting the
  grain reports drift on a contract that did not change. This is why `diff_contracts` gaining new
  dimensions did not extend `semantic sync`: widening its snapshot is a draft-format change that
  has to decide what an older draft, which has no such key, should report.

- Added drift guards on contract identity. `canonicalize_contract` builds the hashed payload from
  a hand-written list of field names, so a field added to `ParsedOutputField`, `ParsedSla`,
  `ParsedSecurity` or `ParsedSemanticSeed` would silently stay out of the hash — and two
  materially different contracts would then share one certification identity, which is the single
  guarantee the hash exists to provide. Every attribute of those four dataclasses must now be
  declared as either part of the identity or documentation-only, and the tests prove the
  distinction rather than asserting it: each contractual attribute is flipped and the hash must
  change, `description` is flipped and the hash must not. This also closed a coverage gap —
  `name`, `required`, `unique`, `classification` and `entity` were in the payload with no test
  showing that changing them changed anything.

- Added `--rules` to `skifer index`, which had no way to import the project's business rules.
  The lineage this command stores is built by `RuleAnalyzer`, which can only read a rule the
  process imported, and an unresolved rule is skipped silently — so indexing a pipeline with
  rules produced a record where every rule-made column had no provenance and inherited no
  classification, indistinguishable from a pipeline that has no rules. `compile` and `run`
  already had the flag. A module that cannot be imported is a usage error, not a warning:
  continuing would leave exactly the gap the flag exists to close.

- Documented that an operation containing a comma must be quoted in a YAML flow sequence:
  `[split:-,0]` is read as two items and silently loses the index. The documented
  `split:sep,idx` form was itself the trap.

### Changed

- `DatabricksProvider` has no default model any more: `DATABRICKS_LLM_MODEL` (or `model=`) is
  required, and its absence raises at construction with the variable to set (Plan 41.3). The
  former default, `databricks-dbrx-instruct`, has been retired from Databricks Foundation Model
  APIs, so an unconfigured provider started fine and failed at the first question. **Migration:**
  set `DATABRICKS_LLM_MODEL` to a chat serving endpoint of your workspace.

- `SkiferEngine.get_agent()` without `certification_store=` no longer always opens the local
  SQLite store (Plan 41.2): an engine given its own session and a catalog now reads the Delta store
  in `<catalog>._skifer_certification`, even when that session is local. Locality is the engine's
  own (`local[*]` session it started, or `catalog: null`), not `spark.master`, which a single-node
  Databricks cluster also reports as `local[*]`. **Migration:** a local project that sets a catalog
  and publishes to SQLite passes `certification_store=` to `get_agent()`.

### Removed

- Removed `SkiferChatModel` and `serving/chat_model.py` (Plan 41.4), replaced by
  `SkiferResponsesAgent`. It could not be saved by MLflow: `save_model` calls `predict()` with
  `ChatMessage` objects, which it read as dicts, and it raised before any request — measured with
  MLflow 2.22.5 and 3.17.1. No deployment could depend on it. `ChatModel` is also deprecated since
  MLflow 3.0.
- The `serving` and `tracing` extras now require `mlflow>=3.0,<4` (was `>=2.12,<3`). `serving`
  adds `databricks-connect`, which brings its own pyspark: install it without `[spark]`. The
  tracing exporter already called MLflow 3 APIs (`mlflow.entities.trace_location`,
  `search_traces(locations=)`) that MLflow 2 does not have.

### Fixed

- Fixed the Databricks installation page, which recommended Runtime 11.x: those runtimes ship
  Python 3.9 and Skifer requires 3.10, so the minimum is 13.3 LTS. It also listed
  `skifer[serving]` among the extras to install on a cluster, where its `databricks-connect` would
  sit next to the runtime's PySpark; it now points to the notebook install of the runbook.

- Fixed `tests/test_serving_mlflow_roundtrip.py` leaving an `mlflow.db` in the working directory:
  MLflow 3 defaults to a SQLite tracking store there. The tests now point MLflow at their
  temporary directory. Added `tests/test_tracing_mlflow_real.py`, run by the `serving` CI job,
  which builds the MLflow exporter's trace destinations with the real MLflow:
  `test_tracing_exporters.py` replaces `mlflow.entities.trace_location` with a fake and cannot
  tell whether the names it uses still exist. They do in MLflow 3.17.

- `SkiferEngine.get_agent()` no longer defaults to a local SQLite certification store on
  Databricks (Plan 41.2). A store left unset now comes from the new
  `default_certification_store(engine)`: SQLite locally, `DeltaCertificationStore` qualified with
  the environment's catalog on Databricks. Previously an agent on Databricks read an empty
  registry, so `semantic_certification_policy: enforce` refused every table as `MISSING`. The
  Delta store's schema is now quoted with `quote_fqn`, so `catalog.schema` works; a bare schema
  produces the same SQL as before. Qualifying matters because Skifer never sets the session's
  current catalog: a notebook and a Model Serving endpoint could otherwise each resolve
  `_skifer_certification` in a different catalog and read two registries.

- Fixed `export_odcs_31` silently dropping `contract.security`. The function's own docstring
  promises it exports "without silently discarding metadata", and it warns for `entity` and for
  the semantic seed — but the security block left with neither an entry nor a warning, while
  `import_odcs_31` had been reading a top-level `security` mapping all along. Export now emits
  that same shape, so the block survives an export/import round trip. A test now holds the whole
  surface to the promise: for every contract attribute, either the emitted document changes or a
  warning names it.

- Fixed `export_odcs_31` emitting the same `unique` quality rule twice when a single-column grain
  names a field that is also marked `unique: true` — the grain path and the field path each
  appended it. A third party reads `quality` as a list of rules, so the duplicate was a constraint
  stated twice. The existing test compared the rule *types as a set*, which is why the duplicate
  was invisible to it; the new one counts.

- Fixed `schema_from_definition` dropping `contract.grain` and `contract.security` when rebuilding
  a schema from a contract's canonical JSON. Both are in the hashed payload, so two definitions
  differing only there are correctly two identities — but every comparison built on the rebuild was
  blind to them. `PublicationCoordinator` reconstructs **both** sides of its breaking-change
  comparison this way, so a `security.level` downgraded from `restricted` to `public` and a
  redefined grain produced no alert at all. Slice 35.2a's acceptance criterion — a round trip
  showing no change — passed precisely because `diff_contracts` was blind in the same place: two
  gaps that masked each other.

- Fixed `diff_contracts` ignoring attributes that change the contract's identity hash. `unique`,
  `entity`, `grain` and the whole `security` block were invisible, so a contract could change
  identity while the governance tooling reported nothing. A grain redefinition is breaking because
  it changes what one row means. A `security.level` is a free string, so two levels are comparable
  only when both are known taxonomy levels; an `access_policy` is an expression rather than a rank
  and can never be compared — anything that cannot be shown safe counts as breaking, which is the
  rule this module already applied to an SLA. Withdrawing `unique` is reported without being
  breaking, for the same reason dropping `required` is. A test now fails when any hashed attribute
  becomes invisible to the diff, with the `semantic:` seed as the one declared exception.

- Fixed a business rule's lineage edge carrying the rule's internal column name instead of the
  name `select_final` actually publishes. When the two differ, the edge pointed at a column the
  target does not have, and the column it *does* have was left with no provenance at all — so a
  classification inherited through the rule reached nothing. Measured end to end: `email`
  classified `pii` upstream, a rule deriving `email_masked` from it, `select_final` publishing it
  as `hashed_contact`, and `skifer index --strict` reporting no violation and `hashed_contact`
  classified `None`. Same family as the `aggregate:` fail-open below. A rule column that
  `select_final` never mentions is now emitted as no target edge at all: it is computed and then
  dropped, so advertising it invented a column that `skifer lineage` would answer for and the
  dictionary would list. `keep_all_columns` and the identity case are unchanged.

- Fixed `aggregate:` producing no column lineage at all, which silently dropped classification.
  The Plan 28 block had never been wired into `LineageTracker`, so an aggregated Gold table — the
  most common shape there is — had an empty dictionary, an empty impact analysis, and inherited
  nothing: a `pii` column folded by `first` reached the target with no classification, and
  `mode="strict"` could not object, because it rejects undeclared *inferred* elevations and there
  was no inference to reject. A control cannot catch what it is never shown. A group key now
  carries a `select` edge marked `group_by`, a measure a `metric` edge marked with its function.
  `count:*` starts at the source rather than the target, since the rows counted are the source's,
  and is emitted despite having no source column — dropping the edge would hide the output column
  from the dictionary, and an absent column reads as "no dependency" rather than "not analysed".
  A group key produced by `add_columns` is not re-attributed to a source table, because that would
  name a column the reader cannot find; its own edge already carries the real origin.

- Fixed a column operation missing a required argument raising a bare
  `IndexError: tuple index out of range`. Every backend indexes `op.args` positionally —
  `op.args[1]` for `split:` — so `round` with no argument, or `split:x`, surfaced a Python
  traceback naming neither the column, nor the operation, nor what was expected, on the Spark
  path as much as the SQL one. `COLUMN_OPS` had declared each operation's arity all along and
  nothing read it. Only a **minimum** is enforced: `lit:Paris, France` legitimately hands
  several comma-separated parts to a `single` operation and the backends rejoin them on
  purpose, so an upper bound would reject valid YAML.

## [2.2.0] - 2026-09-14

### Fixed

- Example schemas now receive POSIX-form paths on Windows, avoiding invalid backslashes
  in double-quoted YAML parameter values. (Plan 37.4)
- Failed alert sends are no longer reported as notified, and their warnings include
  only the exception class rather than potentially secret exception text. (Plan 37.2)
- Certified-publication alerts, incident hooks, resumed metadata indexing, and
  alert-router construction remain non-blocking when warnings are errors. (Plan 37.1)
- Template parameter injection now preserves backslashes literally and adds a key-only hint
  when a backslash makes a double-quoted YAML scalar invalid. (Plan 37.3)
- Added a shared standard-library-only best-effort warning helper that cannot
  raise under warnings-as-errors filters. (Plan 37.0)
- `LineageTracker.from_schema` now resolves alias- and FQN-qualified `select_final`/`add_columns`
  sources (e.g. `o.amount`, `silver.customers.name`) to the table they actually belong to, instead
  of attributing every such column to the primary table with the alias prefix left in the column
  name. (Plan 36.1b)
- OpenLineage `build_run_event` now allowlists source columns as plain identifiers instead of
  blacklisting known synthetic markers, so a literal shorthand copied verbatim by the tracker on a
  raw, un-normalised schema dict (`literal:ERP`, `lit:SECRET`) can never reach `inputs` or
  `columnLineage` as a value. (Plan 36.1 redev)
- Reserved index exit code 3 for classification violations via `ClassificationViolationError`.
- Made certified-publication run events strictly ordered within each run and
  deterministic under identical SQLite timestamps.
- Cached preview DataFrames across exact counting and bounded collection, made
  service lineage share one lazy memoized metadata-registry graph, and added
  real local Delta coverage for Spark-backed incident persistence and escaping.
- Restricted rule writes to Python files under `rules/`, made index/incident and
  malformed contract-import failures return their documented CLI exit codes,
  and made OpenAPI export avoid creating local SQLite store files.
- **Metadata registry** — Crash-recovered certified publications now reconstruct
  and index contract metadata after promotion, while normal promoted publications
  inherit undeclared output classifications from already-indexed upstream columns.
- Delta metadata SQL literals now reuse the shared Spark SQL escaper so
  backslashes in dataset keys and serialized JSON cannot corrupt statements.
- Bounded lineage closure re-expands nodes reached at a shallower depth, keeping
  in-budget descendants complete regardless of edge insertion order.

### Added

- Documented the OpenLineage emitter (`docs/observability.md#openlineage`: configuration,
  event timing per code path, dataset-namespace resolution, the edge-type-to-facet mapping, the
  column-lineage allowlist's honest limits, and HTTP-vs-OpenMetadata compatibility) and added
  `examples/23_openlineage/`, a Spark-free example building `START`/`COMPLETE` events from a
  pipeline with a `pii` column and proving a check-result secret never reaches the emitted JSON.
  (Plan 36.4)
- Wired OpenLineage emission into the engine: `SkiferEngine` builds the configured emitter and
  resolves the dataset namespace (configured value, else `unitycatalog://<DATABRICKS_HOST>` off
  local, else `skifer://local` — environment only, no SDK or network call). Certified publication
  emits `START` then `COMPLETE` (promoted, with assertions and `CERTIFIED`) or `FAIL` (quarantined
  or check error, `UNCERTIFIED`) on the same `run_id`, a publication that raises emits `FAIL` and
  re-raises the original exception, `resume()` emits `COMPLETE`, and a non-certified batch write of
  `run_process_to_table` emits `COMPLETE` after the post-write monitor has returned — nothing if it
  raises; streaming, materialized views, JDBC sinks, split and union emit nothing. Every emission is
  best-effort: with `emitter: none` no record is built, and any
  failure is one `RuntimeWarning` naming only the exception class, safe under warnings-as-errors.
  `DATABRICKS_HOST` may be a bare host or a full workspace URL (port, path, query and fragment are
  ignored); a value containing `@` or whose host is not a plain DNS name is treated as unparseable
  and falls back to `skifer://local` with a warning. (Plan 36.3)
- Added OpenLineage emitters (`observability/openlineage.py`): `NoOpEmitter` (default),
  `InMemoryEmitter` (tests/examples) and a standard-library-only `HttpEmitter` that POSTs
  `RunEvent`s, adds `Authorization: Bearer` only when `OPENLINEAGE_API_KEY` is set, and
  never raises out of `emit` — a failure logs one rate-limited `RuntimeWarning` per
  instance and failure kind, naming only the exception class, never the url, endpoint,
  event body or API key. `create_lineage_emitter()` builds the configured emitter from
  `LineageConfig`, itself falling back to `NoOpEmitter` on any construction error. (Plan 36.2)
- Added a pure, deterministic OpenLineage `RunEvent` builder (`observability/openlineage.py`):
  schema/columnLineage/dataQualityAssertions facets and an allowlisted `skifer`
  custom facet, redacted so no SQL, filter value, or check message ever leaves
  the pipeline. Synthetic lineage markers (`<rule>`, `<literal>`, `<unknown>`)
  never reach `inputs` or `columnLineage`, on either side of the edge. (Plan 36.1)
- Added validated global `observability.lineage` settings for the planned
  OpenLineage emitter, with environment-only API key handling. (Plan 36.0)
- Documented publication alert routing and the warn-to-strict classification
  propagation migration path.
- Added fail-closed strict classification propagation before certified writes
  and to `skifer index --strict`, while preserving warning-only defaults.
- Routed certified-publication quarantine incidents and breaking contract changes
  through configured best-effort alert channels and governed metadata recipients.
- Registered contract definitions before certified publication starts and added
  hash-addressed definition lookup for governance comparisons.
- Added validated per-environment `alerts` and `classification_propagation`
  settings with runtime context accessors.
- **Plan 31 (6.2)** — CLI `skifer api serve --project DIR [--port]` (fixed
  loopback bind and lazy imports) and `skifer api openapi` (deterministic JSON
  export). Added a Spark-free `/health` check and a normalized OpenAPI contract
  snapshot with fixed `info.version = "0"`. Finalized packaged availability of
  `skifer mcp serve` (Plan 29 slice 7.5, `[mcp]` extra).
- **Plan 31 (6.1)** — New optional `api/` package (`[api]`: FastAPI and
  Uvicorn, strictly lazy imports) providing a thin, scoped local HTTP surface
  over `services/`, uniform `{code, message, path}` errors, and localhost-only
  CORS. Service wiring lives in `services/container.py`; `api/` imports no
  engine or store.
- **Plan 31 (5.3)** — `ExecutionService.result` returns a bounded, JSON-native
  `ResultView` with exact totals, schema, monitor summary, publication decision,
  and bounded quarantine rows. Publication outcomes are resolved by `run_id`
  through `GovernanceService.get_run`; no Spark object crosses `services/`.
- **Plan 31 (5.2)** — `ExecutionService.submit/status/cancel/logs` :
  background pipeline jobs (`preview|run|full_refresh|check`) with a single
  active job per project; concurrent submit is refused with `JobConflict`.
  Cancellation flips logical state immediately and best-effort cancels the
  Spark job group; logs are cursor-based and session close cancels an active
  job. `SkiferEngine.run_process_to_table`/`run_from_yaml` accept and return
  `run_id`, and the service uses `job_id` as that audit identity end to end.
- **Plan 31 (5.1)** — `services/execution.py` :
  `ExecutionService.connect/session/close` and `SessionView(session_id, mode, env,
  catalog, user, sandbox_suffix, is_production, state, cause)`. A single session
  is kept per active config and recreated when `config_path`/`force_env` changes;
  TTL is lazy with an injected clock, and close only stops Spark in local mode.
  Session construction failures are exposed as `state="failed"` plus `cause`,
  never raised, under scope `execute:run`.
- **Plan 31 (4.1)** — Incidents in the certification store (SQLite + Delta):
  automatically open one incident per failed critical check on quarantine,
  deduplicate while open, stay idempotent under `resume()`, and auto-resolve
  open incidents as `recovered` on the next `PROMOTED`. Incident hooks are
  non-blocking and persist no data values.
- **Plan 31 (4.2)** — Alert routing now targets the structured dataset owner
  plus downstream consumer owners through bounded registry lineage. MS Teams and
  Google Chat channels were added to `AlertDispatcher`; channel failures remain
  warnings. `ContractDiff.breaking` is the only contract-diff alert trigger, and
  incident/breaking alert messages use a separate redacted payload with no data
  values.
- **Plan 31 (4.3)** — Incident transitions are exposed through
  `QualityService` and `skifer incidents list|ack|assign|resolve`: writes require
  `incidents:write`, reads require `contracts:read`, and invalid transitions use
  stable CLI exit codes (`3` invalid transition, `4` not found).
- Coverage audit (`skifer.observability.audit`): pure, deterministic
  `audit_project(paths) -> AuditReport` measuring, across a project's pipeline
  YAMLs, the share declaring `data_product`, `contract`, a structured owner, a
  per-output-field description, and a declared classification. New CLI
  `skifer audit PATHS [--json] [--min-coverage N]` exits 2 when
  `overall_coverage_pct` is below the threshold and emits stable sorted-key JSON
  for CI diffing. Exposed transport-neutrally via `ProjectService.audit()`;
  this is the measurement gate before hardening classification propagation
  (31.3.1) from `warn` to `strict`.
- `skifer lineage FQN[.column] --direction up|down --format mermaid|json`
  and `skifer dictionary FQN` now read the persistent metadata registry
  without Spark or pipeline re-parsing. Mermaid uses the existing
  `LineageRenderer`, JSON output is deterministic, and both commands use the
  metadata CLI exit-code contract (`0/1/2/3`).
- `observability/metadata_index.py`: pure `index_schema(schema_dict, path)`
  builds a `DatasetRecord` from `OutputProjector`, `LineageTracker.from_schema`
  and contract output, with the Spark-free `skifer index PATHS` CLI.
- `LineageGraph.from_dict` and bounded, cycle-safe transitive traversal
  (`upstream_closure`/`downstream_closure`/`has_cycle`); `MetadataRegistryQuery`
  merges every record's lineage into one graph and exposes
  `upstream`/`downstream`/`impact`/`search_columns` through `GovernanceService`.
  Cyclic lineage is refused and traversal depth is bounded.
- `observability/metadata_store.py`: `DatasetRecord`/`ColumnRecord`, the `MetadataStore`
  Protocol and its `SqliteMetadataStore` (`.skifer_metadata.db`) /
  `DeltaMetadataStore` (`_skifer_metadata`) backends. Upsert is idempotent by
  `(target_fqn, definition_hash)`: re-indexing an unchanged definition writes nothing.
- `diff_contracts(a, b)` reports contract deltas (added/removed/retyped/required/classification/SLA)
  and flags breaking changes (column removal, retype, `required` hardening, classification downgrade,
  SLA relaxation or any non-comparable SLA change). It is surfaced in `semantic sync` reporting and
  exposed by `GovernanceService`.
- `import_odcs_31(doc)` reconstructs the Skifer `data_product:`/`contract:` YAML blocks from an ODCS
  3.1 DataContract (symmetric to the export, loss-aware: unmapped fields are reported, never
  dropped), exposed through the new `skifer contract import FILE` command.
- The `contract:` block gains lifecycle metadata (`status`: draft/active/deprecated,
  `reviewers[]`, `effective_from`/`effective_until`), an `sla`
  (`refresh_frequency`/`max_latency`) and a `security` (`level`/`access_policy`) block. A
  `LoadFreshnessCheck` is derived from the SLA, and `access_policy.evaluate_lifecycle()` warns on
  deprecated contracts and denies reads outside the effective window.
- `data_product.owner` now accepts a structured mapping (`team`/`steward`/`domain`/`contact`) in
  addition to a plain string, plus a top-level `data_product.domain`. Ownership flows into the ODCS
  `team[]` block and the Unity Catalog `skifer_owner`/`skifer_domain` tags. Ownership stays excluded
  from the contract hash, so a string and an equivalent mapping produce the same definition hash.
- Field-level data classification (`public|internal|confidential|restricted|pii`) is now validated
  at load and in the JSON Schema, propagated along column lineage (a derived column inherits the
  highest source level; inferred elevation warns, explicit lowering is logged). Filter values on
  sensitive (`pii`/`restricted`) columns are ALWAYS redacted in query evidence, even when
  `include_filter_values` is set — sensitivity overrides disclosure, never grants it.

### Changed

- `run_process_and_split` and `run_union_sources_to_table` now refuse schemas declaring `data_product` before any processing, reads, or writes, directing certified publication through `run_process_to_table` or `run_from_yaml`. (Plan 35.5)
- Certified publication now triggers a non-blocking metadata-index hook after
  `PROMOTED`; store failures only log a warning, and promoted records retain the
  pipeline `run_id`. `SkiferEngine` accepts `metadata_store=`.
- The contract canonicalization version moved from 1 to 2: `sla` and `security` are now part of the
  contract hash, while `status`, `reviewers` and the effective dates are deliberately excluded.
  Version-1 definition hashes remain readable; a documentation- or lifecycle-only change never
  invalidates a certification.
- **Plan 31 (1.6)** — `services/identity.py` :
  `LocalIdentity`/`LOCAL_DEFAULT_SCOPES`/`local_request_context` pour le MCP stdio
  et tout client local. Tous les scopes nommés sauf `certification_override`
  (arbitrage §7.4) ; escalade impossible, sujet toujours non vide, aucun scope
  venu du client.
- **Plan 31 (1.5)** — `services/semantic.py` (`check/write_draft/promote`, mêmes
  codes que le CLI 0/2/3, refus de promotion si perte de contenu humain ;
  `list_models/get_model` délégués) et `services/agents.py` (`ask` via
  `AgenticHub` + `hub_response_to_text`, `build` via `BuilderAgent.ask`).
  `BuilderAgent.wizard` est pilotable par une liste ordonnée, un dict de réponses
  ou un fournisseur d'entrées, sans dépendance à stdin.
- **Plan 31 (1.4)** — `services/governance.py` (contrats/versions, certification,
  data products, lecture bornée de quarantaine) et `services/quality.py` (checks
  dérivés d'un YAML, historique, dernier rapport) sur les stores existants. Vues
  allowlistées JSON-native ; aucun DataFrame ne franchit `services/` ; lecture sous
  scope `contracts:read`.
- **Plan 31 (1.3)** — `services/rules.py` :
  `RuleService.scan/list/dependency_graph/generate_snippet/write_rule`. Découverte par
  `importlib` (jamais `exec`), module invalide isolé, snippets déterministes byte-for-byte
  (constant/cast/when-otherwise/withColumn), écriture sous `rules:write` après `ast.parse`.
  Ajout `RuleAnalyzer.analyze_source`.
- **Plan 31 (1.2)** — `services/project.py` :
  `ProjectService.open/get_pipeline/json_schema/op_catalog/describe/project_output/lineage/explain_rules/write_pipeline`.
  Erreurs de schéma localisées `{code, message, path}` (`parse_schema_localized`),
  `explain_rules` disponible en structure (`SkiferEngine.explain_rules_report`), écriture
  de pipeline atomique sous scope `pipelines:write`, refus des chemins hors projet. Sans Spark.
- **Plan 31 (1.1)** — Nouveau package `services/` transport-neutre : `RequestContext`,
  `require_scope`, `ServiceLimits`, hiérarchie d'erreurs et sérialisation JSON-native
  extraites d'`agentic/data_service.py` (re-exports rétrocompatibles). Scopes nommés
  (`NAMED_SCOPES`, sans `certification_override`). `mcp/` n'importe plus
  `agentic.data_service`.


## [2.1.0] - 2026-09-10

### Added

- `skifer.__version__`, read back from the installed distribution metadata rather than
  restated in the source. `pyproject.toml` stays the single source of truth, so the two
  can never drift. A source checkout that is not installed reports `"unknown"` instead of
  raising, which keeps `PYTHONPATH=src` imports working.
- A `Tests` workflow running the suite on every push and pull request, across Python 3.10
  to 3.13, with a JVM installed so the Spark-backed tests actually run rather than error
  out. Until now the only workflows published; nothing verified anything.

### Changed

- Both publishing workflows now authenticate to PyPI and TestPyPI through **trusted
  publishing** (OIDC): `id-token: write` at the job level, no API token secret. The
  token-based configuration failed on its first run, because the action falls back to
  OIDC when no password is supplied and then lacks the permission to mint an identity.

### Fixed

- **The read-only MCP server rejected every resource URI on Python 3.10 and below.**
  `_parse_uri` called `parse_qs(..., strict_parsing=True)` unconditionally, and before
  Python 3.11 that raises on the empty string. A URI carrying no parameters — nearly all of
  them — was therefore reported as `invalid_request`, so the whole MCP surface was
  unreachable. Strict parsing now applies only to a query that actually exists.
- **Restored `examples/07_sources_and_shaping/data/events.json`, which the repository
  never contained.** `.gitignore` carried a blanket `*.json` with exceptions for `schemas/`
  and `features/` but not for `examples/`, so the dataset the example reads was silently
  dropped — while the example's own docstring says "the JSON is checked in". The exception
  is added, and the example runs again. Its filter now keeps exactly three rows, so
  `dev_limit: 3` no longer trims: the printed result cannot depend on partition ordering.
- **`requires-python` is now `>=3.10`.** The package claimed `>=3.9`, but `import skifer`
  raised `TypeError` on 3.9: `schema_loader.py` uses PEP 604 unions in annotations
  evaluated at definition time, and `evidence.py` uses `dataclass(kw_only=True)`, which is
  3.10 only. Nothing ever ran on 3.9, so the claim went unchallenged. The 3.9 classifier is
  dropped. Python 3.9 reached end of life in October 2025.
- Added `from __future__ import annotations` to the five modules that use PEP 604 unions,
  so annotations are never evaluated at runtime.
- Removed dead imports and f-strings with no placeholders in `loaders.py`, `sandbox.py`
  and `spark_factory.py`.
- `UserProfile.save()` and `.load()` resolve the default profile path **at call time**
  instead of binding it at import. Bound at import, `_PROFILE_PATH` could not be
  substituted, so `add_alias()` — which saves on its own — wrote to the real
  `~/.skifer_profile.yaml` of whoever ran the suite. `test_add_alias_persists` took a
  `tmp_path` and looked isolated, but only its explicit `save()` used it; the implicit one
  it claims to cover was never actually asserted. The test now redirects the default path,
  asserts the implicit save, and a companion test fails outright if `Path.home()` is
  resolved during a test.
- `jsonschema` is now declared in the `dev` extra. It was used only by
  `tests/test_json_schema.py` and declared nowhere, so in a fresh environment its 15 tests
  skipped silently — the only tests that validate the published
  `schemas/skifer-pipeline.schema.json`. A skipped test reads like a passing suite.

### Documentation

- Rewrote the installation instructions, which still described a private repository and a
  hand-built wheel. Skifer is on PyPI: `pip install skifer`. `docs/install_databricks.md`
  now covers cluster and notebook installs, extras, TestPyPI pre-releases, and says why
  `skifer[spark]` is the wrong extra on a Databricks Runtime, whose own PySpark and Delta
  it would override.

## [2.0.0] - 2026-09-10

> Version number set on 2026-08-03; published to PyPI on 2026-09-10. Everything below
> shipped in that one artifact, including the work that had accumulated under
> "Unreleased" in between.

### Added

- (Plan 29, slice 9.8) Added a deterministic governed-capability evaluation
  harness and an adversarial fake support-ticket pilot spanning allow, deny,
  unknown, stale approval, live-state drift, duplicate request, timeout, lost
  response reconciliation, compensation failure, and prompt injection. Reports
  expose allowlisted decision precision and escalation metrics, while duplicate
  side effects are measured independently from the fake external system's own
  append-only call log. Scenario clocks must advance and fail loudly on
  exhaustion, so incomplete time-sensitive flows cannot be reported as passing.
- (Plan 29, slice 9.7) Added an optional governed MCP capability surface with one
  closed-schema tool per caller-visible write capability. Discovery requires every
  declared scope and an MCP-permitted shadow/supervised mode; invisible capabilities
  are indistinguishable from unknown tools. Calls reuse `GovernedExecutor` for
  validation, preconditions, server-side approvals, credentials, idempotency, and
  replay, while protocol envelopes expose only lifecycle status, deterministic
  request identity, reason codes, and JSON-native outcomes. Approval, subject,
  autonomy, scopes, and leases cannot be supplied by an MCP caller, and advisory
  MCP annotations never affect enforcement.
- (Plan 29, slice 9.6) Capabilities now execute idempotently against an append-only
  history. `GovernedExecutor` computes one request identity, consults the journal
  before acting, writes the pre-call `EXECUTING` event **before** the external call —
  the only thing that makes a lost response recoverable — and replays the recorded
  outcome for a duplicate request instead of calling again. A lost response is never
  retried blindly: either the executor declares a reconciliation lookup at
  registration, or a human reconciles. Compensation is a first-class audited run with
  its own identity and events, never a rollback, and a failed compensation stays
  `COMPENSATING` rather than being recorded as compensated. Writes reach an external
  system through this governed path only; `CapabilityInvoker.invoke()` still refuses
  them. `SqliteCapabilityHistoryStore` contains no UPDATE or DELETE, asserted in tests.
  A live credential echoed back by an executor is redacted out of the stored outcome —
  and out of the returned result identically, so a replay stays byte-for-byte identical
  to the first call. Refusing `CredentialLease` instances and secret-looking key names
  does not cover a secret value under an innocuous key, and an append-only journal
  cannot be scrubbed afterwards.
- (Plan 29, slice 9.5) Added injected just-in-time credential providers and an
  in-memory-only `CredentialLease` whose secret is explicitly revealed, redacted
  from rendering, and forbidden from serialization. The broker enforces least
  scopes, a 15-minute TTL ceiling, a bounded live-lease count, timezone-aware
  strict expiry, provider-answer verification, class-name-only failures, and a
  no-provider-call shadow guard. Read executors must explicitly opt into receiving
  a lease as a separate argument.
- (Plan 29, slice 9.4) Added fail-closed capability autonomy modes, bounded
  approval records tied to deterministic request and precondition hashes, and an
  explicit execution state machine whose guarded transitions prevent approval
  reuse after input or live-state changes. Per-environment autonomy accepts only
  `shadow` and `supervised` in v1; shadow records proposals and invokes only
  executors that explicitly declare dry-run support, without entering execution.
- (Plan 29, slice 9.3) Added deterministic governed-capability preconditions:
  bounded explicit rule registration, typed `ALLOW`/`DENY`/`UNKNOWN` outcomes,
  canonical versioned hashes over bounded live-state snapshots, fail-closed
  aggregation, and a mandatory state recheck immediately before execution.
  Capabilities with declared rules cannot run without an injected evaluator and
  state reader; invalid or oversized rule results, rule failures, and unhashable
  state become `UNKNOWN` without disclosing external error messages.
- (Plan 29, slice 9.2) Added an explicit capability executor allowlist and a
  fail-closed read-only invoker with scope and closed-schema argument checks,
  JSON-safe result normalization, and class-name-only failures. `AgenticHub`
  accepts capabilities only through a structured `CapabilityRequest`; neither
  deterministic nor LLM free-text intent routing can authorize execution.
- (Plan 29, slice 9.1) Added the governed capability declaration foundation:
  frozen, allowlisted capability models; fail-closed structural validation for
  identifiers, scopes, rule names, bounded closed JSON Schemas, idempotency,
  reversibility, approval, provenance, and secret-bearing keys; plus a
  catalog-first registry that exposes summaries at startup and validates,
  cross-checks, and caches definitions only when explicitly requested.
- (Plan 29, slice 8.6) Added supervised post-delivery outcome measurement for
  accepted adaptive Gold proposals. Usage is compared across non-overlapping,
  minimum-data-guarded before/after windows with shared nearest-rank duration
  percentiles and failure rates; results are explicitly improved, regressed, or
  inconclusive. Regressions produce only a human-review recommendation. Acceptance
  now records an atomic delivery link, measured outcomes remain re-evaluable, and
  `skifer adaptive evaluate` exposes the result with a dedicated regression
  exit code.
- (Plan 29, slice 8.5) Added the human-only `skifer adaptive list`, `show`,
  `diff`, `accept`, and `reject` workflow with atomic proposal status decisions,
  source-contract hash revalidation, dedicated stale/conflict exit codes, and
  exclusive output creation. Acceptance never overwrites a human schema, invokes
  Git or deploys an asset; an explicit `--if-identical` option only permits a
  byte-identical idempotent no-op.
- (Plan 29, slice 8.4) Added atomic, review-only generation of validated adaptive
  Gold pipeline YAML, allowlisted proposal JSON, and managed semantic drafts under
  `.skifer_proposals/`. Physical proposals are loaded before publication,
  materialized views are compiled through the Plan 28 SQL compiler, and existing
  proposal directories are only reused when every generated byte is identical.
- (Plan 29, slice 8.3) Added the four static, versioned adaptive Gold
  recommendation rules with named threshold decompositions, content-derived stable
  proposal IDs, and explicit refusal records. Certification, compilability, grain,
  directional fanout, and minimum-benefit guardrails now fail closed; recommendations
  remain frozen review objects and never generate files, deploy assets, or drop data.
- (Plan 29, slice 8.2) Added deterministic, clock-injected adaptive pattern
  aggregation over bounded 7-day/30-day windows, with strict environment,
  consumer-class, and model-definition partitions. Success and failure populations
  remain separate, and duration percentiles are withheld until enough successful
  observations exist.
- (Plan 29, slice 8.1) Added privacy-safe adaptive usage events with an
  allowlisted `SemanticEvidence` conversion, canonical versioned query
  fingerprints, and append-only SQLite/Delta stores. Events retain only logical
  model/metric/dimension IDs and value-free filter shapes; raw questions, SQL,
  filter values, and clear user identities have no persistence field. Retention
  is configurable metadata in this slice and never triggers deletion.
- (Plan 29, slice 7.5) Completed the read-only MCP feature with the strict
  `skifer mcp serve --transport stdio|http --config ...` launcher, closed
  startup configuration, injectable governed-service and bearer-verifier
  factories, bounded service limits, stdio and Streamable HTTP runners, and a
  business-data-free `{"status":"ok"}` health endpoint. Public stdio and every
  incompletely authenticated HTTP configuration now fail at startup; startup
  logs and configuration errors use fixed, secret-free messages. Added an
  official-SDK list/read/query smoke test that skips cleanly when the optional
  `mcp>=2.1,<3` extra is absent, plus generic stdio/HTTP integration guidance.
- (Plan 29, slice 7.4) Added fail-closed MCP request authentication factories.
  Local stdio authority comes only from explicit immutable startup configuration;
  HTTP bearer credentials are authenticated per request by an injected verifier and
  rechecked for issuer, audience/resource, timezone-aware expiry, and token scopes.
  No authorization server or JWT implementation is included, credentials never enter
  singleton or connection state, certification overrides are refused, protocol errors
  disclose no verifier details, and traced identities reuse the existing omit/HMAC
  policy with keyed secrets only.
- (Plan 29, slice 7.3) Added the closed, read-only `query_semantic_model` MCP Tool.
  Its schema accepts only bounded semantic names, structured filters, dates, periods,
  and row limits; execution delegates exclusively to `AgentReadyDataService`, returns
  JSON-native rows with redacted evidence and truncation state, and advertises a
  read-only annotation where supported without relying on that client-side hint for
  enforcement.
- (Plan 29, slice 7.2) Added the optional, read-only MCP resource surface for
  governed semantic catalog, model, contract, certification, and column-lineage
  reads. Handlers call only `AgentReadyDataService`, expose canonical JSON with
  SHA-256 ETags, preserve catalog pagination, translate expected and unexpected
  failures to sanitized structured protocol errors, and keep the `mcp>=2.1,<3`
  SDK behind a lazy `[mcp]` extra so core imports remain dependency-free.
- (Plan 29, slice 7.1) Added the transport-independent
  `AgentReadyDataService` as the fail-closed boundary for future MCP reads. It
  centralizes exact scope checks, stable validated catalog pagination, governed
  model/contract/certification/lineage DTO allowlists, hard query and filter
  budgets, redacted evidence, and bounded JSON-native row materialization.
  Semantic queries keep the existing certification gate by using
  `query_with_evidence`; client scopes are deliberately not forwarded into its
  `ConsumerContext`, preventing an MCP caller from injecting a certification
  override. Certification stores now expose only the minimal versioned contract
  lookup needed by this boundary.
- (Plan 29, slice 5.5) Trace redaction, limits and pseudonymisation.
  `TraceAttributePolicy` allowlists span attribute keys, bounds their count,
  length and events per span, and is applied on **every** path that leaves the
  process — `set_attribute` included, and in the OTLP/MLflow adapters, not only
  in the in-memory tracer used by tests. User identity is omitted by default;
  `hmac` uses a secret from `SKIFER_TRACING_HMAC_SECRET` and omits the
  identity when no secret is configured rather than emitting an unkeyed,
  reversible digest. Canary tests cover token, email, PII, prompt and SQL.
- (Plan 29, slice 5.4) Added lazily loaded OTLP/HTTP and MLflow tracing
  exporters with config-driven `none`, `otlp`, `mlflow`, and failure-isolated
  `dual` modes. Optional SDK failures are sanitized and rate-limited without
  affecting business execution unless tracing is explicitly required; exporter
  endpoints and authentication headers are redacted from configuration reprs,
  logs, and errors. MLflow destinations are validated read-only and never
  provisioned implicitly.
- (Plan 29, slice 5.3) Added end-to-end semantic and agentic tracing with stable
  spans for hub routing, model selection, certification policy, deterministic
  compilation, SQL execution, LLM completion, and serving serialization. SQL
  spans reuse the evidence hash and never retain SQL text; LLM spans expose only
  provider/model and monotonic latency, with prompts disabled. Active roots take
  precedence for evidence correlation, while an explicit W3C consumer trace ID
  seeds a new root and no-op tracing preserves legacy evidence behavior.
- (Plan 29, slice 5.2) Tracing no longer reaches into business identity.
  `PublicationCoordinator.publish` had a separate traced code path that derived
  the persisted `run_id` from the ambient trace context: enabling tracing changed
  the run recorded in the certification store, and raised outright when that
  ambient id was not a UUID. Publication now runs one path, owns its run id, and
  correlates with the pipeline through the shared trace id. A monitor exposing
  `tracer` as a property is no longer silently downgraded to `NoOpTracer`.
- (Plan 29, slice 5.2) Added best-effort pipeline and certified-publication
  tracing at stable boundaries (schema load, source resolution, transforms,
  staging, contract evaluation, promotion/quarantine), with one pipeline run ID
  propagated through publication spans. Global `observability.tracing` config
  defaults to the allocation-free no-op tracer, rejects unavailable exporters
  actionably, and supports explicit required mode; exporter failures are
  rate-limited and never mask business failures, and tracing performs no Spark
  counts or captures SQL, filter values, or PII.
- (Plan 29, slice 5.1) Span parenting never points at a closed span. Ending a
  parent before its child restored an already-ended span as the active one, so
  every span started afterwards hung off a span the trace backend had seen end.
  Parent resolution now walks to the nearest ancestor still open.
- (Plan 29, slice 5.1) Added a dependency-free runtime tracing foundation:
  `Tracer`/`Span` protocols, an allocation-free default `NoOpTracer`, a
  deterministic `InMemoryTracer`, W3C-compatible trace/span IDs, monotonic
  timings, explicit unfinished-span visibility, and `contextvars`-isolated
  propagation of trace, run, session, and evidence IDs. Invalid or non-finite
  attributes are omitted, auditable, and warned once without affecting business
  behavior; context managers record failures, mark spans `ERROR`, and re-raise
  the original exception unchanged.
- (Plan 29, slice 4.4) The human provenance line speaks for every source, not
  just the first. A query joining a certified table to an uncertified one used
  to announce "certifié", reassuring the reader about precisely the source that
  was not — reachable under `warn`, the recommended migration step. It now names
  all datasets, reports the weakest certification and the oldest freshness, and
  surfaces a non-ALLOW decision, still on a single line.
- (Plan 29, slice 4.4) Agentic and serving responses now carry optional,
  allowlisted semantic evidence. Human responses append one redacted provenance
  line (source, certification, freshness); OpenAI-compatible serving preserves
  `choices` and adds versioned top-level `skifer.evidence` metadata.
- (Plan 29, features 3/4/6) **Certification bypass closed.** The gate's preflight
  can only see the root model, because the join path does not exist yet, so a
  multi-model query obtained an ALLOW decided on the root table alone and then
  read every joined dataset without any of them being certified. The recheck now
  evaluates each dataset the compiled plan actually reads; an uncertified joined
  dataset raises `SemanticAccessDenied` naming it. `off` mode still resolves no
  dependencies at all.
- (Plan 29, slice 4.3) Semantic query evidence now snapshots the certifications
  used by the final pre-execution gate, records optional backend statement IDs,
  UTC execution instants, monotonic durations, and an explicit succeeded/failed
  status. SQL failures raise `SemanticExecutionError` with a safe partial proof
  containing only the backend error class, never its potentially sensitive
  message. Missing certification snapshots under a non-off ALLOW decision fail
  closed; legacy backends keep their unchanged `execute_sql(sql)` contract.
- (Plan 29, slice 4.2) Compilation evidence. `ResolvedQuery` now carries its
  logical plan (sources, model keys, selected expressions) from both the legacy
  single-model path and the multi-model one, without snapshotting whole model
  definitions. `hash_sql()` hashes the SQL actually executed, prefixed with its
  algorithm and normalization version (`sha256:v1:`); normalization collapses
  formatting **outside string literals only**, so `x = 'a  b'` and `x = 'a b'`
  keep distinct hashes. `MetricEvidence` carries a definition hash covering the
  formula, aggregate type and inline filters, plus source columns taken from a
  lineage subgraph restricted to the selected members — with an explicit
  `lineage_status` so an unresolved lineage is not read as "no sources". A pure
  `EvidencePolicy` governs disclosure, fail-closed by default; requesting raw
  SQL that policy withheld raises `EvidenceRedactionError` instead of returning
  `None`, which a consumer could not tell apart from "there was no SQL".
- (Plan 29, slice 4.1) Evidence serialization refuses non-finite floats. `NaN`
  and `Infinity` are written by `json.dumps` as bare tokens that no strict JSON
  parser accepts, which would have made an evidence artefact unreadable by the
  very consumers it exists for.
- (Plan 29, slice 4.1) Added standalone, allowlisted semantic evidence models
  and `SemanticEngine.query_with_evidence()`. The historical `query()` API now
  delegates to that single execution path while preserving its DataFrame return;
  evidence serialization redacts SQL and filter values by default and fails
  closed for naive datetimes or unsupported types.
- (Plan 29, slice 6.6) Added adversarial and local-Spark end-to-end coverage for
  the semantic domain graph: curated-versus-proposed relationships, ambiguity,
  cardinality, fanout, composite keys, fiscal periods, injection rejection,
  lazy file access/cache behavior, and legacy SQL compatibility are now
  verified against a coherent orders domain.
- (Sécurité) `QueryResolver` refuse désormais toute valeur de filtre non
  scalaire et valide chaque membre d'une liste `in`. Les membres de `in` et les
  valeurs non-`str` étaient interpolés via un `str()` nu, qui transportait leurs
  propres quotes dans le SQL : `value=["A','B') OR 1=1 --"]` produisait
  `region IN ('A','B') OR 1=1 --')`. Ces valeurs proviennent de la sortie du LLM.
  Le rendu des valeurs bien formées est inchangé.
- (Plan 29, slice 6.5) Added fail-closed semantic grain compatibility and
  versioned calendars. Metrics now declare additive, semi-additive, or
  non-additive behavior; the planner rejects unpinned semi-additive dimensions,
  non-additive cross-model queries, and any join path that would duplicate a
  metric's rows before SQL generation — a relationship fans out relative to the
  direction it is crossed in, so a metric reached beyond a `one_to_many` hop or
  sitting on the one-side of a `many_to_one` is refused just like one upstream
  of a `one_to_many`. Models may reference lazily loaded
  `calendars/<key>.yaml` definitions, and named periods resolve deterministically
  to validated ISO bounds with calendar provenance recorded on the semantic
  plan. Raw date bounds are now strictly parsed before interpolation, closing
  the date-filter SQL injection path, while legacy queries retain byte-identical
  SQL. The agent prompt asks for a declared period name when the model exposes a
  calendar and keeps free `date_from`/`date_to` bounds otherwise.
- (Plan 29, slice 6.4) Added deterministic multi-model semantic planning and
  SQL compilation. Named metric/dimension references now resolve through lazy
  catalog summaries, curated `DomainGraph` paths become ordered joins with
  stable aliases and qualified/validated identifiers, composite keys retain
  their declared pairing order, and absent, ambiguous, `many_to_many`, or
  `unknown` relationship paths fail explicitly before execution. Unqualified
  root-model queries retain the legacy byte-for-byte SQL path; ambiguous names
  outside root require explicit `model.name` qualification.
- (Plan 29, slice 6.3) Added a lazy `DomainGraph` for curated semantic
  relationships. It discovers candidates from catalog summaries without
  preloading all YAML models, exposes `related_models`, `get_entity`,
  `neighbors`, and `find_paths`, returns every minimal path in deterministic
  order, refuses silent truncation with explicit depth/model-limit errors, and
  invalidates cached edges when the catalog or a loaded model definition hash
  changes. Proposed relationships under
  `metadata.relationship_candidates` remain non-queryable and are never
  traversed before human curation.
- (Plan 29, slice 6.2) Managed semantic drafts can now carry deterministic
  relationship proposals derived from pipeline joins. The projection preserves
  join key order and field-level entity annotations, the draft builder emits
  `metadata.relationship_candidates` with `status: proposed` only when a join
  is semantically admissible, and records explicit rejection reasons for
  unsupported automatic cases such as `cross`/`left_anti`. Cardinality remains
  conservative: only table-level uniqueness checks and declared contract grain
  can justify a `one` side; otherwise the proposal stays `unknown` and is not
  queryable until a human curates and promotes a real `relationships:` block.
- (Plan 29, slice 6.1) Semantic models can now declare an optional domain
  block with `grain`, typed `entities`, and directed `relationships`. The
  validator parses and validates those fields with the same safe-identifier
  boundary already enforced for dimensions/metrics, rejects unsupported join
  types, rejects self-relations, and fails closed on `unknown` cardinality with
  an explicit action to declare or certify uniqueness before querying. The
  semantic catalog now stores only entity names and related model keys so
  candidate discovery stays catalog-first and lazy without preloading full
  model YAML files.
- (Plan 29, slice 0.6) `SemanticBuilder` can now enrich a managed semantic
  draft from a `ProjectedSchema` without letting the LLM invent or overwrite
  structure. The deterministic draft remains the source of truth: post-LLM
  filtering rejects invented dimensions, rejects any attempt to rename/retype/
  redefine managed fields, rejects new metrics whose dependency is not an
  existing projected output, and only admits descriptions, synonyms, and
  bounded new metrics before running both `SemanticValidator.validate_yaml()`
  and `validate_against_projection()`. The no-Spark end-to-end path is now
  covered from pipeline YAML to draft, constrained fake-LLM enrichment,
  promotion, lazy catalog loading, and final semantic validation.
- (Plan 28) Documentation: `docs/core.md` gains two reference sections — "Declarative aggregations" and "Materialized views" (YAML surface, where the DDL runs and what happens when no warehouse is configured, the definition-hash decision table, full refresh, load-time guardrails) — plus cross-links from `run_process_to_table`; `docs/getting_started.md` documents `sql_warehouse_id` alongside `checkpoint_base`; `CLAUDE.md`/`AGENTS.md`/`README.md`/`docs/index.md` updated with the `aggregate:` block, the materialized-view surface and the `[databricks]` extra. Note: `docs/yaml_spec.md` was deliberately left alone — it documents the **semantic** model YAML (dimensions/metrics), not the pipeline YAML, whose reference is `docs/core.md`.
- (Plan 28) New `[databricks]` optional extra declaring `databricks-sdk` — the SDK was imported by `core/environment.py` and `spark_factory.py` without ever being declared as a dependency (pre-existing gap). The import stays lazy, and a missing SDK is no longer indistinguishable from missing credentials: `get_workspace_client()` logs which of the two is wrong instead of swallowing both, and the materialized-view warehouse error names the install command. The extra is unnecessary on a Databricks runtime, where the SDK is pre-installed.
- (Plan 28) Materialized-view execution — `run_process_to_table`/`run_from_yaml` now create the view end to end. `materialization: materialized_view` **short-circuits the DataFrame pipeline entirely** (no source is read): the schema is compiled to SQL, wrapped in `CREATE [OR REPLACE] MATERIALIZED VIEW … AS <select>` (clause order: clustering, `COMMENT`, `TBLPROPERTIES`, `SCHEDULE`) and executed on a SQL warehouse through the Statement Execution API — `CREATE MATERIALIZED VIEW` is refused by all-purpose clusters and by Databricks Connect, so the DDL never goes through `spark.sql` on Databricks. New `SparkBackend` primitives `execute_sql_on_warehouse` (with polling to a terminal state and a 30-min ceiling; failures re-raised enriched, never swallowed), `create_/refresh_/drop_materialized_view` and `get_table_property`. **Definition drift is detected**: a SHA-256 of the compiled SELECT *and* of the definition-bearing options (`schedule`, `comment`, `cluster_by`, `partition_by` — not `refresh`) is stored in `TBLPROPERTIES ('skifer.definition_hash')`; absent view → `CREATE`, identical hash → `REFRESH` (skipped under `refresh: never`, leaving it to the `SCHEDULE`), different or unreadable hash → `CREATE OR REPLACE`, so a changed YAML can never leave a stale view in place. Warehouse resolution (`engine.resolve_sql_warehouse_id`) reads `params.sql_warehouse_id` and **fails fast in job/production mode before any compilation** when it is missing; in interactive mode the DDL is written to `{sql_output_dir}/…​.sql` (default `generated_sql/`) with an explicit "NOT CREATED" warning naming the config key, and the post-create monitor is skipped since there is nothing to check. In local mode (`catalog: null`) there are no materialized views in Delta OSS, so the compiled SELECT is executed and persisted through the regular batch write — which also proves at every run that the generated SQL is valid. `engine.full_refresh(..., materialization="materialized_view")` drops the view (no checkpoint to purge); `run_process_and_split` and `run_union_sources_to_table` refuse materialized views with actionable messages, and `_write_dataframe` raises if a DataFrame ever reaches it under an MV materialization (third barrier). Sandbox resolution is shared with the DataFrame path via the extracted `SchemaInterpreter.resolve_source_table`, so both read exactly the same tables.
- (Plan 28) Materialized-view YAML surface: `materialization: materialized_view` is now accepted (it was recognized-but-rejected since Plan 27), with the dict form `{schedule, comment, cluster_by, partition_by, refresh}` — `schedule` must start with `EVERY ` or `CRON `, `cluster_by`/`partition_by` are mutually exclusive (Databricks accepts one clustering strategy), and `refresh` is `auto` (default) or `never`. The `materialization` allowlist is now **per type** (`MATERIALIZATION_ALLOWED_KEYS` in `core/constants.py`) instead of a flat set, so streaming options can no longer be silently accepted on a materialized view (previously `checkpoint:` on `type: table` passed the allowlist and was caught only by a follow-up check). Load-time cross-validation aggregates every blocker in one error: `business_rules` (Python is not expressible in SQL — materialize upstream), `partials:`, file sources, loaders, `dev_limit` (table and schema level), JDBC sinks, `streaming: true`, `drop_duplicates_on`, `preprocess.qualify`, and `keep_all_columns` with a join or several tables. JSON Schema and `schemas/skifer-pipeline.schema.json` updated accordingly.
- (Plan 28) `core/sql_compiler.py` (new): compiles a parsed schema (`parse_to_ir`) into a single `WITH … SELECT …` statement — one CTE per table alias (projection + filters + `filter_groups` OR-of-ANDs + `drop_nulls_in`), a join tree using `USING (…)` when key names match and `ON` otherwise, then `select_final` / `keep_all_columns` / `aggregate` as the final projection. Pure Python (no Spark, no catalog access); table names go through a caller-supplied `resolve_table` so sandbox resolution stays in one place. Identifiers are backtick-quoted and every value is emitted as an escaped SQL literal (filter values are never interpolated raw). `_SQL_FILTER_DISPATCH`/`_SQL_OP_DISPATCH` mirror the Spark dispatch tables key-for-key, enforced by drift-guard tests, and `expr:`/`sql:` remain subject to `allow_raw_sql`. Anything without a faithful SQL form raises `SqlCompilationError` instead of emitting approximate SQL: Python `business_rules`, `partials:`, loaders, file sources, streaming reads, `dev_limit`, `quality_checks.drop_duplicates_on` and `preprocess.qualify` (the last two would need a windowed `ROW_NUMBER` with a deterministic `ORDER BY` plus the full column list — neither `QUALIFY` nor `SELECT * EXCEPT` is available). Backed by parity tests that run both paths on a real local Spark session and compare rows.
- (Plan 28) Declarative `aggregate:` block — a top-level `{group_by, measures, having}` mapping replaces the need to write a Python `kind="aggregation"` rule (and to hand-attach `agg_keys`) for ordinary GROUP BY work. Measures accept the compact `[source, target, func]` form or a `{source, target, func}` mapping; functions come from the new `AGGREGATE_FUNCTIONS` catalog in `core/op_catalog.py` (`sum`, `avg`, `min`, `max`, `count`, `count_distinct`, `sum_distinct`, `approx_count_distinct`, `stddev`, `variance`, `first`, `last`, plus aliases such as `mean`), with `source: "*"` reserved to `count`. `having:` reuses the existing filter grammar and is validated against group keys and measure targets. The block is mutually exclusive with `select_final` and `keep_all_columns`, is rejected on streaming pipelines (load-time and run-time preflight — streaming aggregations need watermarks), and `add_columns` now runs *before* the aggregation so derived columns can feed `group_by`. New backend primitives `agg_expr`/`group_by_agg` (SparkBackend + FakeBackend, dispatch table kept in sync with the catalog by a drift-guard test), IR types `ParsedAggregate`/`ParsedMeasure` on `ParsedSchema.aggregate`, and `AggregateDef`/`MeasureEntry` in the JSON Schema (`schemas/skifer-pipeline.schema.json` regenerated).
- (Plan 27) Engine wiring for streaming tables — `run_process_to_table`/`run_from_yaml` execute `materialization: streaming_table` end to end: the interpreter reads `streaming: true` tables via `read_table_stream`/`read_source_stream` (sandbox resolution unchanged), the checkpoint is resolved **before** any read (`engine.resolve_checkpoint_location`: explicit path verbatim; `auto` → local `{warehouse}/_checkpoints/{schema+suffix}/{table}` or the `checkpoint_base` env param on Databricks, with a fail-fast error naming the exact config key), and the write dispatches to `write_stream_table`. Run-time preflight rejects `intermediate_mode='table'`, `aggregation`-kind rules (with guidance toward downstream batch/materialized views) and re-checks limit/window incompatibilities for hand-built schema dicts. `run_process_and_split`/`run_union_sources_to_table` refuse streaming schemas with actionable messages. The post-write monitor still runs after `awaitTermination()` (complete data with `available_now`).
- (Plan 27) `engine.full_refresh(target_layer, table)`: atomically purges the resolved checkpoint AND drops the target table so the next run re-ingests from scratch — prevents the half-purged state (duplicates or incomplete backfill).
- (Plan 27) CDC Type 1 upsert for streaming tables: `write_stream_table(write_mode="upsert", keys=[...])` runs `foreachBatch` — each micro-batch is deduplicated on the merge keys (batch op, bounded state) then `MERGE INTO` the target (`matched → UPDATE SET *`, `not matched → INSERT *`). Cross-batch uniqueness is guaranteed by the target itself (no streaming state) and replayed micro-batches are idempotent (neutralizes foreachBatch's at-least-once semantics). First micro-batch creates the target if absent (local: path write + metastore registration; Databricks: `saveAsTable`). FakeBackend simulates last-write-wins per key.
- (Plan 27) Streaming backend primitives in `SparkBackend`: `read_table_stream` (readStream.table), `read_source_stream` (delta/text only — schema-less formats rejected), `write_stream_table` (Delta append + checkpoint, `available_now`/`interval:` triggers, internal `awaitTermination()`, Connect-v2 failures re-raised with an actionable message — never swallowed) and `default_checkpoint_root()` (local: `{warehouse}/_checkpoints`; Databricks: None → explicit config required). `write_table` now rejects streaming DataFrames (the batch path's `isEmpty` guard would silently skip the write). Local twin `writer.write_stream_dataframe_local` registers the metastore entry only after termination and only if a `_delta_log` exists (zero-row first run → skip + warning). FakeBackend mirrors + `_streams` recorder; new `streaming` pytest marker; `.spark-warehouse/` added to `.gitignore` (pre-existing gap).
- (Plan 27) IR carries the streaming surface: `ParsedTable.streaming` and `ParsedSchema.materialization` (descriptive — feeds `describe_schema`/lineage). JSON Schema gains the top-level `materialization` property (`MaterializationDef`: string shorthand or dict with `trigger`/`checkpoint`/`write_mode`/`keys`) and a `streaming` boolean on `TableDef`; `schemas/skifer-pipeline.schema.json` regenerated.
- (Plan 27) Streaming-tables YAML surface: per-table `streaming: true` flag and top-level `materialization:` block (string shorthand or dict `{type, trigger, checkpoint, write_mode, keys}`; defaults `trigger: available_now`, `checkpoint: auto`, `write_mode: append`; `keys` required with `write_mode: upsert`). Load-time fail-fast validation of every streaming incompatibility (aggregated errors): strict bijection `streaming` ⇔ `materialization: streaming_table`, single streaming table per schema, stream-static joins restricted to `inner`/`left` with the stream as join base, streaming file sources restricted to `delta`/`text`, and rejections for `dev_limit`, `preprocess.qualify`, `drop_duplicates_on` (error guides to `write_mode: upsert`), loaders, JDBC sinks, `materialized_view`, and streaming inside `partials:` children. New constants `VALID_STREAMING_SOURCE_TYPES`, `VALID_MATERIALIZATION_TYPES`, `DEFAULT_STREAMING_TRIGGER` in `core/constants.py`. Execution wiring lands in later Plan 27 phases.
- `scripts/release.py`: added a guarded release helper that bumps the package version, promotes the changelog, creates the release commit and tag, and pushes `main` plus the tag to trigger TestPyPI and PyPI.

### Changed

- (Plan 29) End-to-end run identity. The `run_id` minted by
  `run_process_to_table` / `run_from_yaml` now travels down to the certification
  registry, so one pipeline run is one audit identity instead of two correlated
  only by a shared `trace_id` — a link that disappeared whenever traces were not
  exported. **This changes persisted data:** `run_id` values written by earlier
  versions do not follow this convention, so any external tool correlating on
  them must be checked. The id is minted on the business path, never derived
  from the trace context, and tests pin it identical whether tracing is on or
  off (the slice 5.2 guarantee). `PipelinePatterns.run_process_to_table` and
  `run_from_yaml` accept an optional `run_id` and still mint one when called
  standalone. `SkiferEngine.run_from_yaml` no longer keeps a second,
  traced-only copy of its own flow: the two had already drifted apart, and
  `skifer.schema.load` is now emitted from the single implementation.
- `core/json_schema.py`: the `source.type` enum is now derived from `VALID_SOURCE_TYPES` (single source of truth); `schemas/skifer-pipeline.schema.json` regenerated accordingly.
- `core/interpreter.py`: the select path now goes through the IR (`apply_op` + `_parse_op`) instead of the deprecated string wrappers.
- **BREAKING** (Plan 26): `SparkBackend` moved from `skifer.backends.spark` to `skifer.core.spark_backend`; the `backends/` package is gone. `SparkBackend` is now exported at package top level (`from skifer import SparkBackend`, lazily so Spark-less installs keep working).
- `agentic/orchestrator.py`: the exporter now targets Spark/Databricks only — it emits a Databricks Asset Bundle, an Airflow DAG with the Databricks operator, or a Python script; the Snowflake/BigQuery Airflow branches are gone and `format="auto"` resolves to `script` for non-Spark/local backends.

### Removed

- **BREAKING** (Plan 26): removed the legacy non-Spark backends `skifer.backends.sql_base`, `skifer.backends.snowpark` and `skifer.backends.bigquery`, along with the `snowflake` and `bigquery` optional dependency extras. The product is Spark/Databricks-only; `pip install skifer[snowflake]` / `[bigquery]` are no longer available.
- **BREAKING** (Plan 26): removed the `Backend` Protocol (`skifer.core.backend`), the `backend=` kwarg of `SkiferEngine.__init__`, the `capabilities` mechanism (SparkBackend property + `temp_view` gate on partials materialization) and the deprecated `_patch_connect_debugging`/`_patch_connect_user_context` engine shims. The engine is now Spark-native and always builds a `SparkBackend`; tests inject doubles via `engine._backend` (duck typing). `VALID_SOURCE_TYPES` moved to `skifer.core.constants` (old import path `skifer.core.backend` is gone).
- **BREAKING** (Plan 26): removed the dead string-op module `core/operations.py` and the deprecated `SparkBackend.apply_operation` / `build_filter_expression` wrappers.

### Fixed

- **`<rule>` leaked into the data dictionary as if it were a table.** Attributing a
  rule-made column to `<rule>` fixed a lineage edge that named a source column no table
  contains, but the dictionary indexed that marker like any other source: it listed a
  field nobody can query, and let one column name fill two of the three nearest-name
  suggestion slots. The marker is now excluded from the index while the provenance it
  carries is kept on the real entry. Found by driving `DictionaryAgent` for the first
  time since Plan 26.
- Nearest-name suggestions from `DictionaryAgent.lookup()` are deduplicated. Only three
  are offered, and a column name present in two tables used to take two of the slots with
  the same word, which reads as a bug and costs the reader a real alternative.
- **Column lineage named a source column that does not exist.** `RuleAnalyzer` read output
  columns only from `withColumn`, so a `projection` rule — the default kind, and the one
  the documentation teaches — declared none. The lineage tracker then attributed the
  column the rule created to the primary source table, reporting
  `raw_orders.order_class -> order_class` for a column `raw_orders` has never had. The
  analyzer now reads the returned `{name: Column}` mapping, directly or through a local
  name, while ignoring a dict that is not returned so a lookup table inside a rule is not
  mistaken for output columns. A select on a rule-made column is attributed to `<rule>`
  instead of to a table. Nothing caught this because every analyzer and tracker test wrote
  `transform` rules; found by writing example 11.
- **A column operation missing an argument crashed with `IndexError: tuple index out of
  range`**, raised inside a lambda, naming neither the operation nor the column. The op
  catalog has declared an arity for every column operation since it was written, and
  nothing ever read it. `substring:1`, `split:sep`, and a bare `cast`, `round` or
  `to_date` now say which operation was called, how many arguments it needs, and how many
  it received. The realistic way to hit this is an unquoted YAML flow sequence, where
  `[substring:1,7]` is two items rather than one operation, so the message says that too.
  Found by writing example 07.
- **Local Spark workers now run the interpreter that started them.** `get_spark_session()`
  pins `PYSPARK_PYTHON` in local mode, as the test conftest already did privately. Without
  it, Spark launched whatever `python3` the PATH offered, and a system Python of a
  different minor version killed the job with `PYTHON_VERSION_MISMATCH` — a message that
  says nothing about the virtualenv the user is in. It only bit outside pytest, which is
  exactly where a reader runs an example.
- **Ten tests depended on a Spark session they never requested.** They build a column
  with `F.col(...)`, which needs a live JVM context, but declared no `spark` fixture:
  they passed only because another test in the same process had started the session
  first. Running any of them alone, filtering with `-k`, or distributing the suite would
  have failed them — including both `allow_raw_sql` governance guards, exactly the tests
  one wants to be able to verify in isolation. Measured while sizing a two-tier CI: the
  2201 tests that need no Spark run in 27s, against 158s for the whole suite.
- Removed two stale developer handoffs from `docs/`. One of them describes a fix in
  `src/skifer/backends/spark.py`, a module deleted three plans ago, so it
  now misinforms anyone who finds it; both duplicate what the changelog and the git
  history already record. Their filenames also contain a colon, which Windows cannot
  check out.
- **The documentation site published 50 internal working artifacts.** Forty-eight
  implementation plans, a point-in-time feature review, and two developer handoffs
  each shipped at their own public URL. They were absent from the navigation menu,
  which is not the same thing: MkDocs builds every page under `docs/`, and omitting
  one from `nav` hides the menu entry while still publishing the page. They are now
  excluded from the build itself, and a test asserts the built site contains none of
  them. Found by running `mkdocs build --strict` for the first time.
- The strict documentation build now passes with zero warnings, from eleven. Ten came
  from plan documents linking to source files; the last was an onboarding link to the
  project README, which does not exist on the published site. Links that leave the
  site now point at the repository.
- **Semantic queries now work with `catalog: null`.** A two-part model table such as
  `gold.fact_orders` was always expanded to a three-part name, producing a literal
  `None` catalog in local Spark SQL. The resolver now keeps the valid two-part name
  when no catalog is configured. Found by executing the local semantic onboarding
  example.
- Unknown names rejected by the domain-aware semantic planner now include nearest
  declared-name suggestions, matching the legacy single-model resolver's refusal
  contract instead of returning only the complete available-name list.
- **Certified publication now works in local mode.** It never had. Two distinct faults
  hit the very first staging write: the staging FQN is deliberately built unquoted —
  it is a stored identity, recorded in every run event — while the local writer only
  parsed the backtick-quoted form; and `_skifer_staging` was never created,
  because the engine ensures only the *target* schema and the staging area is an
  implementation detail of publication. Plan 29 feature 1 was therefore unusable on
  the documented development path, and the test suite missed it because those tests
  use fake backends. Found by running a real pipeline as an example.
- `SkiferEngine.backend` is now public. Building a `DataMonitor` is documented,
  and the documentation instructed readers to reach into `engine._backend` in twelve
  places across four pages — which quietly made renaming that attribute a breaking
  change for everyone who followed the docs.
- (Plan 29, slice 9.8) A scenario whose own code raises is now reported as `error`,
  not as a governance `refused`. A crashed scenario has observed nothing — the system
  did not refuse anything — and labelling it a refusal let a broken scenario wear the
  costume of a governance decision, so a future scenario that legitimately expects a
  refusal could have passed on a crash.
- (Plan 29, slice 9.4) `precondition_hash` no longer hashes wall-clock time. It covered
  the whole report, `evaluated_at` and each outcome's `observed_at` included, so the
  hash changed on every re-evaluation even when the state and every verdict were
  strictly identical. Since an approval is bound to that hash and the report is
  re-evaluated immediately before execution, **an approval could never validate against
  a fresh report** and supervised mode was unusable. A fixed test clock hid this
  completely. The hash now covers what an approver actually approves — the rules, their
  verdicts and the observed state — while the separate expiry check remains what bounds
  how long an approval stays good.
- (Plan 29, slice 9.2) Capability argument validation now stops at the bound it
  declares. Reporting a breached `maxItems` and then descending into every element
  bought the caller work proportional to what they sent rather than to the limit the
  capability declared: 200k surplus items produced 200k error messages and an 8 MB
  exception string, and 200k unknown keys did the same. An over-length array is now
  refused without being walked, and the error list is capped at 32 entries plus an
  explicit truncation notice. Arguments reach this boundary from the caller, so the
  work they can buy is part of the attack surface.
- (Plan 29, slice 9.1) The capability validator no longer crashes on a deeply nested
  document. Nesting is a size, and section 8 of the plan requires sizes to be bounded:
  without an explicit ceiling the recursive schema walk and the secret-key scan blew
  the interpreter stack at a nesting depth of 497 under the default recursion limit —
  a few kilobytes of YAML — and raised `RecursionError` instead of returning a verdict,
  breaking the validator's own contract that only a wrong argument type may raise. A
  document that crashes the validator is a document that was never validated, so the
  refusal must be an answer rather than a crash. Input schemas are now bounded to 8
  levels and documents to 16.
- (Plan 29, slice 8.6) An unchanged zero-millisecond baseline is no longer reported
  as a regression. `after >= before * (1 + ratio)` is satisfied by every
  non-negative observation once the baseline is zero, so two identical windows of
  sub-millisecond queries produced a `regressed` verdict and a human review
  request — on exactly the queries an optimization made too fast to measure, and
  while the same result's own reason line reported the ratio as improved. A zero
  baseline is now compared against zero directly, reports `ratio=undefined`
  instead of a misleading number, and can never read as improved.
- (Plan 29, slice 8.6) `skifer adaptive evaluate` refuses a `--store` path that
  does not exist instead of creating it. `sqlite3.connect()` creates the file it is
  given, so a mistyped path produced an empty store, an `evidence_unavailable`
  verdict indistinguishable from a genuine retention purge, exit code 0, and a
  proposal moved to `measured` on a measurement that never ran.
- (Plan 29, slice 8.4) Proposal artifacts now record paths relative to the proposals
  root instead of absolute ones. An absolute path pinned a reviewed artifact to the
  checkout that produced it: it broke as soon as a proposal was read elsewhere, wrote
  the local filesystem layout — username included — into a file a human is meant to
  read, and made two runs of identical content differ byte-for-byte even though the
  `proposal_id` is content-derived. `ProposalGenerator.resolve()` turns a recorded
  path back into a usable one and refuses anything absolute or escaping the root.
- (Plan 29, slice 7.3) The MCP query tool now advertises the bounds its service
  actually enforces. The input schema was built from the hard ceilings, so a service
  configured with a tighter `ServiceLimits` promised agents up to 1000 rows and 50
  filters while refusing anything above its own budget. The refusal was fail-closed,
  but a schema that overstates what may be asked is one an agent cannot plan against.
  `MCPTools` now derives its descriptor and its argument validation from
  `service.limits`, and deliberately has no fallback when that budget is absent.
- (Plan 29, slice 7.2) MCP resource discovery is now filtered by the caller's scopes.
  `list_resources` and `list_resource_templates` took no request context at all, so an
  agent holding no scope enumerated the whole governed surface and learned which scope
  opened each endpoint — reconnaissance the plan's definition of done explicitly rules
  out ("resources filtrées par scopes"). Both now require a `RequestContext`, the server
  resolves the caller on every handler rather than only on read, and a non-context
  argument fails closed instead of listing everything.
- (Plan 29, slice 7.1) **SQL injection in Spark SQL string literals.** Doubling the
  single quote is not sufficient: with Spark's default
  `spark.sql.parser.escapedStringLiterals=false` a backslash escapes the next
  character, so a value ending in `\` turned the closing quote into an escaped
  quote and let the rest of the value be parsed as SQL. Reproduced against a real
  local Spark session: `contract_id="x\\"` with `version=" OR 1=1 --"` returned every
  row of `contract_definitions` instead of none. New `escape_sql_string()` in
  `core/sql_compiler.py` doubles backslashes before quotes and is now used by
  `sql_literal()` and by all ten interpolated literals in `core/spark_backend.py`.
  The agent-reachable contract read added by this slice is what made the flaw
  reachable from outside; the other sites shared the same pattern.
- (Plan 29, slice 7.1) `AgentReadyDataService.get_contract` now shape-checks
  `contract_id` and `version` at the boundary before they reach storage — they are
  the only free text an external caller puts on a path that ends in SQL — and does
  so before touching the certification store.
- (Plan 29, slice 6.6) The planner now emits the exact mandatory fail-closed
  message for an `unknown` relationship cardinality, instead of prefixing it
  with a relationship name.
- (Plan 29, slice 6.4) A declared `many_to_many` relationship is now refused
  with its own cause instead of being reported as an unknown cardinality. The
  shared message told the author to "declare or certify uniqueness" for a
  cardinality they had already declared, pointing them at the wrong thing; it
  now names the fanout and the two real ways out (a bridge model, or restating
  the relationship at a grain where it is many_to_one).
- (Plan 29, slice 6.2) A proposed relationship candidate no longer guesses
  `to_entity`. It named an entity of the *target* model, which the pipeline
  cannot see, and was resolved from this model's projected outputs matched by
  bare column name — so a join onto a column called `id` silently attributed
  the target side to a local entity and emitted a confidently wrong candidate,
  while a non-colliding join was rejected outright. `to_entity` is now left for
  curation, the joined physical table is recorded next to the suggested
  `to_model` so the guess can be checked, and the relationship is named after
  the local foreign entity (matching the plan's own `orders_customer` example).
- (Plan 29, slice 6.1) `SemanticValidator` now rejects a malformed
  `entities:`/`relationships:` block instead of silently ignoring it. The parse
  layer skips any entry that is not a mapping, so `entities: [order, customer]`
  validated green with zero entities — an easy mistake to make since the
  *catalog summary* stores exactly that bare-name shape while a model must
  declare full mappings.
- (Plan 29, correctifs ultrareview 2 — merged_bug_001/bug_003) The
  preflight+recheck double-call to `enforce_certification_gate()` (`SemanticEngine.
  query()`/`create_view()`, `GenBIAgent._process()`/`_execute_query()`) no longer
  duplicates observability side-effects: the stdout warn banner and the override
  audit log (`access_policy.evaluate(..., count_warning=...)`) are now gated by
  the same `count_warning` flag as the counter, and the agent's recheck call now
  passes `count_warning=False` (it previously used the default `True`, doubling
  `certification_warning_count` and the banner on every agent `ask()`).
  `enforce_certification_gate()` also now returns the `certifications` tuple it
  already fetched, so `create_view()` reuses the recheck's tuple for the DDL
  provenance comment instead of re-fetching a 3rd time (store round-trips per
  certified view: 3 → 2).
- (Plan 29, correctifs ultrareview 2 — bug_010) `SqliteCertificationStore`
  now opens its connection with `check_same_thread=False`, matching the
  existing `SqliteHistoryStore` precedent. Databricks Model Serving builds the
  store on the `load_context()` init thread and queries it from `predict()`
  worker threads; without this flag every lookup off the init thread raised
  `sqlite3.ProgrammingError`, which `SemanticEngine._get_certification`
  silently degraded to `MISSING`, denying every request the moment
  `semantic_certification_policy` left `off`.
- (Plan 29, correctifs ultrareview 2 — bug_002) `PublicationCoordinator.publish()`
  now propagates the real state returned by `quarantine_staging()` instead of
  hardcoding `"QUARANTINED"`, so a quarantine-write failure (`CHECK_ERROR`) is
  reported accurately instead of pointing operators at a snapshot that was
  never written.
- (Plan 29, correctifs review Feature 1 — F09) `quarantine_staging()` now
  passes failed row-level check results into real quarantine tagging, rejects
  reserved metadata-column collisions before writing, and records quarantine
  run events against the physical `target_fqn`. The pure-Python test fake only
  evaluates `IS NULL`/`IS NOT NULL` predicates by design; the full SQL predicate
  grammar is validated through the real Spark backend.
- (Plan 29, correctifs review Feature 1 — F08) `promote_staging()` now
  resumes runs already recorded in `PROMOTING`, making crash recovery
  idempotent across the pre-write marker and the target overwrite; the
  `PROMOTED` fast path also performs the orphaned staging cleanup that was
  previously skipped. Strict `resume(run_id)` support without a caller-provided
  `definition` remains future work because it requires a broader store read API
  such as `get_contract(...)`.
- (Plan 29, correctifs review Feature 1 — F07) `run_process_to_table()`
  now wires certified publication into the batch write path when a schema
  declares `data_product`: the engine stages, validates, records check results,
  then promotes or quarantines. Schemas without `data_product` keep the legacy
  direct `_write_dataframe()` path unchanged, and certified publication now
  refuses streaming, JDBC sinks and materialized views explicitly. Crash
  recovery via `.resume()` remains future work.
- (Plan 29, correctifs review Feature 1 — F05) `promote_staging()` now
  refuses promotion when recorded critical checks for the staged run are in
  `FAIL` or `ERROR`, while keeping the current non-blocking behaviour when no
  checks are recorded yet; real check execution/wiring before promotion
  remains future work.
- (Plan 29, correctifs review Feature 1/3 — F06) Certified-publication run
  events now key `RunEvent.dataset` on the physical `target_fqn`, aligning
  publication history with the semantic certification gate lookup on
  `model["table"]`. Preserving `data_product_id` explicitly on `RunEvent`
  remains future work because it requires a persistent schema migration.
- (Plan 29, correctifs review Feature 3 — F13/F16) Serving now serializes
  policy denials with explicit decision/reasons/recommended action in the
  assistant text response, and the serving/agentic docs now state clearly that
  request `consumer_id`/`user_id`/`trace_id` are unauthenticated client
  metadata that must not grant scopes or sensitive authorization.
- (Plan 29, correctifs review Feature 3 — F12) Semantic view provenance
  comments now persist the certification state actually observed at view
  creation time, including the active policy mode plus the certified
  contract version and definition hash when available, instead of echoing
  empty dependency placeholders.
- (Plan 29, correctifs review Feature 3 — F11) Certification overrides now
  require the explicit `certification_override` break-glass scope on the
  requesting consumer context, require the override actor to match that
  context's `consumer_id`, reject naive `expires_at` datetimes with a clear
  validation error, and emit structured WARNING/ERROR audit logs for accepted
  and rejected attempts. A dedicated durable audit store remains future work
  because it would introduce a new persistence subsystem beyond this bounded
  fix.
- (Plan 29, correctifs review Feature 3 — F10) Semantic certification now
  fails closed when a semantic model resolves no physical dependency: empty
  dependency sets are evaluated as a missing certification instead of being
  implicitly allowed.
- (Plan 29, correctifs review Feature 3 — F03) Aligned the agent query path
  with SemanticEngine's certification preflight/recheck sequence so known
  denials happen before query resolution and races are caught before SQL
  execution.
- (Plan 29, correctifs review Feature 3 — F04 partiel) Semantic certification
  decisions now reject expired certifications and promoted runs with critical
  failed/error checks; `HASH_MISMATCH` and `UNAUTHORIZED` remain documented
  future work because the semantic model schema does not yet expose expected
  contract versions or authorized scopes.
- (Plan 29, correctifs review Feature 3 — F02) Completed Delta certification reads for promoted status, history and check results, and wired a default SQLite certification store into agent and serving SemanticEngine entry points.
- (Plan 29, correctifs review Feature 3) Corrected the semantic certification config example to keep governance keys at the environment root, moved `GenBIAgent` SQL printing after a successful certification gate, and fixed `SemanticEngine.certification_warning_count` so warn-mode queries increment once per logical request instead of once per recheck.
- (Plan 29, correctifs ultrareview feature 0) The semantic catalog no longer
  churns between runs: auto-derived tags were built with `list(set(...))`, whose
  order varies with Python hash randomization, so `semantic_catalog.yaml` was
  rewritten with reshuffled tags on every `--promote`. They are sorted now.
- (Plan 29, correctifs ultrareview feature 0) `semantic/persistence.py` (new)
  holds the shared `write_yaml_atomic()` and `build_catalog_entry()` helpers.
  The atomic-write pattern was copy-pasted across `cli.py`, `semantic/sync.py`
  and `semantic/draft_builder.py`, and the catalog-entry builder was duplicated
  verbatim between `cli.py` and `SemanticBuilder` — letting the LLM path and the
  CLI promote path drift into different catalog shapes for the same model.
  `SemanticBuilder._write_yaml()` now writes atomically too, via `safe_dump`
  instead of `yaml.dump`.
- (Plan 29, correctifs ultrareview feature 0) `SemanticSynchronizer` now merges
  every model-level key found in the base draft, the curated model or the
  candidate, instead of a fixed allow-list. The allow-list silently dropped
  `synonyms` — which `SemanticBuilder.build_from_projection()` is explicitly
  allowed to write — as well as hand-authored keys such as `tags` or
  `base_filter`, which made `--promote` refuse permanently after the first
  pipeline drift and broke the documented enrichment loop.
- `tests/test_schema_loader.py`: `test_parse_schema_malformed_yaml_raises` had lost its `def` line, so its body ran at import time and the malformed-YAML case was never actually exercised as a test. Restored.
- `core/json_schema.py`: the top-level `partials:` block (Plan 25) was never registered in the generated JSON Schema — with `additionalProperties: false`, any YAML using partials failed editor-side/`skifer validate` validation. Added `partials` property + `PartialDef`.
- `ceil`, `between` and `not_between` now work on the Spark execution path: they were listed in the operator catalog but missing from the SparkBackend dispatch tables (their only implementations lived in the removed legacy modules), so a YAML `between:` filter raised "Unknown filter operator" at runtime.
- `expr:`, `lit:`, `nvl:`, `coalesce:` and `when:` values containing commas are no longer truncated by IR parsing (e.g. `expr:concat(col1, '_x')` reaches Spark whole).
- `in`/`not_in` filter values with leading/trailing spaces now log the same warning on the Spark path as the legacy string path did.

### Security

- (Plan 29, slice 0.6) `SemanticValidator` now rejects dimension and metric
  names that are not plain SQL identifiers, and the LLM enrichment boundary
  rejects them before they are ever merged. `QueryResolver` interpolates those
  names directly as SQL aliases (`<expr> AS <name>`), so a name such as
  `n FROM secrets; DROP TABLE audit--` previously passed every check and
  reached the emitted SQL — an injection path through LLM-authored metric
  names. New metric aggregate types are validated at the same boundary.
- (Plan 29, slice 0.5) The `skifer` CLI now exposes
  `semantic sync PIPELINE --check|--write-draft|--promote` and
  `semantic validate PIPELINE MODEL` for deterministic semantic-layer CI.
  The sync commands return stable CI exit codes (`0` current/success,
  `1` technical or validation failure, `2` drift detected or draft updated,
  `3` conflict/rename suggestion), keep `--check` strictly side-effect free,
  refuse `--promote` on sync conflicts or semantic validation failures, and
  promote via the existing `SemanticEngine.update_catalog()` catalog path.
  The validation command cross-checks a semantic YAML against the pipeline's
  projected outputs and surfaces explicit contract/projection mismatch errors.
  `--promote` is a no-op on an already-current curated model (re-promoting an
  unchanged pipeline would otherwise have overwritten it with the un-curated
  draft) and refuses outright, rather than writing, whenever promotion would
  drop content a human authored in the curated model.
- (Plan 29, slice 0.4) `semantic.sync` now performs a report-first,
  metadata-driven three-way synchronization between the last managed draft,
  the curated semantic model and a freshly regenerated candidate draft. It
  preserves curated edits, reports deterministic auto-applicable changes,
  flags blocking conflicts such as removed generated dependencies and
  narrowing type changes, emits explicit rename suggestions without applying
  them, and only writes an updated `.drafts/<model>.yaml` when the full report
  is conflict-free and unambiguous. A grain change is detected by comparing the
  `contract.grain` now persisted in the draft's `metadata.grain`, so it is
  caught on every pipeline shape rather than only on aggregate pipelines.
- (Plan 29, slice 0.3) `semantic.SemanticDraftBuilder` now turns a
  `ProjectedSchema` plus the parsed contract/semantic seed into a managed,
  byte-stable semantic-model draft under `semantic_models/.drafts/`. The
  builder is fully deterministic and LLM-free, emits declared or structurally
  safe dimensions only, projects declarative aggregate measures as metrics,
  carries the source contract/version plus projection definition hash, writes
  atomically via same-directory temp files + `os.replace()`, and refuses to
  overwrite an unrecognized curated file without explicit promotion. Aggregates
  the pipeline supports but the semantic layer does not (`stddev`, `variance`,
  `sum_distinct`, `approx_count_distinct`, `first`, `last`) are listed under
  `metadata.unmapped_measures` for curation rather than failing the draft, and
  the `row_count` fallback emitted when no measure maps is flagged
  `needs_curation` so it is replaced before promotion.
- (Plan 29, slice 3.4) Semantic agent query execution now enforces the
  certification gate before backend SQL, supports bounded attributed
  `CertificationOverride` objects for direct SemanticEngine calls, and exposes
  an in-memory warning counter for warn-mode migration windows.
- (Plan 29, slice 3.3) Semantic query and view execution now support an
  optional certification gate with pre-compile and pre-execute checks plus a
  non-sensitive definition identity comment on created views.
- (Plan 29, slice 3.2) Semantic dependency resolution now returns a stable,
  typed tuple of deduplicated physical datasets from the current semantic-model
  schema, preserving a forward-compatible contract/hash shape without
  speculative multi-source handling.
- (Plan 29, slice 3.1) Semantic certification policy now evaluates purely as
  `ALLOW`, `WARN`, `DENY` or `REQUIRE_HUMAN` from an explicit consumer context
  and policy mode, before any SQL or LLM work begins.
- (Plan 29, slice 1.5) A staged certified-publication run can now promote its
  validated snapshot through `PROMOTING` to `PROMOTED`; retries after promotion
  are idempotent and do not rewrite the target.
- (Plan 29, slice 1.4) Row-level quarantine now retains deterministic violation
  predicates only for failed row checks and rejects collisions with reserved
  quarantine metadata columns.
- (Plan 29, slice 1.3) Blocking staging validation can now snapshot an exact
  quarantine copy before cleanup. A quarantine-write error preserves staging
  and records `CHECK_ERROR`, leaving the certified target untouched.
- (Plan 29, slice 1.2) Certified publication runs now allocate a validated UUID
  and an exact `_skifer_staging` target, persist `STARTED`/`STAGING`/`STAGED`
  events, and use dedicated backend operations for staging I/O and cleanup.
- (Plan 29, slice 2.4) Certification stores expose current certification and
  run history. The optional Unity Catalog mirror writes only allowlisted,
  non-sensitive tags and returns `SYNC_ERROR` on permission failure without
  invalidating the local certification.
- (Plan 29, slice 2.3) `LoadFreshnessCheck` now measures time since the latest
  successful promotion, separately from event-time `DataFreshnessCheck`/
  compatible `FreshnessCheck`. Both accept an injected UTC clock; future values
  under a controlled clock produce `ERROR` rather than an ambiguous SLA result.
- (Plan 29, slice 2.2) SQLite certification persistence now records immutable
  contract, run and check events with schema migration and event-ID idempotence.
  A targeted Delta adapter uses the same append-only contract through Spark
  backend primitives; it does not introduce another processing backend.
- (Plan 29, slice 2.1) `canonicalize_contract()` turns the typed pipeline
  contract into a versioned SHA-256 identity with deterministic JSON; human
  descriptions and ownership stay queryable but do not invalidate a certified
  definition. A loss-aware ODCS 3.1 export maps fundamentals, schema, quality,
  owner and reader role, and reports every unmapped source field explicitly.
- (Plan 29, slice 1.1) Data-quality results now carry an explicit `PASS`,
  `FAIL`, `ERROR` or `SKIPPED` status while retaining the `passed` compatibility
  property (`True` only for `PASS`). Row-level contracts expose safe SQL
  violation predicates; unknown operators are `SKIPPED`, and backend exceptions
  are `ERROR`, so neither can silently satisfy a critical contract.
- (Plan 29, slice 0.2) `semantic.OutputProjector` derives a deterministic,
  Spark-free `ProjectedSchema` from the parsed pipeline IR. It records output
  provenance, safe physical-type inference and explicit unknown diagnostics for
  raw SQL, Python rules, heterogeneous coalescing and `keep_all_columns`; its
  canonical hash intentionally excludes source paths and timestamps.
- (Plan 29, slice 0.1) Pipeline schemas can now declare optional
  `data_product`, `contract` and `semantic` metadata. The loader validates the
  output contract and semantic references before Spark starts, and the immutable
  IR exposes typed product, output-field and semantic-seed objects. The pipeline
  JSON Schema is updated at the same time; schemas that do not use these blocks
  retain their existing behaviour.

### Documentation

- Added runnable examples 21–22 for Spark-free `AgenticHub` routing through the
  dictionary and lineage agents, plus live `QualityAgent` checks that distinguish
  failures from execution errors and persist two runs in disposable local history.
- **Removed `example/`, the Jupyter notebook directory that nothing executed.** It held
  the pre-Plan-33 version of the same idea as `examples/`, and having both invited the
  question of which one to trust. Two of its seven notebooks imported
  `skifer.backends.spark`, deleted by Plan 26, so they had stopped working
  without anything noticing; the rest had not been run in months. Two published
  documentation pages still sent readers to it, alongside the tested examples they had
  just gained. Everything it demonstrated that no example covered is now covered.
- Added runnable examples 19–20 so that removal loses nothing: static rule redundancy
  analysis through both `RuleAnalyzer` and `engine.explain_rules()`, and offline
  `BuilderAgent` drafting with its validation refusal and orchestration export. Example 20
  prints the generated Airflow task body, which is a TODO scaffold — a DAG copied without
  reading it schedules nothing and reports success.
- (Plan 34, phase 6) Wired all eighteen runnable examples into their relevant feature
  documentation and routed the getting-started next steps through the demonstrated output.
- (Plan 34, phase 5) Added dependency-free runnable examples 16–18 for the scoped
  read-only MCP boundary, explainable adaptive Gold proposals and review exit codes,
  and exact approvals with idempotent capability execution and audited compensation.
- (Plan 34, phase 4) Added Spark-free runnable examples 13–15 for deterministic
  semantic projection and sync exit codes, domain-graph join planning with fanout and
  calendar guardrails, and names-only GenBI interpretation through an offline stub provider.
- (Plan 34, phase 3) Added locally runnable examples 10–12 for failed certified
  publication with row-tagged quarantine, static lineage and data-dictionary output,
  and dependency-free runtime tracing with redaction and exporter-failure isolation.
- (Plan 34, phase 2) Added locally runnable examples 08–09 for materialized-view SQL
  compilation and definition hashing without Spark, plus finite streaming-table runs that
  reuse an automatic checkpoint and apply CDC type 1 upserts; both print real guardrail refusals.
- (Plan 34, phase 1) Added locally runnable examples 05–07 for Python business rules,
  joins and declarative aggregates, nested partials and their debug materialization modes,
  and JSON sources shaped through grouped filters, a registered loader, development limits,
  and pre-aggregation columns; each example also prints a real framework refusal.
- (Plan 34, phase 0) The example suite now checks that each example still prints what its
  README promises, not merely that it exits zero. An example that keeps running while
  printing something else drifts without failing anything, which is the failure mode
  documentation examples actually have. Every example gained a uniform
  `What you should see` section, and each is still run in its own subprocess: a shared
  process would let one pass because a previous one had started Spark or registered a
  rule for it.
- (Plan 33) Brought `CLAUDE.md` and `AGENTS.md` back in step with the code, as the release
  checklist requires: the `docs` extra and the strict site build are listed among the
  commands, Plan 29 is recorded as fully merged and Plan 33 added, and both files stated
  that "all tests mock Spark" — which is false for 182 of them, and is precisely the
  belief that let five defects ship on the documented local path.
- (Plan 33) Added a `docs` optional dependency group. The repository has shipped an
  MkDocs configuration and a release checklist requiring the site to be up to date,
  while declaring neither MkDocs nor its theme anywhere — so nobody could build or
  preview the documentation without guessing the toolchain. `pip install -e ".[docs]"`
  now makes `mkdocs build --strict` runnable.
- (Plan 33, phases C–D) Split MCP, supervised adaptive Gold, and governed
  capabilities out of the conversational agentic guide; added an end-to-end
  governance narrative; made every reader-facing documentation page reachable
  through grouped MkDocs navigation; added a regression test for orphan pages;
  and moved root-level workflow notes into `docs/contributing/`.

## [1.4.1] - 2026-07-02

### Fixed
- `.github/workflows/publish-pypi.yml`, `.github/workflows/publish-testpypi.yml`: switched package publishing from OIDC trusted publishing to explicit PyPI API tokens (`PYPI_API_TOKEN` and `TEST_PYPI_API_TOKEN`) so the workflows can publish with GitHub environment secrets.
- `backends/spark.py`: `SparkBackend.table_exists()` now probes table existence with `SHOW TABLES ... LIKE` instead of `SHOW COLUMNS IN <table>`, avoiding noisy Databricks `TABLE_OR_VIEW_NOT_FOUND` stacktraces during first-run sandbox clone resolution while preserving temp-view fallback behavior.

### Changed
- `.gitignore`: ignore the local `.pip-cache/` directory and stop tracking the generated macOS `example/.DS_Store` file.
- Repositioned project documentation and package metadata around the stabilized Spark/Databricks product path, with local PySpark/Delta as the development runtime. Legacy non-Spark connector references are now treated as compatibility details rather than the public positioning.
- Initialized the repo-local multi-agent workflow scaffold (`init.md`, `.agents/`, `.gstack/`, `features/_template/`, `adr/`, `tools/brain/`) adapted from a prior internal workflow and aligned to the Spark/Databricks stabilization focus.

## [1.4.0] - 2026-07-01

### Added
- `docs/core.md`, `CLAUDE.md`, `AGENTS.md` (Plan 25, phase 25.5): documented the `partials:` block, its load/execution semantics, the `intermediate_mode` run-global materialization knob, and added Plan 25 to the roadmap index.
- `core/interpreter.py` (Plan 25, phase 25.4): `intermediate_mode: table` — a partial's output is written as a physical intermediate table for restartability / perf inspection. The FQN is deterministic and env-aware: a dedicated `skifer_partials` schema suffixed with the sandbox suffix (`catalog.skifer_partials_<suffix>.<alias>`), so concurrent interactive runs never collide. The schema is auto-created; the parent keeps using the DataFrame directly.
- `core/backend.py`, `backends/spark.py`, `backends/snowpark.py`, `backends/sql_base.py`, `core/interpreter.py` (Plan 25, phase 25.3): `intermediate_mode: temp_view` for nested partials. New optional `Backend.register_temp_view(df, name)` capability (`"temp_view"`) — implemented for Spark (`createOrReplaceTempView`), Snowpark (`create_or_replace_temp_view`) and SQL backends (`CREATE OR REPLACE TEMPORARY VIEW`, not advertised by default). The partial's view/table name is derived from its `alias` (sandbox-suffixed), so no `debug_name` is needed. Backends lacking the capability fall back to inline with a warning; the parent always keeps using the DataFrame directly.
- `core/interpreter.py`, `core/core.py`, `core/patterns.py` (Plan 25, phase 25.2): `partials:` are now executed inline. Each nested schema runs through the full `process_schema` path (recursively) before source loading and is injected under its alias — a `join` can therefore depend on a column produced by a business rule inside the partial, with no intermediate table. A run-global `intermediate_mode` param (`inline` default; `temp_view`/`table` land in later phases) threads from `run_from_yaml(params=…)` → `run_process_to_table` → `process_schema`. A partial alias supplied via `dataframes_in` overrides execution.
- `core/schema_loader.py`, `core/ir.py` (Plan 25, phase 25.1): declarative `partials:` block — a schema can reference nested YAML sub-transformations by `{alias, path}`. Child schemas are recursively loaded (relative paths resolve from the parent YAML directory), inherit the parent's params, and are exposed under their `alias` to `join`/`business_rules`. Alias uniqueness across `partials`/`tables`, and cyclic references (direct or indirect) fail fast at load time. `ParsedSchema` now carries a `partials` list of `ParsedPartial`.
## [1.3.0] - 2026-06-29

### Added
- `core/context.py`: an active environment may declare an optional `params:` mapping in `config.yaml`; these are merged into `ExecutionContext.default_params` (and therefore `engine.default_params`). Minimal notebooks can now run templated YAMLs (e.g. `{{ inbound_base_path }}`) without passing storage paths. Priority: explicit `run_from_yaml(params=…)` > config environment `params` > built-in `catalog`/`env` (built-ins win on key collision so a stray `params.catalog` cannot shadow the resolved catalog). A non-mapping `params` fails fast with a clear config error.

### Fixed
- `core/context.py`, `core/core.py`, `core/interpreter.py`: environment matching against `config.yaml` is now case-insensitive (centralized in `ExecutionContext.env_config()`). Previously `is_production` (and `allow_raw_sql`) were looked up with `self.env.lower()` against upper-cased config keys (`DEV`, `PROD`, …), so the lookup never matched and `is_production` always resolved to `False` — disabling the production-mode sandbox guard.

## [1.2.0] - 2026-06-25

### Added
- `core/op_catalog.py`, `core/operations.py`, `backends/sql_base.py`: added the `ceil` select_final column operation across the catalog, Spark runtime, and SQL runtime.
- `core/op_catalog.py`: registered the `not_between` filter operator with list-style arity for two comma-separated bounds and documented it in the operator catalogs.
- `backends/sql_base.py`: SQL backends now support `not_between` filters with escaped bounds and arity validation.
- Spark join planning now accepts `left_anti` and `left_semi` join types, plus tolerant aliases (`anti`, `left anti`, `semi`, `left semi`) normalized in `core/ir.py`.
- `core/op_catalog.py`: registered the `between` filter operator with list-style arity for two comma-separated bounds (`lo,hi`) and documented it in the operator catalogs.
- `core/operations.py`: Spark filter expressions now support `between` with inclusive bounds and fail fast when the filter does not provide exactly two values.
- `backends/sql_base.py`: SQL backends now support inclusive `between` filters with escaped bounds and arity validation.

### Fixed
- `core/rule_executor.py`: a fused `projection` stage whose rule produces a column name already present in the input DataFrame no longer raises `AMBIGUOUS_REFERENCE`. The rewritten column now replaces the input column in place (position preserved), matching sequential `withColumn` semantics.

### Changed
- `core/interpreter.py` now preserves Spark anti/semi semantics on different-key joins by skipping the post-join drop of right-side key columns; `left_anti` and `left_semi` return only left-side columns as intended.
- `backends/sql_base.py` and `backends/snowpark.py` now fail fast with `NotImplementedError` for anti/semi joins instead of executing unsupported backend paths. Spark DataFrame remains the only supported backend for these join types.

## [1.1.0] - 2026-06-22

### Added
- Full outer join support in YAML schema: `type: full` (aliases acceptés : `outer`, `full outer`, `full_outer`). Validation fail-fast des types de join avec message d'erreur explicite sur les valeurs inconnues. Types canoniques : `left`, `right`, `inner`, `full`, `cross` (plan 20).
- `DatabricksProvider` in `llm_provider.py`: LLM provider for Databricks Foundation Models API (OpenAI-compatible). Reads `DATABRICKS_HOST`, `DATABRICKS_TOKEN`, `DATABRICKS_LLM_MODEL` from environment. Auto-detected by `get_llm_provider()` when both Databricks env vars are present (plan 19 phase 1).
- `skifer.serving` package: `hub_response_to_text()` serializer converts any `HubResponse` type to plain text — shared between CLI and MLflow serving layer. Added `[serving]` optional dependency group (`mlflow>=2.12,<3`, `openai>=1.0`) (plan 19 phase 2).
- `SkiferChatModel` in `serving/chat_model.py`: `mlflow.pyfunc.ChatModel` wrapper around `AgenticHub`. `load_context()` initialises SparkSession + hub once at pod startup; `predict()` converts OpenAI-format messages to `hub.ask()` and returns an OpenAI-compatible response dict (plan 19 phase 3).
- `scripts/deploy_to_databricks.py`: deployment helper that logs `SkiferChatModel` to a Databricks MLflow experiment, registers it in Unity Catalog, and prints instructions for creating the Model Serving endpoint and testing it via curl (plan 19 phase 4).

## [1.0.0] - 2026-06-16

First stable release — promoted from the `1.0.0-beta.*` line (Plans 11 through 18: multi-platform backends, external declarative sources, JDBC sink, rule engine optimization, core IR/fail-fast refactor, automated PyPI/TestPyPI publishing).

### Added

- `utils.py`: new `configure_logging(level=logging.INFO)` — attaches a `StreamHandler` to the `"skifer"` logger so the step-by-step pipeline logs (`[Load]`, `[Join]`, `[Rule]`, `[Write]`, …) emitted via `logger.info()` since Plan 17/18 are visible again in notebooks/scripts without needing `logging.basicConfig()`. Idempotent (no duplicate handlers), scoped to the package logger (not root), `propagate=False` to avoid duplicate lines. Exported from the top-level package.
- `utils.py`: `setup_notebook()` now calls `configure_logging()` by default (new `log_level` kwarg, defaults to `logging.INFO`; pass `log_level=None` to skip).
- Workflows GitHub Actions `.github/workflows/publish-testpypi.yml` et `publish-pypi.yml` pour la publication automatisée du package (TestPyPI sur push `main`/dispatch manuel, PyPI sur tag `v*`/dispatch manuel)
- Métadonnées PyPI complètes dans `pyproject.toml` (`license`, `keywords`, `project.urls`, classifiers Python 3.9–3.12)
- `core/op_catalog.py`: new operator catalog module — single source of truth for all filter operators (`FILTER_OPERATORS`) and column operations (`COLUMN_OPS`), with alias resolution helpers (`resolve_filter_operator`, `resolve_column_op`) and a `suggest()` helper backed by `difflib`. No Spark dependency. (Plan 17-1.1)
- `core/schema_loader.py`: fail-fast operator validation at schema load time — unknown filter operators or column ops raise a `ValueError` listing all problems at once with `Did you mean …?` suggestions; aliases (`eq`, `gt`, `>=` …) are accepted. (Plan 17-1.2)
- `core/schema_loader.py`: join aliases (`table_from`/`table_to`) are now validated at load time against declared table aliases/names; an unknown reference raises `ValueError` with `Did you mean …?` suggestions instead of a bare `KeyError` at runtime. (Plan 17-1.4)
- `core/core.py`: `run_union_sources_to_table` no longer calls `count()` before `dropDuplicates` — the full count triggered an extra Spark job just for a log message. (Plan 17-0.1)
- `core/core.py`: `dev_limit` is now applied **after** `filter`, `preprocess`, `quality_checks`, and `filter_groups` instead of before them, so the limit correctly samples from already-filtered data. (Plan 17-0.2)
- `core/core.py`: `add_columns` now delegates to `get_select_expressions`, enabling the full `when/else` dict form and compact conditional chains. (Plan 17-0.3)
- `core/registry.py`: `RuleSpec` now carries a lazy `profile` property that caches the AST `RuleProfile` on first access, avoiding repeated `inspect.getsource` + AST parsing across `analyze_rules` and `_sort_projection_stage`. (Plan 17-0.4)
- `core/rule_analyzer.py`: AST expressions are now canonicalized before `DUPLICATE_EXPR` comparison — different Spark import aliases (`F`, `sf`, `functions`) are normalized to a common `_F` placeholder so functionally identical expressions in different rules are correctly flagged as duplicates. (Plan 17-0.5)
- `core/core.py`: `_is_running_as_job`, `_get_workspace_client`, and `_get_clean_username` are now thin wrappers that delegate to `core/environment.py`, eliminating duplicated detection logic. (Plan 17-2.1)
- `sinks/jdbc.py`: new `JDBCSink` for PostgreSQL-compatible JDBC writes driven by `.env` (`POSTGRES_HOST`, `POSTGRES_PORT`, `POSTGRES_DB`, `POSTGRES_USER`, `POSTGRES_PASSWORD`).
- `core/schema_loader.py`, `core/core.py`: new optional YAML `sink:` block to route `run_process_to_table()` to PostgreSQL/Timescale via Spark JDBC while keeping Delta as the default sink.
- `core/core.py`: new `engine.run_from_yaml(path, target_layer, target_table_name=None)` convenience method — loads the YAML (with `default_params`) and runs the pipeline in one call; `target_table_name` defaults to the YAML filename stem.
- `utils.py`: new `setup_notebook(*extra_paths)` helper — finds the project root (via `config.yaml`), adds extra subdirs to `sys.path`, and returns the root path; replaces the boilerplate setup cell in notebooks.

### Changed

- `core/operations.py`, `backends/snowpark.py`, `backends/sql_base.py`: unknown filter operators, unknown `when:` conditions, and unknown column operations now raise `ValueError` with suggestions instead of silently returning `lit(True)` / `lit(False)` / passing the column through unchanged. `print()` calls replaced by `logging`. (Plan 17-1.3)
- `core/backend.py`, `backends/spark.py`, `backends/snowpark.py`, `backends/sql_base.py`, `core/core.py`: multi-condition `when` chains in the dict form of `select_final` were calling `.when()` directly on the result column — a PySpark-specific pattern not guaranteed on other backends. Introduced `when_chain(conditions, otherwise_val)` on the Backend Protocol and all implementations; `get_select_expressions` now routes all CASE WHEN expressions through the backend. (Plan 18-B.3)
- `core/schema_loader.py`, `core/core.py`: compact `when/then/else` chains in `select_final` / `add_columns` ops lists now require exactly 3 elements `[when:..., then:..., else:...]`. A chain with fewer or more elements previously produced silently wrong results (no column applied, or extra ops ignored); it now raises a descriptive `ValueError` both at schema load time and at runtime as a defense-in-depth guard. (Plan 18-B.2)
- `core/core.py`: `run_process_to_table`, `run_process_and_split`, and `run_union_sources_to_table` no longer drop the target table **before** running `process_schema`. All backends already use `mode("overwrite")` with schema evolution (`overwriteSchema=true` on Delta), so the pre-processing drop was both redundant and dangerous — a failed run would leave the target table permanently destroyed. The write is now fully atomic: the previous table survives intact if processing raises. (Plan 18-B.1)
- `core/interpreter.py` (new), `core/core.py`: `process_schema`, `get_select_expressions`, and `_apply_business_rules` extracted from `SkiferEngine` into a new `SchemaInterpreter` class. `SkiferEngine` now holds a `_interpreter` and delegates to it; the three public methods remain as one-line wrappers. All `print()` calls inside the extracted methods replaced by `logging`. (Plan 17-2.3)
- `core/patterns.py` (new), `core/core.py`: `run_process_to_table`, `run_process_and_split`, `run_union_sources_to_table`, and `run_from_yaml` extracted from `SkiferEngine` into a new `PipelinePatterns` class. All remaining `print()` calls in `core.py` outside `describe_schema` replaced by `logging`. (Plan 17-2.4)
- `core/ir.py` (new): Intermediate Representation for pipeline schemas. Introduces `ParsedOp`, `ParsedFilter`, `WhenClause`, `ParsedColumnSpec`, `ParsedJoin`, `ParsedTable`, `ParsedSchema`, and `parse_to_ir()`. Parses the full schema dict once at load time; consumers (interpreter, lineage, inspection) will use it in subsequent plan points. (Plan 17-3.1)
- `backends/spark.py`, `backends/snowpark.py`, `backends/sql_base.py`, `core/backend.py`: all backends now implement `apply_op(c, ParsedOp)` and `build_filter(ParsedFilter)` via per-backend dispatch tables (`_SPARK_FILTER_DISPATCH`, `_SPARK_OP_DISPATCH` in Spark). String-based `apply_operation` / `build_filter_expression` are thin wrappers that parse their string argument and delegate. `core/interpreter.py` now routes filter processing through `build_filter(ParsedFilter)` directly. Aliases (`eq`, `gt`, `>=`, …) are resolved to canonical names before dispatch lookup via `resolve_filter_operator`. (Plan 18-3.2)
- `core/op_catalog.py`: two new module-level type-inference maps — `OP_INFERRED_TYPE` (op name → SQL type, e.g. `round→double`, `to_date→date`) and `CAST_INFERRED_TYPE` (cast arg → SQL type) — extracted from the inline `_TYPE_FROM_OP` dict that lived inside `infer_output_schema`. (Plan 18-B.7)
- `core/schema_loader.py`: two new YAML forms accepted as alternatives to the existing string mini-language. (1) **Filter mapping form** — `filter:` can now be a mapping (`{region: EMEA, status: {in: [ACTIVE, PENDING]}, customer_id: is_not_null}`); bare string values that match a no-arg operator are treated as that operator, all others as `equals`. (2) **select_final/add_columns mapping form** — entries with `from`/`as` keys (`{from: amount, as: amount_eur, ops: [{cast: double}]}`) are accepted; single-key dict ops like `{cast: double}` are converted to the canonical op-string `"cast:double"`. Both new forms normalize to the same internal representation as the existing string/list forms and go through the same validation. (Plan 18-3.5)
- `lineage/tracker.py` — `LineageTracker.from_schema` now calls `parse_to_ir(schema_dict)` and walks `ParsedTable`, `ParsedJoin`, and `ParsedColumnSpec` IR objects instead of raw dicts. Op strings reconstructed via `op.name:arg` only at the edge boundary; `is_conditional` replaces the `isinstance(entry, dict)` check. Multi-key joins now emit one edge per key pair. Output (graph edges) unchanged. (Plan 18-3.4)
- `core/json_schema.py` (new): `generate_json_schema() -> dict` builds a JSON Schema (draft-07) for Skifer pipeline YAMLs, derived from the operator catalog. Filter operator enums and column op descriptions are generated from `FILTER_OPERATORS` / `COLUMN_OPS` — adding a new operator to the catalog automatically surfaces it in the schema. Covers all three `filter` forms (string, dict, mapping) and all three `select_final`/`add_columns` forms (list, `source`/`target`, `from`/`as`). (Plan 18-4.1)
- `schemas/skifer-pipeline.schema.json` (new): committed schema file generated from `generate_json_schema()`. The non-drift test `tests/test_json_schema.py::TestNonDrift::test_committed_schema_matches_generated` fails if the file is stale — regenerate with `python -c "from skifer.core.json_schema import generate_json_schema; import json; print(json.dumps(generate_json_schema(), indent=2))" > schemas/skifer-pipeline.schema.json`. (Plan 18-4.1)
- `cli.py`: new `skifer validate <paths…>` subcommand — validates one or more pipeline YAML schema files without requiring Spark. Accepts glob patterns; auto-injects sentinel values for `{{ key }}` template placeholders so templated schemas pass structural validation. Aggregates all errors across all files, prints per-file `OK` / `FAIL` lines and a summary, and exits non-zero if any file fails. (Plan 18-4.2)
- `core/core.py`: `_auto_detect_environment` now caches its result in a module-level dict `_ENV_DETECTION_CACHE` keyed by `(absolute_config_path, mtime)`. Subsequent engine instantiations within the same Python process that use the same unmodified config file skip all catalog network checks. Set `env_detection_cache: false` in `config.yaml` to opt out. `SkiferEngine.clear_env_detection_cache()` allows explicit invalidation. (Plan 18-B.5)
- `core/sandbox.py`, `core/interpreter.py`: `SandboxResolver.resolve` now memoizes in `_resolve_cache` (instance dict) so `table_exists`/`schema_exists` are called at most once per table per resolver instance. `SchemaInterpreter` now holds a single `_sandbox_resolver` reused across all `process_schema` calls on the same engine, so cloned tables are never re-checked within a session. (Plan 18-B.6)
- `core/core.py` — `describe_schema` and `infer_output_schema` now consume the `ParsedSchema` IR (via `parse_to_ir`) instead of walking raw schema dicts. Both functions call `parse_to_ir(schema_dict)` once and read `ParsedTable`, `ParsedJoin`, and `ParsedColumnSpec` objects throughout; op strings are reconstructed only at output boundaries. (Plan 18-3.3)

### Fixed

- `SparkBackend.sql()` — ajout de l'alias manquant (`sql` → `execute_sql`) requis par les checks d'observabilité (`NullCheck`, `UniqueCheck`, `TypeCheck`, etc.)
- `core/patterns.py`, `backends/spark.py`: `run_union_sources_to_table` now uses `backend.table_exists()` before reading each source table, replacing the broad `except Exception` that previously swallowed permission and network errors. `SparkBackend.table_exists` also falls back to `spark.catalog.tableExists` to handle session-scoped temp views. Only genuinely absent tables are skipped (logged at WARNING); all other errors propagate. (Plan 18-B.4)
- `backends/spark.py`, `core/writer.py`: sandbox schema creation and table resolution now strip the catalog prefix in local mode — `spark_catalog` only supports single-part namespaces (`REQUIRES_SINGLE_PART_NAMESPACE`).
- `core/writer.py`: `ensure_schema_exists` now also runs `CREATE SCHEMA IF NOT EXISTS` on Databricks (was no-op in non-local mode, causing sandbox schema creation to silently fail).
- `core/core.py`: `process_schema` now normalizes string filters (`"col:op:val"`) at runtime, allowing raw `yaml.safe_load()` dicts to be passed directly without going through `parse_schema`.
- `backends/spark.py`: `check_catalog_access` now runs the Spark SQL check in a thread with a 30s timeout, preventing `SkiferEngine()` init from blocking indefinitely when a Databricks cluster is slow to respond.
- `core/core.py`: `process_schema` now handles compact list form `[alias, key]` for `table_from`/`table_to` in join definitions at runtime (bypasses `parse_schema` normalization).
- `core/core.py`: `_ensure_schema_exists` now prepends the catalog (`self.db`) so target schemas are created in the correct Unity Catalog catalog on Databricks.
- `core/core.py`: `run_process_and_split` and `run_union_sources_to_table` now raise `NotImplementedError` immediately when the schema contains a JDBC sink (`sink: {type: postgres/jdbc}`), preventing silent Delta fallback writes.
- `core/config.py` now rejects empty or malformed top-level YAML configs with a clear error.
- `core/rule_analyzer.py` now treats syntax errors as source-unavailable and keeps unavailable rules ordered conservatively.
- `backends/bigquery.py`, `backends/snowpark.py`, and `backends/sql_base.py` fix schema listing, DDL execution, and clone-table protocol gaps.
- `observability/` now uses UTC-aware timestamps, hydrates volume variation checks from history, supports dict-form `select_final`, and creates HTML report directories automatically.
- `cli.py` exits non-zero when invoked without a subcommand.

## [1.0.0-beta.1] - 2026-05-05

### Added — Hub agentique (piste 4)

**`agentic/hub.py`** — `AgenticHub`
- Routeur unique pour toutes les interactions agentiques
- Routage déterministe par mots-clés (sans LLM) : lineage / dictionary / quality / builder / genbi
- Fallback LLM optionnel (classification d'intent en 1 appel)
- Pré-résolution des alias utilisateur via `UserProfile`
- Tous les agents sont optionnels — réponse `mode="error"` si agent non configuré

**`agentic/history.py`** — Extension `SessionHistory`
- `session_id` (uuid4), `ttl_days`, `is_expired`
- `load_or_create(scope_id)` — charge/crée depuis `~/.skifer_sessions/`
- `save(scope_id)` — persiste dans `~/.skifer_sessions/<scope_id>.json`
- `purge_expired(scope_id)` — supprime les sessions expirées
- Rétrocompatibilité `to_json` / `from_json` conservée

**`agentic/user_profile.py`** — `UserProfile`
- Alias utilisateur normalisés (insensible casse + accents)
- `resolve_alias(term)`, `add_alias(term, canonical)`, `reject_suggestion(term)`
- Persistance dans `~/.skifer_profile.yaml`
- Intégré dans `AgenticHub.ask()` pour pré-résolution avant routage

**`cli.py`** — commande `skifer hub`
- REPL conversationnel terminal avec `rich`
- Choix de session (nouvelle / reprendre)
- Commandes spéciales : `exit`, `quit`, `help`, `history`, `export pdf`
- `pyproject.toml` : déclaration `[project.scripts]` → `skifer = "skifer.cli:main"`

**Tests**
- `tests/test_hub.py` — 15 tests (routage déterministe, agent unavailable, kwargs forwarding)
- `tests/test_history.py` — 9 nouveaux tests Phase B (TTL, persistance, purge, compat)
- `tests/test_user_profile.py` — 13 tests (alias, normalisation, persistance, intégration hub)
- `tests/test_cli.py` — 4 smoke tests CLI

### Added — LineageAgent : agent conversationnel de lignage colonne-niveau

Nouveau composant `LineageAgent` dans la couche agentic — expose `LineageTracker`,
`DataDictionary` et `LineageRenderer` sous une API conversationnelle cohérente avec `GenBIAgent`
et `BuilderAgent`. Aucun Spark ni LLM requis pour les fonctionnalités cœur.

**`agentic/lineage_agent.py`** — `LineageAgent`
- `trace(table, column)` — traversée upstream : d'où vient ce champ ?
- `impact(table, column)` — traversée downstream : quelles colonnes dépendent de ce champ ?
- `render(format)` — rendu du graphe complet (mermaid / html / json)
- `lookup(table, column)` — lookup `DataDictionary` avec suggestions Levenshtein si non trouvé
- `ask(question)` — routing NL déterministe (mots-clés, sans LLM) + fallback LLM optionnel
- `load_schema(schema_dict, schema_type)` — rechargement dynamique (core ou semantic)
- `narrative=True` dans `trace()` / `impact()` — explication en prose via LLM (optionnel)
- `history=True` — log des interactions dans `SessionHistory`

**`agentic/models.py`** — `LineageResponse`

**`agentic/__init__.py`** — exports `LineageAgent`, `LineageResponse`

**`tests/test_lineage_agent.py`** — 32 tests

---

### Added — QualityAgent : agent conversationnel de data quality

Nouveau composant `QualityAgent` dans la couche agentic — expose `DataMonitor`,
`ContractExtractor`, `HistoryStore`, `MonitorReporter` et `AlertDispatcher` sous une API
conversationnelle cohérente avec `GenBIAgent` et `BuilderAgent`. Un backend est requis pour
exécuter les checks SQL ; LLM optionnel pour la narration et le parsing NL.

**`agentic/quality_agent.py`** — `QualityAgent`
- `check(fqn, contracts, schema_dict)` — exécute les checks, stocke en historique, dispatche les alertes
- `get_history(fqn, n)` — récupère les n derniers `MonitorReport` depuis le `HistoryStore`
- `report(fqn, format)` — rendu du dernier report (text / json) via `MonitorReporter`
- `ask(question)` — routing NL déterministe (mots-clés, sans LLM) + fallback LLM optionnel
- `schema_dict` au constructeur : schéma par défaut utilisé par `ask()` pour dériver les contracts
- `narrative=True` dans `check()` : résumé en prose via LLM (optionnel)
- `session_history=True` : log des interactions dans `SessionHistory`
- `alert_config` : dispatch best-effort (webhook / Slack / email) après chaque check

**`agentic/models.py`** — `QualityResponse`

**`agentic/__init__.py`** — exports `QualityAgent`, `QualityResponse`

**`tests/test_quality_agent.py`** — 31 tests

---

### Added — DictionaryAgent : agent conversationnel de data dictionary

Nouveau composant `DictionaryAgent` dans la couche agentic — expose `DataDictionary` et
`GlossaryReader` sous une API conversationnelle cohérente avec `LineageAgent`, `QualityAgent`
et `GenBIAgent`. Aucun Spark ni LLM requis pour les fonctionnalités cœur.

**`agentic/dictionary_agent.py`** — `DictionaryAgent`
- `lookup(table, column)` — recherche d'un FieldEntry avec suggestions Levenshtein si non trouvé
- `list_fields(table)` — liste de tous les champs, optionnellement filtrée par table
- `export(format)` — export du dictionnaire complet en text ou JSON
- `enrich(glossary_path)` — enrichissement des descriptions via `GlossaryReader` (JSON/YAML/TXT/PDF/PPTX)
- `load_schema(schema_dict, schema_type)` — rechargement dynamique (core ou semantic)
- `ask(question)` — routing NL déterministe (mots-clés, sans accents) + fallback LLM optionnel
- `narrative=True` dans `lookup()` : explication en prose via LLM (optionnel)
- `session_history=True` : log des interactions dans `SessionHistory`

**`agentic/models.py`** — `DictionaryResponse`

**`agentic/__init__.py`** — exports `DictionaryAgent`, `DictionaryResponse`

**`tests/test_dictionary_agent.py`** — 34 tests

---

### Added — BuilderAgent : génération de YAML de pipeline ETL

Nouveau composant `BuilderAgent` dans la couche agentic — permet de créer des YAML de pipeline
`SkiferEngine`-ready (tables, joins, filtres, business_rules, select_final) via un wizard
pas-à-pas ou en langage naturel (LLM), avec validation catalog garantie.

**`core/catalog_inspector.py`** — `CatalogInspector` + `CatalogError`
- `list_tables(schema)` / `list_columns(fqn)` — découverte catalog depuis n'importe quel backend
- `validate_table(fqn)` — lève `CatalogError` si la table n'existe pas (+ liste disponible)
- `validate_columns(fqn, cols)` — lève `CatalogError` avec top-3 suggestions Levenshtein
- `fqn(schema, table)` — construit le FQN correct selon catalog présent ou non

**Backend Protocol** — nouvelles méthodes (best-effort)
- `list_tables(schema, catalog)` — `SHOW TABLES IN` (Spark), `INFORMATION_SCHEMA.TABLES` (SQL), `SHOW TABLES IN SCHEMA` (Snowflake), `INFORMATION_SCHEMA.TABLES` (BigQuery)
- `list_columns(fqn)` — `SHOW COLUMNS IN` (Spark), `INFORMATION_SCHEMA.COLUMNS` (SQL/BigQuery), `SHOW COLUMNS IN TABLE` (Snowflake)
- Implémenté dans : `SparkBackend`, `SQLBackend` (base BigQuery), `BigQueryBackend`, `SnowparkBackend`, `FakeBackend`

**`agentic/builder_agent.py`** — `BuilderAgent`
- Mode `wizard()` : assistant pas-à-pas interactif (6 étapes, validation en temps réel, sans LLM)
- Mode `ask(description)` : pipeline 2 étapes LLM → JSON structuré → validation catalog → YAML
- `export_orchestration(yaml_paths, format)` : délègue à `OrchestratorExporter`
- `_validate_etl_struct(etl)` : valide tables et colonnes, retourne une question de clarification si nécessaire

**`agentic/orchestrator.py`** — `OrchestratorExporter`
- Génère 3 niveaux d'artefacts d'orchestration :
  - Airflow DAG Python (universel — spark/snowflake/bigquery)
  - Databricks Asset Bundle YAML (natif Spark — format `databricks`)
  - Python script fallback (toujours généré — aucune dépendance)
- Auto-détection du format selon le backend (`auto`)

**`agentic/models.py`** — nouveaux dataclasses
- `BuilderResponse` — résultat structuré de `BuilderAgent.ask()`
- `OrchestratorExportResult` — résultat de `OrchestratorExporter.export()`

**`__init__.py`** — nouveaux exports publics : `BuilderAgent`, `CatalogInspector`, `CatalogError`

### Fixed — review post-génération
- `builder_agent.py` : suppression du double import `models` + fusion sur une ligne
- `builder_agent.py` : bug `joins: list[dict] = {}` (dict au lieu de list) corrigé en `[]`
- `builder_agent.py` : `dev_limit` retourne `None` si l'user ne saisit rien (au lieu de forcer 10000)
- `builder_agent.py` : `_save_yaml()` appelle désormais `parse_schema()` avant écriture — garantit que le YAML est sémantiquement valide pour `SkiferEngine`
- `builder_agent.py` : prompt `_STEP_A_SYSTEM` clarifie que `select_final[].source` doit être un nom de colonne nu (sans préfixe d'alias comme `o.order_id`)
- `builder_agent.py` : `_build_schema_dict()` strip défensif du préfixe d'alias dans `select_final.source` (`o.order_id` → `order_id`)
- `example/demo_builder_agent.ipynb` : `MockCore` initialise désormais `self._backend = SparkBackend(...)` — corrige `AttributeError: 'NoneType' object has no attribute 'join'` lors de l'exécution d'un pipeline avec jointure

## [0.11.0] - 2026-04-28

### Added — Data Observability

Nouveau module `observability/` — data quality checks dérivés automatiquement des YAML schemas existants.
Le YAML est le contrat : aucune configuration supplémentaire requise pour les checks de base.

**`observability/checks.py`** — 8 types de DataContract
- `NullCheck` — absence de valeurs NULL dans une colonne (`severity: critical`)
- `UniqueCheck` — unicité d'un ensemble de colonnes (`severity: critical`)
- `TypeCheck` — type SQL d'une colonne via `DESCRIBE` (`severity: warning`)
- `FilterInvariantCheck` — l'invariant de filtre tient sur la table cible (`severity: warning`) — 12 opérateurs
- `FreshnessCheck` — fraîcheur d'une colonne timestamp (formats: `2h`, `30m`, `1d`, `3600s`)
- `VolumeCheck` — nombre de lignes dans les bornes `[min_rows, max_rows]`
- `VolumeVariationCheck` — variation de volume ≤ threshold vs run précédent (skip si no history)
- `SchemaDriftCheck` — colonnes ajoutées/supprimées vs colonnes déclarées dans `select_final`
- `CustomSqlCheck` — SQL personnalisé comparé à une valeur `expect` scalaire
- `DataQualityError` — exception levée sur échec critique (`raise_on_critical=True`)
- `CheckResult` — dataclass résultat : `passed`, `actual_value`, `expected_value`, `message`, `severity`, `timestamp`

**`observability/contracts.py`** — `ContractExtractor`
- Dérive automatiquement les DataContracts depuis un schema YAML normalisé (output de `parse_schema`)
- Mapping automatique (Phase 1) : `quality_checks.drop_nulls_in` → `NullCheck`, `drop_duplicates_on` → `UniqueCheck`, `filter[]` → `FilterInvariantCheck`, `select_final[cast:type]` → `TypeCheck`
- Section optionnelle `observability:` dans le YAML (Phase 2) : `freshness` → `FreshnessCheck`, `volume` → `VolumeCheck` + `VolumeVariationCheck`, `schema_drift.enabled: true` → `SchemaDriftCheck`, `custom_checks[]` → `CustomSqlCheck`

**`observability/monitor.py`** — `DataMonitor` + `MonitorReport`
- `DataMonitor(backend, history_store=None)` — accepte tout objet avec une méthode `sql(query)`
- `check_table(fqn, contracts, raise_on_critical=False)` — exécute les checks, retourne `MonitorReport`
- `check_from_schema(fqn, schema_dict, raise_on_critical=False)` — raccourci YAML → contracts → checks
- `MonitorReport.has_critical_failures()`, `.failures()`, `.summary()` (status: PASS / WARN / CRITICAL)
- Intégration `history_store` best-effort (pas de raise si le store échoue)

**`observability/history.py`** — persistence
- `HistoryStore` Protocol (`runtime_checkable`) — `store()`, `get_last_n()`, `get_latest()`
- `SqliteHistoryStore` — SQLite local (développement/tests), support `:memory:`
- `DeltaHistoryStore` — Delta table production Databricks (`_observability.check_history`)
- `.skifer_observability.db` ajouté au `.gitignore`

**`observability/reporter.py`** — `MonitorReporter`
- `to_json(report)` — JSON pretty-print avec `results` + `summary`
- `to_text(report)` — rapport terminal avec icônes ✅ 🚨 ⚠️
- `to_html(report, output_path)` — page HTML standalone, tableau coloré par sévérité

**`observability/alerts.py`** — `AlertDispatcher`
- `dispatch(report, config)` → liste des canaux notifiés
- Canaux : `webhook_url` (HTTP POST JSON), `slack_webhook` (Incoming Webhook), `email` (SMTP + starttls)
- `min_severity` : filtre les failures sous le seuil (défaut : `"warning"`)
- Best-effort sur tous les canaux — pas de raise en cas d'échec d'envoi

**`core/core.py`** — intégration pipeline
- `SkiferEngine.__init__` accepte `monitor: DataMonitor | None = None`
- Après `_write_dataframe()` dans `run_process_to_table()` : exécute les checks automatiquement si monitor configuré
- `DataQualityError` se propage depuis `run_process_to_table()` sur échec critique

**`observability/__init__.py`** — exports publics de tous les types ci-dessus

**Tests** — 75 tests dans `tests/test_observability.py` (aucun Spark requis)
- `TestContractExtractor` (7), `TestNullCheck` (3), `TestUniqueCheck` (3), `TestTypeCheck` (3), `TestFilterInvariantCheck` (4)
- `TestDataMonitor` (8), `TestFreshnessCheck` (4), `TestVolumeCheck` (4), `TestVolumeVariationCheck` (3), `TestSchemaDriftCheck` (3), `TestCustomSqlCheck` (3)
- `TestContractExtractorPhase2` (6), `TestSqliteHistoryStore` (7), `TestEngineMonitorIntegration` (4)
- `TestMonitorReporter` (6), `TestAlertDispatcher` (7)

**Notebook** — `example/demo_observability.ipynb` — scénario 3 runs (clean → régression → corrigé), historique SQLite, export JSON/HTML, impact lineage downstream

## [0.10.0]

### Added — Lineage Tracker & Data Dictionary

**`lineage/tracker.py`** — new module
- `LineageEdge` dataclass: directed column-level edge (`source_table`, `source_column`, `target_table`, `target_column`, `transformations`, `edge_type`)
- `LineageGraph` class: adjacency-list DAG with `add_edge()`, `merge()`, `upstream()`, `downstream()`, `tables()`, `to_dict()`
- `LineageTracker.from_schema(schema_dict, target_name)` — static lineage from a core YAML schema: extracts edges from `select_final`, `add_columns`, `join`, and `business_rules` (via `RuleAnalyzer` AST introspection)
- `LineageTracker.from_semantic_model(model_dict)` — static lineage from a semantic YAML model: extracts edges from `dimensions` and `metrics` SQL expressions (best-effort regex identifier extraction)
- No external dependencies (no networkx), no Spark execution required

**`lineage/renderer.py`** — new module
- `LineageRenderer.to_mermaid(graph, direction)` — Mermaid flowchart string with typed edge styles (select `-->`, join `-.->`, rule `-->`, metric `==>`)
- `LineageRenderer.to_json(graph)` — JSON-serialisable dict (edges, tables, summary)
- `LineageRenderer.to_html(graph)` — standalone HTML page embedding Mermaid.js

**`lineage/dictionary.py`** — new module
- `FieldEntry` dataclass: per-column metadata (`name`, `table`, `description`, `source_fields`, `transformations`)
- `DataDictionary(graph)`: built from `LineageGraph`; `get(table, column)`, `list_fields(table)`, `to_dict()`, `print_report()`
- `DataDictionary.enrich_from_glossary(path)`: fuzzy-matches column names against glossary terms via `difflib.get_close_matches` (cutoff 0.8); reads any format supported by `GlossaryReader`

**`core/core.py`** — new method on `SkiferEngine`
- `build_lineage(schema_dict, semantic_models=None, target_name=None)` — builds and optionally merges a `LineageGraph` from core schema + semantic models; returns the graph for programmatic use

**`__init__.py`** — public exports
- `LineageTracker`, `LineageGraph`, `LineageEdge`, `DataDictionary`, `LineageRenderer` added to top-level package

**Tests** — 91 unit and integration tests (pure Python, no Spark):
- `tests/test_lineage_tracker.py` — 50 tests (LineageEdge, LineageGraph, helpers, from_schema, business_rules, from_semantic_model)
- `tests/test_lineage_renderer.py` — 22 tests (Mermaid, JSON, HTML)
- `tests/test_lineage_dictionary.py` — 19 tests (construction, lookup, list_fields, glossary enrichment)
- `tests/test_engine_fake_backend.py` — 5 integration tests for `build_lineage()`

---

## [0.9.1] - 2026-04-24 - BETA

### Added — Rule Optimizer

**`core/rule_analyzer.py`** — new module
- `RuleProfile` dataclass: captures per-rule static analysis (`output_columns`, `input_columns`, `raw_expressions`, `source_available`)
- `RuleWarning` dataclass: represents a detected redundancy (`OVERWRITE`, `SHARED_READ`, `DUPLICATE_EXPR`)
- `RuleAnalyzer` class:
  - `analyze_rule(func, name)` — best-effort AST analysis via `inspect.getsource()` + `ast.parse()`; detects `withColumn`/`with_column` (outputs) and `F.col`/`col`/`df["col"]` (inputs)
  - `analyze_rules(rule_names)` — analyzes a list of registered rule names via `RuleRegistry`
  - `detect_warnings(profiles, shared_read_threshold=2)` — flags OVERWRITE (same column written by multiple rules), SHARED_READ (same column read by N+ rules), DUPLICATE_EXPR (identical expression in multiple rules)
  - `print_report(profiles, warnings)` — human-readable stdout report

**`core/core.py`** — new method on `SkiferEngine`
- `explain_rules(schema_dict, shared_read_threshold=2)` — dry-run rule analysis; prints report and returns `(profiles, warnings)` for programmatic use

**`__init__.py`** — `RuleAnalyzer` exported from top-level package

**Tests** — 27 unit tests (`test_rule_analyzer.py`, pure Python, no Spark) + 4 integration tests (`test_engine_fake_backend.py`)

## [0.9.0] - 2026-04-21 - BETA

### Breaking (v0.9) — Semantic / Agentic : simplification API

**`semantic/builder.py`** — Option C : suppression de `model_name` + `split_value`
- `build(model_name, split_value, ...)` → `build(model_key, ...)` — un seul identifiant
- Structure de fichiers : `semantic_models/<model_key>.yaml` (plate) au lieu de `<model_name>/<split_value>.yaml`
- `_build_catalog_entry()` simplifié : plus de paramètre `split_value` ni `model_name`
- Le champ `file` dans le catalogue reflète la structure plate : `"kpi_orders_erp.yaml"`

**`core/core.py`** — Option B : factory method `get_agent()`
- Nouvelle méthode `SkiferEngine.get_agent(llm_provider=None, models_dir=..., history=False, session_title=...)`
- Instancie `SemanticEngine` + `GenBIAgent` en un seul appel
- Si `llm_provider=None`, auto-détecte depuis les variables d'environnement
- Usage : `agent = engine.get_agent()` puis `resp = agent.ask("...")`

**`agentic/agent.py`** — correction de bug
- `_execute_query()` utilisait `self.semantic.spark.sql(...)` (attribut supprimé)
- Corrigé en `self.semantic.core._get_backend().execute_sql(...)` — agnostique plateforme

**Tests**
- `test_semantic_builder.py` : mis à jour pour `model_key` + structure plate + nouveau test `test_build_flat_file_no_subdirectory`
- `test_semantic_engine_catalog.py` : fixture mise à jour vers structure plate (`kpi_orders_erp.yaml`), ajout de deux tests `get_agent`

### Breaking (v0.9) — pyproject.toml et core

**`pyproject.toml`**
- Version bumped `0.7` → `0.9.0`
- `pyspark>=3.3.0` et `delta-spark>=2.0.0` déplacés de `dependencies` vers `[spark]` (optionnel)
- Ajout du groupe `[snowflake]` : `snowflake-snowpark-python>=1.0.0`
- Ajout du groupe `[bigquery]` : `google-cloud-bigquery>=3.0.0`, `google-cloud-bigquery-storage>=2.0.0`
- `requires-python` passé de `>=3.8` à `>=3.9`
- `description` et `classifiers` mis à jour (multi-platform, Production/Stable)
- Installation : `pip install skifer[spark]` / `[snowflake]` / `[bigquery]`

**`core/core.py`**
- Suppression de la méthode `_write_dataframe` dupliquée (deux définitions identiques, la seconde écrasait la première)

### Breaking (v1.0) — Core fully platform-agnostic, no backward compatibility

**`core/core.py`**
- Suppression des imports Spark au niveau module : `from pyspark.sql import functions as F`, `from pyspark.sql import Window` (imports morts)
- Import `get_spark_session` (spark_factory) déplacé en lazy à l'intérieur du bloc Spark de `__init__`
- Import `DBUtils` déplacé en lazy avec try/except à l'intérieur du bloc Spark de `__init__` ; `self.dbutils = None` pour les backends non-Spark
- Suppression du bloc de ré-exports backward-compat (`_apply_operation`, `_build_filter_expression`, `_get_workspace_client_fn`, `_write_dataframe_fn`, etc.) — ces symboles ne sont plus accessibles via `skifer.core.core`

**`tests/test_core.py`**
- Import de `_apply_operation` / `_build_filter_expression` déplacé vers `skifer.core.operations` (source canonique)
- Suppression des deux `mocker.patch('skifer.core.core.DBUtils')` devenus invalides (DBUtils n'est plus un attribut module-level)

### Fixed
- `test_core_env_detection.py` : mis à jour pour tester `_check_catalog_access` via backend mock (suppression des tests Spark SQL directs obsolètes suite à la Phase 3)
- `test_core_join.py` : `_make_engine()` injecte désormais un `SparkBackend` pour que `process_schema` fonctionne
- `test_core_username.py` : `_make_engine()` injecte un backend mock ; les tests `test_returns_username_from_spark_sql` remplacés par `test_returns_username_from_backend`
- `test_engine_with_backend.py` : suppression du test `test_engine_get_backend_lazy_creation` (plus de création lazy sans spark) ; remplacement par deux tests clairs
- `test_loaders.py` : suppression des anciens tests orphelins accolés en double (résidu de migration Phase 4)
- `test_sandbox.py` : suppression des anciens tests `test_clone_table_*` orphelins en double (résidu de migration Phase 3.5)

### Added — Multi-plateforme : nettoyage des derniers couplages Spark + core agnostique

**Tâche 3 — `ConfigurationManager` backend-aware**
- `src/skifer/core/config.py` : `ConfigurationManager.__init__` accepte `backend=None`. `_detect_environment` délègue à `backend.check_catalog_access()` quand disponible ; `spark.sql()` conservé en fallback.

**Tâche 4 — `self.spark` résiduel supprimé de `core.py`**
- `_check_catalog_access` : délègue à `self._get_backend().check_catalog_access(catalog)` — le backend encapsule déjà les deux stratégies (Spark SQL + SDK REST).
- `_get_clean_username` Strategy 1 : délègue à `backend.get_current_user()` ; fallback `self.spark.sql` conservé uniquement pour les engines créés via `object.__new__` sans backend.
- `describe_schema` : `SandboxResolver` instancié avec le backend injecté.

**Tâche 5 — `self.spark` mort supprimé de `semantic.py`**
- Suppression de `self.spark = core_engine.spark` — toutes les requêtes SQL transitent par `self.core._get_backend().execute_sql()`.

**Finalisation — core 100 % agnostique sur le chemin d'exécution**
- `src/skifer/core/loaders.py` : `load_generic_explode_union` — cas edge "aucune branche" utilise `backend.limit(df_source, 0)` au lieu de `spark.createDataFrame([], ...)` quand un backend est disponible.

**Résumé de l'état post-migration**
- Le chemin d'exécution complet (`process_schema`, `run_process_to_table`, `run_process_and_split`, `run_union_sources_to_table`) est 100 % agnostique — zéro appel Spark direct.
- Les `self.spark` restants dans `core.py` sont **by design** : initialisation session (bloc legacy SparkBackend), patches gRPC Connect v2, et fallbacks de compatibilité pour engines instanciés via `object.__new__`.
- 509 tests passent, notebook `demo_agent.ipynb` exécuté sans erreur (38 cellules).



**`clone_table` dans le Backend Protocol (best-effort)**
- `src/skifer/core/backend.py` : méthode `clone_table(src_catalog, src_schema, src_table, tgt_catalog, tgt_schema, tgt_table)` ajoutée au Protocol (niveau best-effort — utilisée par le Sandbox).
- `src/skifer/backends/spark.py` : `SparkBackend.clone_table` — SHALLOW CLONE natif sur Databricks, CTAS en fallback local ou si SHALLOW CLONE échoue.
- `src/skifer/backends/snowpark.py` : `SnowparkBackend.clone_table` — `CREATE TABLE ... CLONE` (zero-copy natif Snowflake), fallback CTAS si échec.
- `src/skifer/backends/bigquery.py` : `BigQueryBackend.clone_table` — `CREATE TABLE ... AS SELECT *` (best-effort, BigQuery sans clone natif), erreur silencieuse avec log.
- `tests/fakes/fake_backend.py` : `FakeBackend.clone_table` — no-op pour les tests de découplage.

**SandboxResolver délègue au backend**
- `src/skifer/core/sandbox.py` : `schema_exists`, `table_exists`, `create_schema` et `clone_table` délèguent au `backend` quand il est présent — supprime les appels SQL Spark-spécifiques (`SHOW TABLES IN`, backticks, `SHALLOW CLONE`) du resolver.
- Tests de non-régression : `test_backend_protocol.py`, `test_backend_spark.py`, `test_backend_snowpark.py`, `test_backend_bigquery.py`, `test_backend_sql_base.py`, `test_sandbox.py` mis à jour.



**Phase 0 — Extraction des modules internes**
- `src/skifer/core/operations.py` : `_apply_operation` et `_build_filter_expression` extraits de `core.py` — disponibles comme fonctions standalone réutilisables par tous les backends.
- `src/skifer/core/environment.py` : helpers de détection d'environnement Databricks extraits de `SkiferEngine` (`get_workspace_client`, `patch_connect_debugging`, `patch_connect_user_context`, `is_running_as_job`, `get_clean_username`).
- `src/skifer/core/writer.py` : helpers d'écriture Delta extraits (`write_dataframe`, `write_dataframe_local`, `drop_table_if_exists`, `ensure_schema_exists`).

**Phase 1 — Backend Protocol**
- `src/skifer/core/backend.py` : `Backend` — Protocol `@runtime_checkable` définissant le contrat plateforme complet (lecture, écriture, colonnes, filtres, joins, window, optimize, etc.).

**Phase 2 — SparkBackend**
- `src/skifer/backends/__init__.py` + `backends/spark.py` : `SparkBackend` — implémentation concrète du Protocol pour PySpark/Databricks. Encapsule toutes les opérations Spark. Déclare ses `capabilities` (optimize, zorder, shallow_clone, cache, window).

**Phase 3 — Branchement de l'engine**
- `SkiferEngine.__init__` accepte désormais un paramètre `backend=` optionnel (Backend Protocol). Si absent, un `SparkBackend` est créé automatiquement — **compatibilité ascendante totale**.
- `SkiferEngine._get_backend()` : lazy-initialization du backend (gère les tests qui instancient via `object.__new__`).
- Toutes les méthodes internes (`process_schema`, `run_process_to_table`, `run_process_and_split`, `run_union_sources_to_table`, `optimize_table`) délèguent au backend via `self._get_backend()` — plus aucun appel direct à `self.spark.*` ou `F.*` dans le core.

**Phase 3.3 — `get_select_expressions` migré vers le backend**
- `get_select_expressions()` délègue désormais toutes les opérations colonnes (`col`, `lit`, `when`, `otherwise`, `apply_operation`) au backend via `self._get_backend()`. Plus aucun import `F.*` dans la logique métier.

**Phase 3.5 — SandboxResolver backend-aware**
- `SandboxResolver.__init__` accepte un paramètre `backend=` optionnel. Toutes les opérations SQL (`schema_exists`, `table_exists`, `create_schema`, `clone_table`) passent par `self._sql()` qui délègue au backend si disponible, ou à `spark.sql()` en fallback (compatibilité ascendante).

**Phase 3.6 — SemanticEngine backend-aware**
- `SemanticEngine.query()` et `create_view()` utilisent `self.core._get_backend().execute_sql()` au lieu de `self.spark.sql()`.

**Phase 3.7 — ConfigurationManager backend-aware**
- `ConfigurationManager._detect_environment()` utilise `backend.check_catalog_access()` si un backend est attaché, sinon `spark.sql()` en fallback.

**Phase 4 — Loaders backend-aware**
- `load_and_union_tables` et `load_generic_explode_union` acceptent `**kwargs` et extraient `backend=` si présent. Utilisent `backend.read_table()` et `backend.union_by_name()` quand disponibles ; `spark.table()` sinon (compatibilité totale).
- L'engine injecte désormais `backend=self._get_backend()` dans chaque appel de loader — les loaders utilisateur ignorent ce kwarg via `**kwargs`.
- `tests/test_loaders.py` : 3 nouveaux tests backend-aware.


- `tests/fakes/fake_backend.py` : `FakeBackend` — backend Python pur (listes de dicts) pour tester `SkiferEngine` sans PySpark. Implémente le Protocol complet.
- `tests/fakes/fake_backend.py` : `FakeDataFrame`, `FakeColumn`, `FakeCondition` — abstractions DataFrame légères.
- `tests/test_engine_fake_backend.py` : 16 tests prouvant le découplage réel (zéro import PySpark dans les tests de logique métier).
- `tests/test_engine_with_backend.py` : tests d'intégration Engine + backend injecté.
- `tests/test_backend_protocol.py` : tests de conformité du Protocol.
- `tests/test_backend_spark.py` : tests unitaires SparkBackend (27 cas).

**Phase 6 — SnowparkBackend (Snowflake)**
- `src/skifer/backends/snowpark.py` : `SnowparkBackend` — implémentation concrète du Protocol pour Snowflake/Snowpark. Import lazy (ne casse pas les projets sans `snowflake-snowpark-python`). Différences clés vs SparkBackend :
  - `df.with_column()` (snake_case) au lieu de `df.withColumn()`
  - `df.union_by_name(allow_missing_columns=True)` au lieu de `df.unionByName()`
  - `df.cache_result()` au lieu de `df.cache()`
  - `df.count() == 0` pour `is_empty()` (pas de `isEmpty()` en Snowpark)
  - FQN `"db"."schema"."table"` (double-guillemets) au lieu de backticks
  - `optimize_table` : best-effort via `ALTER TABLE ... CLUSTER BY` (Automatic Clustering Snowflake)
  - `apply_operation` / `build_filter_expression` : logique identique à PySpark mais avec `snowflake.snowpark.functions` et double-guillemets sur les identifiants
  - `expr()` : essaie `SF.expr()` puis `SF.sql_expr()` en fallback (compatibilité multi-versions Snowpark)
  - Capabilities : `clustering`, `zero_copy_clone`, `cache_result`, `window`
- `tests/test_backend_snowpark.py` : 56 tests unitaires, session Snowpark entièrement mockée (aucune connexion Snowflake requise).

**Phase 7 — SQLBackend (base class) + BigQueryBackend**
- `src/skifer/backends/sql_base.py` : infrastructure SQL complète :
  - `SQLColumn` — fragment SQL avec opérateurs Python (`==`, `!=`, `>`, `~`, `.alias()`, `.cast()`, `.isin()`, `.like()`, etc.)
  - `SQLCondition` — condition booléenne SQL avec `&`, `|`, `~`
  - `SQLWhenExpr` — expression `CASE WHEN … END` chaînable (`.when()`, `.otherwise()`)
  - `SQLQuery` — lazy query builder immutable (clone pattern). Accumule `filter → join → select → write` sans exécuter de SQL. Les JOINs wrappent les deux côtés en sous-requêtes. `filter` après `with_column` wrappe automatiquement pour rendre les colonnes calculées requêtables (pattern row_number → filter `_rn = 1`).
  - `SQLBackend` — classe abstraite implémentant le Protocol complet via génération SQL. `DataFrame` = `SQLQuery`. SQL matérialisé uniquement à `write_table` / `count`. `drop_duplicates` utilise `QUALIFY ROW_NUMBER()` (BigQuery/Snowflake) ; `drop_nulls` chaîne des `IS NOT NULL`. `row_number_over` génère la window function et délègue le wrapping à `filter`.
- `src/skifer/backends/bigquery.py` : `BigQueryBackend` étendant `SQLBackend`. Import lazy. Spécificités BigQuery :
  - FQN backtick-quoted : `` `project.dataset.table` `` (chemin doté dans un seul backtick)
  - Schémas = Datasets BigQuery ; Catalogues = GCP Projects
  - `ensure_schema_exists` → `client.create_dataset(exists_ok=True)`
  - `drop_table` → `client.delete_table(not_found_ok=True)`
  - `optimize_table` : best-effort — recrée la table avec `CLUSTER BY` ; sans clés → no-op
  - `get_current_user` : service account email > `SESSION_USER()`
  - Capabilities : `qualify`, `window`, `clustering`, `select_except`
- `tests/test_backend_sql_base.py` : 110 tests purs Python (SQLColumn, SQLCondition, SQLWhenExpr, SQLQuery, SQLBackend — aucune dépendance externe)
- `tests/test_backend_bigquery.py` : 30 tests, client BigQuery entièrement mocké (aucune connexion GCP requise)

## [0.8.0] - 2026-04-21

### Fixed
- **Agentic / GenBIAgent**: `_format_kpi` no longer swallows all exceptions silently. Only `IndexError`/`KeyError` (empty result or missing column) are caught and return `kpi_value=None`; Spark exceptions (e.g. unknown table) now propagate to `_execute_query` and surface as an error response.
- **Demo notebook**: cell 41 now guards against `kpi_value=None` — displays raw data via `.show()` when the scalar value cannot be extracted, instead of raising `TypeError`.

### Added
- **Core / Governance**: `allow_raw_sql` per-environment flag in `config.yaml`. When set to `false`, the `sql:` filter operator and the `expr:` select operation both raise a `ValueError` at schema processing time. Default is `true` — no breaking change. Recommended to set `allow_raw_sql: false` on `PROD` environments.
- **Core / Refactoring**: `SkiferEngine._get_workspace_client()` — centralized cached helper for Databricks SDK access. Replaces four identical `WorkspaceClient(host, token)` instantiations in `_patch_connect_user_context`, `_check_catalog_access`, `_get_clean_username`, and `_drop_table_if_exists`. Credentials are read once; the result is cached for the engine instance lifetime.

### Changed
- **Core / Operators**: Canonical English names for all filter operators and `when:` conditions. Old SQL abbreviations (`eq`, `gte`, `notlike`, etc.) kept as aliases — fully backward compatible.

### Added
- **Core / Operators**: New filter operators: `starts_with`, `ends_with`, `not_contains` (canonical), `not_like` (canonical).
- **Core / Operations**: New `select_final` operations: `lower`, `round:N`, `abs`, `length`, `to_date:fmt`, `nvl:val`.
- **Core / Operations**: Unknown operation now logs a warning instead of silently passing the column through.
- **Registry**: `RuleRegistry.list_loaders()` method for API symmetry with `list_rules()`.
- **Core**: `run_union_sources_to_table` now accepts `dedup_after_union=True` parameter (default: True, existing behavior). Set to False to keep all rows after union. Dedup outcome is now logged explicitly.
- **Core**: `quality_checks` block at table level in schema dict. Supports `drop_nulls_in: [cols]` (`df.dropna`) and `drop_duplicates_on: [cols]` (`df.dropDuplicates`). Applied after `preprocess.qualify`, before joins.
- **Core**: `force_env` parameter on `SkiferEngine.__init__` to bypass auto-detection and force a specific environment (e.g. `force_env="LOCAL"`). Raises `ValueError` if env not in config.
- **Core**: `dev_limit` option at schema or table level. Applies `df.limit(N)` in non-prod interactive mode only — silently ignored in job/prod runs.
- **Schema Loader**: `load_schema(path, params=None)` — loads a pipeline schema from a YAML file. Searches upward from cwd. Supports `{{ key }}` parameter injection.
- **Schema Loader**: `parse_schema(yaml_str, params=None)` — loads a pipeline schema from an inline YAML string. Same normalization and parameter injection as `load_schema`.
- **Schema Loader**: Both functions normalize compact syntax: filter strings (`"col:op:val"`), compact joins (`[alias, key]`), 2-element `select_final` rows, `literal:value` shorthand.
- **Core**: `engine.default_params` property returning `{"catalog": ..., "env": ...}` for use with `load_schema`.
- Both `load_schema` and `parse_schema` exported from `skifer` top-level package.
- **Core**: `filter_groups` key at table level — list of filter lists. Conditions within a group are AND-combined; groups are OR-combined. Coexists with existing `filter` key.
- **Core**: `keep_all_columns: true` + `add_columns` — keep all columns from the joined DataFrame and append computed columns. Mutually exclusive with `select_final`.
- **Core**: Multi-condition `when/elseif/else` in `select_final` using dict form with `when`, `then`, `else` keys. Generates chained `F.when(...).when(...).otherwise(...)`.
- **Schema Loader**: `literal:value` shorthand in `select_final` source position — `[literal:ERP, source_system]` creates a constant column without a null source.
- **Core / Sandbox**: Transparent sandbox resolution in `process_schema`. In interactive non-prod mode, source tables are automatically resolved to their sandboxed equivalents (`schema_XXXX.table`). Missing sandbox tables are cloned from the main schema via `SHALLOW CLONE` (Databricks) or `CREATE TABLE AS SELECT` (local).
- **Core / Sandbox**: New `SandboxResolver` class (`core/sandbox.py`) handling schema/table existence checks, schema creation, and table cloning. Isolated for testability.
- **Core / Sandbox**: `sandbox.missing_table: copy | error` option in `config.yaml` (default: `copy`).
- **Core**: User suffix now persisted to `.skifer_user` file next to `config.yaml` on first derivation. Read on subsequent inits for reliability. Add `.skifer_user` to your `.gitignore`.
- **Core**: `engine.describe_schema(schema_dict)` — dry-run summary printed to stdout. Shows sources with sandbox resolution preview, filters, quality checks, joins, business rules, and output columns. No Spark execution.

## [0.7.0] - 2026-04-20

### Added (previous)

- **Local Development Mode** (`spark_factory.py`, `core/core.py`, `core/config.py`): Full offline development without a Databricks cluster. New `spark_factory.get_spark_session()` factory auto-detects the execution context in priority order: (1) active Databricks notebook session, (2) Databricks Connect v2 via `DATABRICKS_HOST / DATABRICKS_TOKEN / DATABRICKS_CLUSTER_ID`, (3) local PySpark `local[*]` with Delta Lake and Apache Derby embedded metastore. No installation beyond `pip install skifer` required for local mode.
- **Adaptive FQN** (`core/core.py` — `_build_fqn`): Table fully-qualified names are now 3-part (`` `catalog`.`schema`.`table` ``) on Databricks and 2-part (`` `schema`.`table` ``) in local mode, where no Unity Catalog is available.
- **Auto schema creation** (`core/core.py` — `_ensure_schema_exists`): In local mode, `CREATE DATABASE IF NOT EXISTS` is called before each write so the target schema is always ready in Derby.
- **Local Delta write** (`core/core.py` — `_write_dataframe_local`): `saveAsTable` is incompatible with PySpark 4.x + Delta 4.x in local mode (`CANNOT_CREATE_DATA_SOURCE_TABLE.EXTERNAL_METADATA_UNSUPPORTED`). Local writes use `df.write.format("delta").mode("overwrite").save(path)` followed by `CREATE TABLE IF NOT EXISTS … USING DELTA LOCATION path`, which is fully supported.
- **OS user fallback** (`core/core.py` — `_get_clean_username`): Added `getpass.getuser()` as a 4th strategy after Spark SQL, Databricks SDK, and DBUtils. Ensures the sandbox suffix is always resolved correctly in local mode.
- **Null-catalog local env** (`core/config.py`, `core/core.py`): Setting `catalog: null` in `config.yaml` marks an environment as local. `_check_catalog_access` short-circuits to `True` immediately (no `SHOW SCHEMAS IN` attempt). `_detect_environment` logs a clear "Local environment selected" message instead of a generic success.
- **`config.yaml` template**: Added `config.yaml` at project root with a `LOCAL` environment (null catalog) and placeholder `DEV / QA / PROD` Databricks environments. `default_env: LOCAL` acts as a safety net when no remote catalog is reachable.
- **Semantic / LLMProvider** (`semantic/llm_provider.py`): Provider-agnostic `LLMProvider` ABC with `get_llm_provider()` factory. Supports OpenAI, Anthropic, and Google Gemini. Auto-detected from env vars (`ANTHROPIC_API_KEY`, `OPENAI_API_KEY`, `GOOGLE_API_KEY`, `LLM_PROVIDER`). Optional deps: `pip install skifer[llm-openai|llm-anthropic|llm-google]`.
- **Semantic / SemanticEngine** (`semantic/semantic.py`): Catalog-first + lazy-loading architecture. Only `semantic_catalog.yaml` is loaded at startup (O(1)); full YAMLs are loaded on-demand and cached. New methods: `list_models(tags, layer, summary)`, `reload_catalog()`, `get_model_summary()`. `query()` and `create_view()` accept a `SemanticQuery` and execute via `spark.sql()`. Target schema resolved from `semantic_views_schema` in `config.yaml` with sandbox suffix. Static `update_catalog()` to maintain `semantic_catalog.yaml`.
- **Semantic / SemanticBuilder** (`semantic/builder.py`): Generates semantic YAML models via LLM from Jupyter notebooks, rule docstrings, and a Business Glossary. Validation loop (max 3 attempts) — on failure, error context is written to `.errors/`. Automatically updates `semantic_catalog.yaml` after each build.
- **Semantic / SemanticValidator** (`semantic/validator.py`): Validates a semantic YAML model structure. Checks required fields, aggregation types, duplicate names, missing SQL. Returns a `ValidationResult` with separate errors and warnings.
- **Semantic / NotebookExtractor + RuleInspector** (`semantic/extractor.py`): `NotebookExtractor` extracts business context from Jupyter notebooks (Markdown + SQL cells). `RuleInspector` extracts docstrings from rule functions in a Python file or direct reference.
- **Semantic / GlossaryReader** (`semantic/glossary.py`): Reads a Business Glossary from JSON, YAML, TXT, PDF (pypdf/pdfminer), or PPTX (python-pptx). Returns content as text injected into LLM prompts.
- **Agentic / QueryResolver + SemanticQuery** (`agentic/resolver.py`): `SemanticQuery` is the LLM/execution boundary object — contains only names from the YAML, never raw SQL. `QueryResolver` (deterministic, zero LLM) validates each name against the YAML and builds the complete SQL. Raises `SemanticQueryError` on unknown names — no hallucinated SQL. Levenshtein suggestions via `difflib`. Supports: `sum`, `count_distinct`, `count`, `avg`, `min`, `max`, `CASE WHEN` filters, model `base_filter`, operators `eq/neq/gt/lt/gte/lte/in/like/is_null/is_not_null`, automatic date ranges on `type: date` dimensions.
- **Agentic / AgentResponse + FormattedResult + ResponseFormat** (`agentic/models.py`): `ResponseFormat` enum (kpi / table / chart / text_analysis). `FormattedResult` with `data` (source-of-truth DataFrame) + format-specific fields. Structured `AgentResponse` with `success` and `needs_clarification` properties.
- **Agentic / SessionHistory + HistoryEntry** (`agentic/history.py`): `HistoryEntry` logs one interaction (timestamp, question, model, serialized result). `SessionHistory` container with `to_pdf()` (delegated to `HistoryExporter`) and `to_json()` / `from_json()`.
- **Agentic / HistoryExporter** (`agentic/exporter.py`): Exports a `SessionHistory` to PDF via `fpdf2`. Structure: cover page + one section per interaction. Format-aware rendering: KPI value, Markdown table, PNG base64 chart (matplotlib), narrative text. Optional dep: `pip install skifer[semantic-pdf]`.
- **Agentic / GenBIAgent** (`agentic/agent.py`): 2-step LLM pipeline — Step A selects the model from the compact catalog (~500 tokens), Step B translates to `SemanticQuery` (structured JSON output). Deterministic `QueryResolver` in between. Clarification loop: ambiguity or unknown name → `AgentResponse(mode="needs_clarification")` with suggestions. Optional multi-turn conversational history. Auto-formatting by `ResponseFormat`. Step D LLM for narrative summaries. Integrated `SessionHistory` — auto-logs every `ask()`.
- **pyproject.toml**: Optional dependency groups `llm-openai`, `llm-anthropic`, `llm-google`, `semantic-pdf`, `semantic-full`.
- **Tests**: `test_llm_provider.py`, `test_resolver.py`, `test_semantic_engine_catalog.py`, `test_validator.py`, `test_history.py`, `test_semantic_builder.py`.

## [0.6.4] - 2026-03-26

### Added
- **Doc**: Initial version of the documentation

## [0.6.3] - 2026-03-25

### Fixed
- **Core**: Root cause fix for `Missing required field 'UserContext'` on all gRPC execution calls (`saveAsTable`, `collect`, DDL commands) when running locally with Databricks Connect v2. The root cause: `SparkConnectClient._user_id` was empty after session creation, so PySpark's `execute_command` never injected `user_context` into gRPC requests — causing the server to reject every execution call. New `_patch_connect_user_context()` method (called at init after `_patch_connect_debugging()`): checks if `spark.client._user_id` is absent, fetches the current user email via Databricks SDK REST API (not affected by the gRPC issue), and injects it directly into the client. One-time init patch with no functional side effects. This fixes all remaining `saveAsTable`, `isEmpty()`, and DDL failures in a single place rather than patching each call site individually.
- **Core**: `_write_dataframe`: `df.isEmpty()` (which triggers `collect()` via gRPC) is now wrapped in try/except as a secondary guard. If it fails, the write proceeds unconditionally.
- **Core**: `optimize_table`: distinguishes `UserContext` gRPC errors (skipped with a warning — `OPTIMIZE` has no SDK REST equivalent) from real errors (still re-raised).

## [0.6.2] - 2026-03-25



## [0.6.1] - 2026-03-25

### Changed
- **Core**: Renamed and generalized the three main execution patterns:
  - `run_follow_schema` → `run_process_to_table`: processes a schema dict and writes to a single Delta table.
  - `run_split_to_org` → `run_process_and_split`: processes a schema dict then splits the result into multiple tables based on any column value. `org_list` (with `org_code`/`label`) replaced by `split_values` (with `value`/`label`) and `split_column` is now a required positional argument. No longer tied to org/sales_org logic.
  - `run_unify_and_process` → `run_union_sources_to_table`: unions source partition tables, processes the schema, writes to a single table. `org_list` replaced by `source_partitions` (list of `{"label": ...}`), `unified_source_base_names` → `source_base_names`, `unified_temp_view_key` → `source_alias`.

### Fixed
- **Core**: `run_process_and_split` (ex `run_split_to_org`): `df.cache()` triggered a gRPC `AnalyzePlan` call that failed with `Missing required field 'UserContext'` on Databricks Connect v2 from local environments (Windows/PyCharm). The `cache()` and `unpersist()` calls are now wrapped in try/except: if `cache()` fails, execution continues without caching (no functional impact, only a performance optimisation is skipped). A warning is printed to indicate the fallback.
- **Core**: `_drop_table_if_exists` now uses two strategies: (1) `spark.sql("DROP TABLE IF EXISTS ...")` as primary (works natively on Databricks), (2) `WorkspaceClient.tables.delete()` REST API as fallback (works locally when gRPC DDL calls fail with `Missing UserContext`). Mirrors the pattern already used by `_check_catalog_access`.

## [0.5.10] - 2026-03-25

### Added
- **Utils**: New `skifer.utils.safe_columns(df)` helper. On native Databricks it delegates to `df.columns` (AnalyzePlan gRPC). On Databricks Connect v2 where AnalyzePlan fails with `Missing UserContext`, it returns `[]` so that optional-column branches in rules are silently skipped rather than crashing. Exported from the top-level package as `from skifer import safe_columns`.
- **Tests**: Added `tests/test_utils_safe_columns.py` with 5 tests covering the happy path, both gRPC error patterns, unrelated exception re-raise, and top-level import.

### Fixed
- **Rules** (`rules/common.py`, `rules/ch_rules.py`, `rules/kpis.py`, `rules/loader.py`): Replaced all 26 `df.columns` / `df_a.columns` occurrences with `safe_columns(df)`. Each `df.columns` access was an `AnalyzePlan` gRPC call that failed with `UserContext` on Databricks Connect v2 from local environments. Added `from skifer import safe_columns` import to each file.
- **Registry**: Added `skifer/registry.py` compatibility shim so that user rule files using `from skifer.registry import RuleRegistry` continue to work without modification. The canonical location remains `skifer.core.registry`; the shim re-exports the same singleton class. All three import forms now resolve correctly.

### Added
- **Tests**: Added `tests/test_registry_import_paths.py` with 2 tests asserting all import paths resolve to the same `RuleRegistry` singleton.

## [0.5.9] - 2026-03-25

### Fixed
- **Core**: Resolved `SparkConnectGrpcException` (`Missing required field 'UserContext'`) in `process_schema` JOIN logic. `df_to.columns` triggered an `AnalyzePlan` gRPC call (schema inspection) during join planning, which fails with UserContext on Databricks Connect v2 from local environments. The JOIN is now built using two strategies that avoid schema inspection: (1) when `on_from == on_to`, use PySpark's list-based join (`df.join(other, on=['key'])`) which deduplicates automatically without schema fetch; (2) when keys differ, build the condition from DataFrame column references (`df_main[col] == df_to[col]`) and drop right-side keys post-join using `df_to[col]` references — all lazy, no `AnalyzePlan` RPC.

### Added
- **Tests**: Added `tests/test_core_join.py` with 5 unit tests asserting that `df_to.columns` is never called in any join scenario (same keys, different keys, single key, multi-key).

## [0.5.8] - 2026-03-25

### Fixed
- **Core**: Resolved `SparkConnectGrpcException` (`Missing required field 'UserContext'`) that blocked every `F.col()` / DataFrame operation when running locally with Databricks Connect v2. PySpark Connect's internal `is_debugging_enabled()` function calls `spark.conf.get("spark.python.sql.dataFrameDebugging.enabled")` via gRPC before any user code runs; this RPC call fails with UserContext on some Windows + PyCharm configurations. The new `_patch_connect_debugging()` method (called immediately after session creation) tries the conf.get(); if it fails, it directly pre-populates the PySpark module-level cache `_enable_debugging_cache = False`, preventing any further failing gRPC call for the lifetime of the session. No functional impact on pipeline execution.

### Added
- **Tests**: Added `tests/test_core_connect_patch.py` with 4 unit tests covering the happy path, cache patching, idempotency, and resilience against PySpark internal changes.

## [0.5.7] - 2026-03-25

### Fixed
- **Core**: Resolved `unknown_user` detection failure when running locally with Databricks Connect v2. `SELECT current_user()` fails via gRPC for the same `Missing UserContext` reason as catalog checks. `_get_clean_username` now uses three strategies in order: (1) Spark SQL, (2) Databricks SDK REST API (`WorkspaceClient.current_user.me()`), (3) DBUtils notebook context tags. This prevents the sandbox suffix from being set to `_unknown_user`, which caused downstream table loading to target non-existent schemas (e.g. `bronze_unknown_user`).

### Added
- **Tests**: Added `tests/test_core_username.py` with 6 unit tests covering all three strategies and edge cases for `_get_clean_username`.

## [0.5.6] - 2026-03-25

### Fixed
- **Core**: Resolved `Missing required field 'UserContext'` gRPC error that occurred during environment auto-detection when running locally with Databricks Connect v2 (PyCharm / VS Code on Windows). The `SHOW SCHEMAS IN` command issued via Databricks Connect fails for DDL/catalog metadata operations because the gRPC layer does not propagate the user context. The engine now uses a two-strategy approach in the new `_check_catalog_access` method: (1) Spark SQL as primary (works natively on Databricks), (2) Databricks SDK REST API (`WorkspaceClient.catalogs.get()`) as fallback, which uses HTTP and is not affected by the gRPC limitation.

### Added
- **Core**: New `_check_catalog_access(catalog)` method encapsulating the two-strategy catalog verification logic.
- **Core**: `default_env` fallback in `_auto_detect_environment`. If all catalog checks fail (e.g., no network access to the remote cluster during local dev), the engine now uses the `default_env` key from `config.yaml` instead of raising a fatal `ValueError`. No change in behavior if `default_env` is not defined.
- **Tests**: Added `tests/test_core_env_detection.py` with 10 unit tests covering all strategies and fallback scenarios for `_check_catalog_access` and `_auto_detect_environment`.

## [0.5.5] - 2024-XX-XX

### Fixed
- **Core**: Resolved `SparkConnectGrpcException` (`Missing required field 'UserContext'`) for Windows users on Databricks Connect v2. The engine now explicitly extracts `DATABRICKS_HOST`, `DATABRICKS_TOKEN`, and `DATABRICKS_CLUSTER_ID` from the environment variables (loaded via `.env`) and directly injects them into the `Config()` object during `DatabricksSession` initialization. This bypasses the sometimes unreliable implicit profile resolution on Windows.

## [0.5.4] - 2024-XX-XX

### Fixed
- **Core**: Refactored the `config.yaml` and `.env` discovery mechanisms. The engine now correctly searches upwards from the *current working directory* (where the user runs the script) rather than from the library's internal installation directory (`site-packages`). This allows users to place their `.env` file at the root of their own project to securely authenticate Databricks Connect.

## [0.5.3] - 2024-XX-XX

### Fixed
- **Core**: Resolved `SparkConnectGrpcException` (`Missing required field 'UserContext'`) when initializing `DatabricksSession` via Databricks Connect v2. The engine now correctly initializes the session using `DatabricksSession.builder.sdkConfig(Config()).getOrCreate()` to implicitly load the user context from the local Databricks profile or environment variables. Added a specific check to load `DATABRICKS_CLUSTER_ID` from the environment if present.

## [0.5.2] - 2024-XX-XX

### Fixed
- **Core**: Resolved `SparkConnectGrpcException` (`Missing required field 'UserContext'`) when initializing `DatabricksSession` via Databricks Connect. The engine now uses `DatabricksSession.builder.sdkConfig(Config()).getOrCreate()` to properly load local credentials and context.

## [0.5.1] - 2024-XX-XX

### Added
- **Project Structure**: Reorganized the codebase into a modern `src/skifer/` layout for proper packaging and distribution as a Python library.
- **Packaging**: Created `pyproject.toml` with build configurations, dependencies (`pyspark`, `delta-spark`, `pyyaml`, `python-dotenv`), and development tools (`pytest`, `pytest-mock`, `ruff`).
- **Tests**: Implemented a comprehensive test suite in the `tests/` directory:
  - `test_core.py`: Unit tests for helpers (`_apply_operation`, `_build_filter_expression`), schema processing (`get_select_expressions`, `process_schema` including `preprocess/qualify`), and error handling.
  - `test_loaders.py`: Integration tests for data loaders (`load_and_union_tables`, `load_generic_explode_union`).
  - `test_config.py`: Unit tests for environment detection and configuration loading using `tmp_path`.
  - `conftest.py`: Added a robust PySpark session fixture tailored for local testing (handling Delta Lake dependencies via `configure_spark_with_delta_pip` and macOS localhost resolution).
- **Documentation**: Added detailed Google/Sphinx style docstrings to all major classes and methods in `core.py`, `config.py`, `loaders.py`, `registry.py`, `semantic.py`, and `agent.py`.

### Changed
- **Config**: Replaced the state-altering `USE CATALOG` command with a read-only `SHOW SCHEMAS IN` command in `ConfigurationManager._detect_environment` to prevent initialization errors in local/testing environments.
- **Core**: Broadened the exception handling during `DatabricksSession` initialization (Databricks Connect) in `SkiferEngine.__init__` to catch generic `Exception` (rather than just `ImportError`). This prevents crashes caused by transitive missing dependencies like `zstandard` on local machines, allowing a graceful fallback to a standard `SparkSession`.

### Fixed
- **Testing**: Fixed `JAVA_GATEWAY_EXITED` issues by aligning Java versions and utilizing the native `delta-spark` helper (`configure_spark_with_delta_pip`) instead of fragile Maven package downloads.
- **Testing**: Fixed `[SCHEMA_NOT_FOUND]` and `[SCHEMA_NOT_EMPTY]` errors during runner tests by correctly initializing and dropping testing schemas (`spark_catalog.gold_test_user`).
- **Core**: Corrected a brittle assertion in `get_select_expressions` tests that failed due to internal PySpark string representation changes.

## [0.5.0] - Initial Framework Setup
- Initial implementation of the declarative engine.
- Bronze/Silver/Gold pipeline support.
- Rule Registry implementation.
- Basic LLM agent integration for semantic querying.
