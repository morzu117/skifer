# Core Engine

The Core Engine is the foundation of Skifer.
It replaces imperative data pipeline notebooks with a declarative dictionary schema, keeping all business logic in registered, testable Python functions.

**Spark-only** (Plan 26): the runtime target is Databricks Lakehouse in production and local PySpark/Delta for development. `SparkBackend` (`core/spark_backend.py`) is the single execution backend; tests inject duck-typed doubles via `engine.backend`.

---

## Architecture

```
schema dict  +  @RuleRegistry.register_rule
       │
       ▼
SkiferEngine.run_process_to_table()
       │
       ├── process_schema()          ← join + transform + select
       │       ├── load tables (via backend)
       │       ├── apply joins (via backend)
       │       ├── apply operations (via backend)
       │       ├── apply business_rules (registered functions)
       │       └── apply select_final (via backend)
       │
       └── SparkBackend.write_table()  ← Databricks | Local PySpark
```

### Spark Runtime Boundary

The engine delegates data operations to `SparkBackend` — the only runtime backend. In tests, a duck-typed double can be injected via `engine.backend`.

| Backend | Implementation | Use case |
|---|---|---|
| **SparkBackend** | PySpark + Delta Lake | Databricks, local development |

---

## SkiferEngine

```python
from skifer import SkiferEngine

engine = SkiferEngine()
```

The engine auto-detects:

- **Spark runtime** — active Databricks notebook, Databricks Connect v2, or local PySpark
- **Spark session** — active Databricks notebook > Databricks Connect v2 > local PySpark
- **Config file** — walks up the directory tree looking for `config.yaml`
- **Environment** — tests catalog access at startup, selects first reachable env (PROD → QA → DEV)
- **User identity** — enables sandbox mode (per-user schema suffix) in non-production

### Constructor

```python
SkiferEngine(spark=None, config_path=None, force_env=None, monitor=None)
```

| Parameter | Description |
|---|---|
| `spark` | Existing `SparkSession` (optional — auto-created if absent). |
| `config_path` | Path to `config.yaml` (optional — auto-discovered) |
| `force_env` | Force a specific environment (e.g. `"LOCAL"`), bypass auto-detection. Raises `ValueError` if env not in config. |
| `monitor` | Optional `DataMonitor` — quality checks run after each `run_process_to_table()`. |

### New factory method: `get_agent()`

Simplified access to the Agentic layer (SemanticEngine + GenBIAgent in one call):

```python
agent = engine.get_agent(
    llm_provider=None,        # auto-detect from env if None
    models_dir="semantic_models",
    history=True,
    session_title="My Session"
)

resp = agent.ask("What is the Q4 revenue?")
```

---

## Core methods

### `run_process_to_table`

The primary entry point. Executes the pipeline and writes the result to a Delta table.

On the legacy batch path, an empty result skips the write and leaves an existing
target unchanged; contract-v1 `SparkConnector` publication instead overwrites the
target with the empty result.

```python
engine.run_process_to_table(
    schema_dict=schema,
    target_layer="gold",
    target_table_name="fact_orders",
)
```

| Parameter | Type | Description |
|---|---|---|
| `schema_dict` | `dict` | Declarative pipeline schema |
| `target_layer` | `str` | Target layer (`gold`, `silver`, etc.) |
| `target_table_name` | `str` | Target table name (without schema prefix) |
| `dataframes_in` | `dict` | Optional pre-loaded DataFrames keyed by alias |

When the schema declares `materialization: streaming_table`, the same call runs
the pipeline as Structured Streaming: the checkpoint is resolved before any
read, the write goes through `writeStream` (append or upsert) and the call
returns after the backfill with the default `available_now` trigger
(`interval:` triggers block — permanent streaming job). See
[Streaming tables](#streaming-tables-streaming-materialization-plan-27).

When it declares `materialization: materialized_view`, the DataFrame pipeline is
short-circuited entirely — no source is read. The schema is compiled to SQL and
the `CREATE [OR REPLACE] MATERIALIZED VIEW` statement is executed on a SQL
warehouse. See
[Materialized views](#materialized-views-materialization-materialized_view-plan-28).

### `process_schema`

Executes the pipeline and returns the resulting DataFrame **without writing**.

```python
df = engine.process_schema(schema_dict, dataframes_in=None)
```

With streaming sources the returned DataFrame is a **non-started** streaming
DataFrame (`df.isStreaming == True`) — a direct caller owns its own
`writeStream`; only the `run_*` patterns write.

### `run_process_and_split`

Executes the pipeline and writes one Delta table per distinct value of a split column.

```python
engine.run_process_and_split(
    schema_dict=schema,
    target_layer="gold",
    target_table_name="fact_orders",
    split_column="channel",
)
```

---

## Schema dictionary reference

In a notebook, pass inline YAML to `parse_schema` and use the resulting dictionary
directly with the engine:

```python
from skifer import parse_schema

schema = parse_schema("""
tables:
  - name: silver.orders
    alias: orders
select_final:
  - [order_id, order_id]
""", params=engine.default_params)
engine.run_process_to_table(schema_dict=schema, target_layer="gold", target_table_name="order_ids")
```

The schema dict drives the entire pipeline. All keys are optional except `tables`.

```python
schema = {
    # ── Sources ───────────────────────────────────────────────────────────
    "tables": [
        # Minimal: load all columns from Delta table
        {"name": "bronze.raw_orders", "alias": "orders"},

        # External file source (CSV, Parquet, JSON, Avro, ORC, Delta, Text)
        {
            "name": "raw_orders_ext",
            "alias": "orders",
            "source": {
                "type": "csv",
                "path": "abfss://container@account.dfs.core.windows.net/bronze/orders/*.csv",
                "options": {"header": "true", "inferSchema": "true"},
            },
        },

        # With column selection + rename
        {
            "name": "bronze.raw_products",
            "alias": "products",
            "fields": [
                ["product_id", "product_id"],
                ["category",   "category"],
                ["brand",      "brand"],
            ],
        },

        # With pre-filter
        {
            "name": "bronze.raw_customers",
            "alias": "customers",
            "filter": [{"column": "active", "operator": "equals", "value": "true"}],
        },
    ],

    # ── Joins ─────────────────────────────────────────────────────────────
    "join": [
        {
            "table_from": "orders",
            "table_to":   "products",
            "on_from":    "product_id",
            "on_to":      "product_id",
            "type":       "left",          # inner | left | right | full | cross | left_anti | left_semi
        },
    ],

    # ── Column operations ─────────────────────────────────────────────────
    "operations": [
        {
            "column": "amount_ttc",
            "alias":  "revenue_eur",
            "ops":    ["cast:double"],
        },
        {
            "column": "order_date",
            "alias":  "order_month",
            "ops":    ["cast:date"],
        },
    ],

    # ── Business rules ────────────────────────────────────────────────────
    "business_rules": ["flag_vip_orders", "add_month"],

    # ── Post-join filter ──────────────────────────────────────────────────
    "filter": [
        {"column": "status", "operator": "equals", "value": "completed"}
    ],

    # ── Final column selection ────────────────────────────────────────────
    "select_final": [
        ["order_id",   "order_id"],
        ["order_date", "order_date"],
        ["order_month","order_month"],
        ["category",   "category"],
        ["amount_ttc", "chiffre_affaires"],
        ["is_vip",     "is_vip"],
    ],
}
```

`cross` takes no keys (refused at load) and does not deduplicate same-name columns
(no `USING`); rename them via `fields:` when needed.

The runnable walkthrough in `examples/07_sources_and_shaping/` reads checked-in
JSON, applies an OR-of-ANDs filter, joins labels supplied by a registered loader,
limits the development input, and prints the aggregate built from an added month
column; it also prints the load-time refusal for a misspelled filter operator.

For the complete rule-to-result path, `examples/05_rules_join_aggregate/` joins
two CSV sources, runs the registered `classify_order` Python rule, and prints both
the classified rows and the grouped totals left by `having total_amount > 500`.

### Declarative filter for `load_generic_explode_union`

The built-in exploding loader accepts the same three filter forms and operator
aliases as `tables[].filter`. It combines predicates with AND and applies them
to the source DataFrame before any array is exploded:

```yaml
tables:
  - name: exploded_lines
    source_type: loader
    function_name: load_generic_explode_union
    arguments:
      source_fqn: bronze.raw_orders
      filter:
        - "region:eq:EMEA"
        - {column: status, operator: not_equals, value: CANCELLED}
      union_config:
        common_cols: [order_id]
        branches:
          - explode_col: cart.items
            item_alias: item
            mappings: {product_sku: item.sku, line_amount: item.price}
```

The mapping form (`filter: {region: {equals: EMEA}}`) is equivalent. `filter`
and the legacy SQL `filter_expr` are mutually exclusive. Authoring is strict by
default, so `filter_expr` and a declarative `sql` operator are refused before the
loader reads anything. The operator may temporarily set boolean
`allow_raw_sql: true` on the active environment; migrate to the declarative
`filter` replacement as described in [Strict authoring and migration](strict_authoring.md).

---

## Nested sub-transformations (`partials`)

A schema can declare **nested YAML sub-transformations** via a top-level
`partials:` block. Each partial is executed as a full pipeline and its output is
exposed under an `alias`, usable in `join` and `business_rules` exactly like a
table. This removes the need to materialize intermediate tables just because a
join depends on a column produced by a business rule.

```yaml
# schemas/silver/customer_orders.yaml
partials:
  - alias: dly
    path: _partials/prepared_orders.yaml   # relative to THIS YAML's directory
  - alias: qtr
    path: _partials/qtr_calendar.yaml

tables:
  - name: "{{ catalog }}.silver.date_dim"
    alias: cal

join:
  - table_from: [dly, work_day]     # work_day is produced by a rule INSIDE the dly partial
    table_to: [cal, cal_date]
    type: left
  - table_from: [dly, fiscal_qtr]
    table_to: [qtr, qtr_key]
    type: left

business_rules:
  - enrich_with_date_dim
```

**Semantics**

- Child schemas run through the normal path (sources → joins → rules → select)
  and **never write a final table** — only the parent's `run_process_to_table`
  writes.
- Relative `path` resolves from the **parent YAML directory**. `parse_schema`
  (string form) only accepts absolute partial paths.
- Child schemas **inherit the parent's params** (`{{ key }}` injection).
- Partial `alias` must be **unique** across `partials` and `tables`.
- **Cyclic** references (direct or indirect) fail fast at load time.

**Materialization — `intermediate_mode` (run-global debug knob)**

Materialization is *not* declared in the YAML; it is a run parameter so the prod
schema stays pure. Default is `inline`.

| Mode | Behavior | Use case |
|---|---|---|
| `inline` (default) | Child output kept as an in-memory DataFrame. No storage. | Production. |
| `temp_view` | Registers a session view named after the `alias` (sandbox-suffixed). | Interactive debugging. |
| `table` | Writes a physical table `catalog.skifer_partials_<suffix>.<alias>`. | Large-volume debug / restartability. |

```python
# Production — inline, zero intermediate tables
engine.run_from_yaml("schemas/silver/customer_orders.yaml",
                     target_layer="silver", target_table_name="fct_customer_orders")

# Debug — materialize each partial as a temp view
engine.run_from_yaml("schemas/silver/customer_orders.yaml",
                     target_layer="silver", target_table_name="fct_customer_orders",
                     params={**engine.default_params, "intermediate_mode": "temp_view"})
```

In every mode the parent keeps using the DataFrame directly; `temp_view` / `table`
only add an inspectable side artifact.

`examples/06_nested_partials/` runs the same parent pipeline in `inline` and
`temp_view` modes, prints whether the intermediate view exists, and shows the
load-time refusal when a partial alias collides with a table alias.

---

## Streaming tables (`streaming` / `materialization`) — Plan 27

A pipeline can run as **native Structured Streaming** — incremental reads with a
checkpoint, no DLT dependency, identical behavior locally and on Databricks jobs:

```yaml
materialization:
  type: streaming_table        # shorthand also works: materialization: streaming_table
  trigger: available_now       # default — incremental batch, returns after the backfill
                               # or "interval:30 seconds" — permanent query (blocks)
  checkpoint: auto             # default — see resolution below; or an explicit path
  write_mode: upsert           # append (default) | upsert (CDC type 1)
  keys: [event_id]             # required iff write_mode: upsert — MERGE key

tables:
  - name: "{{ catalog }}.bronze.raw_events"
    alias: ev
    streaming: true            # read via spark.readStream.table(...)
  - name: "{{ catalog }}.silver.dim_country"
    alias: dim                 # batch → static side of the join

join:
  - table_from: [ev, country_id]   # the stream MUST be the join base
    table_to: [dim, id]
    type: left                     # inner | left only with a streaming base
```

Run it exactly like a batch pipeline — run 1 backfills, run 2 only processes new
rows (checkpoint):

```python
engine.run_from_yaml("schemas/silver/events_clean.yaml",
                     target_layer="silver", target_table_name="events_clean")
```

**Write modes.** `append` writes new rows incrementally. `upsert` implements
**CDC type 1** via `foreachBatch`: each micro-batch is deduplicated on `keys`,
then `MERGE INTO` the target (matched → update, not matched → insert). The
target guarantees key uniqueness across batches — no streaming state, and
replayed micro-batches are idempotent. Prefer `upsert` whenever a business key
exists.

**Checkpoint resolution** (`checkpoint: auto`): locally,
`{warehouse}/_checkpoints/{schema}{sandbox_suffix}/{table}`; on Databricks, the
`checkpoint_base` environment param is required (`environments.<ENV>.params.checkpoint_base`)
— the run fails fast **before reading anything** if it is missing. Checkpoints
are sandbox-suffixed in interactive mode, so two developers never share offsets.
In job/prod mode there is no suffix: the production checkpoint is intentionally
shared across scheduled runs (that is the incrementality). Promoting a pipeline
to prod starts a fresh checkpoint → the first prod run is a full backfill.

**Full refresh.** Dropping the target without purging its checkpoint (or the
reverse) causes duplicates or an incomplete backfill. Use the atomic helper:

```python
engine.full_refresh("silver", "events_clean")   # purge checkpoint + drop table
```

**Load-time guardrails** — every streaming incompatibility fails fast with an
actionable message when the YAML is loaded: strict bijection
(`streaming: true` ⇔ `materialization: streaming_table`), exactly one streaming
table per schema, stream as join base with `inner`/`left` only, file sources
restricted to `delta`/`text`, and rejections for `dev_limit`,
`preprocess.qualify`, `drop_duplicates_on` (use `write_mode: upsert` instead),
loaders, JDBC sinks, `materialized_view` and streaming inside
`partials:`. `aggregation`-kind rules and the `aggregate:` block are rejected at
run start — aggregate in a downstream **batch** pipeline or
[materialized view](#materialized-views-materialization-materialized_view-plan-28)
reading the streaming table.

**Composing flows: sub-layers.** Chain streaming tables instead of nesting
transformations — each stage owns its table and its checkpoint, and a table
written by streaming is a first-class streaming source for the next stage
(this is NOT a stream-stream join):

```
bronze.raw_events ──stream──► silver_landing.events ──stream──► silver_enrich.events ──batch──► gold
```

The Gold aggregation stage stays batch (see guardrails above). Fan-out
(one pivot → N slices) follows the same idea: N downstream streaming pipelines,
each with a `filter:` and its own checkpoint.

`examples/09_streaming_table/` performs two finite `available_now` runs against
a local Delta source, printing checkpoint progress and the CDC type 1 update that
leaves three target rows from four source records; it also prints the refusal of
`dev_limit` on a streaming source.

---

## Declarative aggregations (`aggregate`) — Plan 28

A top-level `aggregate:` block expresses a GROUP BY without writing a Python
rule. It works in any batch pipeline — it is not tied to materialized views:

```yaml
add_columns:                                # applied BEFORE the aggregation,
  - [order_date, order_month, [to_date:yyyy-MM]]   # so it can produce a group key

aggregate:
  group_by: [country, order_month]
  measures:
    - [amount, total_amount, sum]           # compact: [source, target, func]
    - [order_id, nb_orders, count_distinct]
    - source: amount                        # or the mapping form
      target: avg_basket
      func: avg
  having:                                   # optional — filter grammar on measure aliases
    - "total_amount:greater_than:1000"
```

**Functions**: `sum`, `avg` (`mean`, `average`), `min`, `max`, `count`,
`count_distinct`, `sum_distinct`, `approx_count_distinct`, `stddev` (`std`),
`variance` (`var`), `first`, `last`. Only `count` accepts `source: "*"`.

`aggregate:` is mutually exclusive with `select_final` and `keep_all_columns`,
and is rejected on streaming pipelines (streaming aggregations need watermark
support). `having:` is validated at load against the group keys and the measure
aliases, so a typo fails before any Spark work.

---

## Row of rank k per entity (`keep_rank`)

After post-join filtering and `add_columns`, Spark DataFrame and compiled SQL
number each partition by the declared order and tiebreak, then keep row `k`
(default 1). The final projection or aggregation receives the selected rows.
See the [YAML example](yaml_spec.md#pipeline-row-selection-with-keep_rank).

## Post-join filters (`where` / `where_groups`) — Plan 43

A table's `filter:` runs **before** the join — on an outer join, filtering the joined
side there is not equivalent to filtering it after the join: it drops the unmatched
rows the outer join is meant to keep. `where:` / `where_groups:` fill that gap: a
top-level, post-join filter applied after every join and before `business_rules`.

```yaml
tables:
  - name: silver.orders
    alias: o
  - name: silver.refunds
    alias: r
    fields:                             # rename ahead of the join to keep status unambiguous
      - [status, refund_status]

join:
  - table_from: [o, order_id]
    table_to: [r, order_id]
    type: left                          # keep every order, matched or not

where:                                  # applied AFTER the join
  - "refund_status:equals:APPROVED"     # orders with no approved refund are dropped here,
                                         # not silently lost by filtering r before the join
where_groups:                           # optional — OR-of-ANDs, same placement
  - ["country:equals:FR", "amount:greater_than:100"]
  - ["country:equals:BE"]
```

Same two forms as a table's `filter:` (compact string list, column-mapping dict) and
the same grammar as `filter_groups:` for `where_groups:`. Requires at least one table
— it is refused at load time otherwise. Columns are **not** alias-qualified (there is
no `alias.column` form, same as `select_final`): they are resolved by name on the
joined row, so a column present on both sides of the join must be renamed upstream
via a table's `fields:` before it becomes ambiguous.

---

## Project analyzer (`skifer analyze`) — Plan 43

`skifer analyze` turns existing SQL scripts into a first-draft Skifer pipeline — deterministic
parsing and mapping, no LLM:

```bash
skifer analyze "legacy_sql/*.sql" --inventory               # raw AST node-type counts
skifer analyze "legacy_sql/*.sql" --dry-run [--split]        # map + round-trip-verify; writes nothing
skifer analyze "legacy_sql/*.sql" --emit --out PROJECT_ROOT  # write validated drafts + rule stubs
```

Any of the three modes also accepts a Databricks `.py` notebook export or a Jupyter `.ipynb`
notebook in place of a `.sql` path (Plan 43 — 43.7): a `%sql` magic cell (or `%%sql` in `.ipynb`) is
extracted the same way as a `.sql` file's statements, and a plain code cell is scanned for a
`spark.sql(...)` call via Python's own `ast` module. Only a single positional literal string
argument is accepted — an f-string, a variable, a concatenation or a keyword argument is reported
instead of guessed at, the same "report, never silently drop" discipline a mapper residue already
follows. Each statement keeps its origin: file and line for a `.py` export (relative to the real
file, not the cell), file and cell index (`path.ipynb::cell:N`) for a `.ipynb`, since a notebook has
no line numbers spanning cells.

A third front-end reads recent statement text straight from a Databricks workspace (Plan 43 —
43.7's second sub-point, extra `[databricks]`):

```bash
skifer analyze history --warehouse-id ID --days 7 [--schema CAT.SCHEMA] [--profile NAME] --dry-run
```

fetches `system.query.history` via the Databricks SDK's Statement Execution API, deduplicates by a
content fingerprint, and feeds the result into the same `--inventory`/`--dry-run`/`--emit` pipeline.
It never selects an author/user column — there is no identity to omit from the report, because it
is never read — and never reads a query's result data, only its text.

`--dry-run` maps each statement to a schema draft and round-trip-verifies it against the source
SQL via `compile_select`; a statement it cannot map (a window function, a `UNION`, …) is reported
`needs_curation` with the reason, never silently dropped. `--split` additionally classifies every
script-level CTE/subquery into a partial, a proposed intermediate table, or an inlined fragment,
and appends a Mermaid dependency graph.

`--emit` finds row-level expressions that recur across the corpus (`--min-occurrences`,
`--min-scripts`; default 3 occurrences across 2+ scripts) and promotes them to a shared
`RuleRegistry` stub under `rules/_generated/`, wired into every draft that used to inline the
expression via `business_rules:`. The same output alias computed by two structurally different
formulas is never arbitrated — both are reported as a named divergence, for a human to resolve.
Every draft (`schemas/.drafts/`) and stub carries a `_generated_by: project_analyzer` marker and a
source hash: re-emitting against an unchanged corpus is a byte-for-byte no-op, a hand-edited file
without the marker is never overwritten (exit 4), and `--strict` refuses to write anything at all
the moment a dry preflight finds any residue (skipped unit, failed validation).

Exit codes: `0` clean · `1` a technical error · `2` a residue was reported (or, under `--strict`,
refused outright before any write) · `4` an existing file without the marker blocked a write.
`examples/24_project_analyzer/` runs all three modes end to end against a synthetic 8-script
corpus.

`skifer analyze parity <draft.yaml> --against <fqn_legacy> --target-layer <layer> [--key col,…]`
proves data-level equivalence before a cutover (Plan 43 — 43.5): it runs the draft through the
real engine into a disposable table — never the draft's own eventual target, never the legacy
table — compares row counts, columns, a row hash, and (with `--key`) a per-column count of rows
that differ for matched keys, then drops the disposable table. The report never carries a data
value, only counts and column names. Exit codes: `0` identical · `5` a measured discrepancy · `1`
a technical error. This is the only `analyze` mode that needs a real Spark session.

`--enrich` on `--emit` (Plan 43 — 43.6, optional) proposes, via an `LLMProvider`, an advisory
rule name and a one-sentence docstring per shared-rule candidate, a one-sentence description per
draft, and fingerprint-grouping proposals — added as an `"enrichment"` key on the printed report,
never written to a draft or stub on disk. Every call sends the LLM only what is already proven
safe: a candidate's canonical, qualifier-stripped expression shape or a draft's declared output
column names — never a table name, a join condition, or a filter value. A proposed rule name is
purely advisory: it is validated as a Python identifier but never used to rename the generated
function or its `business_rules:` wiring. No configured provider is a silent no-op (empty result,
exit code unaffected).

---

## Semantic projection metadata (`data_product`, `contract`, `semantic`) — Plan 29

Pipeline YAML can describe a data product and its planned semantic surface before
the target table exists. The metadata is optional and remains separate from
Python business rules:

```yaml
data_product:
  id: sales.orders
  version: 1.0.0
  owner:
    team: sales-analytics
    steward: alice@company.example
    domain: commerce
    contact: analytics@company.example
  description: Curated orders for analytics
contract:
  status: active
  reviewers: [alice@company.example]
  effective_from: 2026-01-01
  sla: {refresh_frequency: daily, max_latency: 2h}
  security: {level: internal, access_policy: role:sales-analytics}
  grain: [order_id]
  output:
    order_id: {logical_type: identifier, required: true, unique: true}
    order_date: {logical_type: date}
    net_revenue: {logical_type: currency, classification: internal}
semantic:
  model_key: orders
  entity: order
  default_time_dimension: order_date
  dimensions: [order_id, order_date]
```

`id` and `model_key` accept letters, numbers, `.`, `_` and `-`; `version` must
be a semantic version. `contract.output` is a mapping keyed by final output
name. `contract.grain`, `semantic.dimensions`, and
`semantic.default_time_dimension` must reference declared outputs. No SQL is
accepted in `semantic`. This metadata is projected into a draft semantic model
without starting Spark or calling an LLM — see
[Semantic Layer → Projected semantic models](semantic.md#projected-semantic-models-plan-29).

A pipeline drafted from a metric candidate (Plan 44) also carries
`semantic.source_candidate_id: candidate:v1:<64 hex>`. It is copied into the
draft's `metadata`, and `skifer semantic sync --promote` then appends a
`certified` event to that candidate's history — best-effort: an unavailable
candidate store logs a warning and never fails the promotion.

Plan 31 keeps the legacy string owner valid and adds the structured
`team`/`steward`/`domain`/`contact` form shown above. Contract lifecycle status
is `draft`, `active` (the default), or `deprecated`; reviewers and inclusive ISO
effective dates are validated at load time. The ordered output classification
taxonomy is `public`, `internal`, `confidential`, `restricted`, `pii`, and the
strongest upstream classification can be propagated through static lineage.
See the [pipeline governance metadata reference](yaml_spec.md#pipeline-governance-metadata-plan-31)
for lifecycle, SLA/security, canonical hash v2, ODCS import, and breaking diffs.

The pure `OutputProjector` consumes the parsed schema and produces the planned
output fields plus a stable definition hash. It infers only deterministic cases
such as casts, literals, string operations, `length`, and counting aggregates.
Source-dependent types, raw `expr:` SQL and Python business rules remain
explicitly `unknown`; it never opens Spark merely to guess them.

When a batch schema declares a valid `data_product`/`contract.output`, `run_process_to_table`
uses certified publication if the engine was constructed with both `monitor=`
and `certification_store=`. The DataFrame is written to staging, validated
there, and only promoted to the target when no critical check blocks publication.
Schemas without `data_product` still use the direct legacy write path; certified
publication currently refuses streaming tables, JDBC sinks and materialized
views.

---

## Materialized views (`materialization: materialized_view`) — Plan 28

A materialized view is a Unity Catalog object **defined by a SQL query**, whose
incremental refresh Databricks manages for you. The engine compiles the YAML to
SQL and issues the DDL — no DataFrame is ever built:

```yaml
materialization:
  type: materialized_view      # shorthand also works: materialization: materialized_view
  schedule: "EVERY 6 HOURS"    # optional — or "CRON '0 0 6 * * ?' AT TIME ZONE 'Europe/Paris'"
  comment: "Revenue per country and month"   # optional
  cluster_by: [country]        # optional — mutually exclusive with partition_by
  refresh: auto                # auto (default) | never (leave it to the SCHEDULE)

tables:
  - name: "{{ catalog }}.silver.orders"
    alias: ord
    filter:
      - "status:equals:DONE"
  - name: "{{ catalog }}.silver.customers"
    alias: cust

join:
  - table_from: [ord, customer_id]
    table_to: [cust, id]
    type: left

aggregate:
  group_by: [country]
  measures:
    - [amount, total_amount, sum]
```

Prefer the structured schedule forms for new pipelines:

```yaml
schedule: {every: 6, unit: hours}
# or
schedule: {cron: "0 0 6 * * ?", timezone: Europe/Paris}
```

They render canonically, so a structured schedule and the equivalent legacy
string have the same definition hash and do not recreate an unchanged view.
Because the repository does not document Databricks accepting `EVERY 1 HOURS`,
Skifer renders `{every: 1, unit: hours}` as `EVERY 1 HOUR`. Legacy schedule
strings remain accepted with their exact rendering and hash until the strict
authoring default changes in Plan 50.7.

Run it exactly like any other pipeline:

```python
engine.run_from_yaml("schemas/gold/fact_orders.yaml", target_layer="gold")
```

**Where the DDL runs.** `CREATE MATERIALIZED VIEW` is refused by all-purpose
clusters and by Databricks Connect, so the statement never goes through
`spark.sql`: it is executed on a **Pro or Serverless SQL warehouse** through the
Statement Execution API. Declare the warehouse once per environment:

```yaml
environments:
  PROD:
    catalog: prod_catalog
    is_production: true
    params:
      sql_warehouse_id: 1234abcd5678efgh
```

| Situation | Behavior |
|---|---|
| `sql_warehouse_id` configured | DDL executed on the warehouse, progress polled until the statement reaches a terminal state |
| Missing, interactive mode | The DDL is written to `generated_sql/<schema>_<table>.sql` (override with the `sql_output_dir` param) + a **`MATERIALIZED VIEW NOT CREATED`** warning naming the config key. The monitor is skipped — there is nothing to check yet |
| Missing, job or production mode | `ValueError` **before any compilation** — a scheduled run that silently creates nothing is worse than one that fails |
| Local mode (`catalog: null`) | Delta OSS has no materialized views: the compiled SELECT is executed and persisted as a regular Delta table. This also proves at every run that the generated SQL is valid |

**Definition drift.** A SHA-256 of the compiled SELECT *and* of the
definition-bearing options (`schedule`, `comment`, `cluster_by`, `partition_by`)
is stored in `TBLPROPERTIES ('skifer.definition_hash')`:

| State | Action |
|---|---|
| View absent | `CREATE MATERIALIZED VIEW` |
| Hash identical | `REFRESH MATERIALIZED VIEW` (skipped entirely under `refresh: never`) |
| Hash different or unreadable | `CREATE OR REPLACE MATERIALIZED VIEW` + a log line showing the change |

So editing the YAML can never leave a stale view running the old definition —
and an unchanged YAML never pays for a full rebuild.

```python
engine.full_refresh("gold", "fact_orders", materialization="materialized_view")  # DROP, next run recreates
```

**Load-time guardrails.** Everything a persisted SQL definition cannot express
fails fast, with every blocker reported in a single error: Python
`business_rules` (materialize them upstream in a silver table, then aggregate
here), `partials:`, file sources and loaders (ingest to a catalog table first),
`dev_limit` (a frozen `LIMIT` in a persisted definition silently truncates),
JDBC sinks, `streaming: true`, `drop_duplicates_on` and `preprocess.qualify`,
and `keep_all_columns` combined with a join or several tables (duplicate column
names are illegal in a view). `run_process_and_split` and
`run_union_sources_to_table` refuse materialized views — declare one view per
slice, or list the sources explicitly.

`examples/08_materialized_view/` compiles a grouped view without starting Spark
and prints its `SELECT`, deterministic definition hashes, and complete `CREATE
MATERIALIZED VIEW` DDL; it also shows why a Python business rule is refused in a
persisted SQL definition.

> The `databricks-sdk` package is needed to reach a SQL warehouse from outside
> Databricks: `pip install 'skifer[databricks]'` (already present on a
> Databricks runtime).

---

## Portabilité SQL (connecteurs, matrice, dialectes) — Plan 46

Le rendu Snowflake cite **toujours** les identifiants (tables, colonnes et alias),
y compris ceux présents dans les expressions sémantiques, en préservant exactement
la casse écrite. Une table créée sans guillemets dans Snowflake sous le nom `orders`
s’appelle `ORDERS` : il faut écrire `ORDERS` dans le YAML. Cette règle est centralisée
dans le rendu, pour les pipelines comme pour les requêtes sémantiques ; les rendus
Databricks et DuckDB restent inchangés.

**Casse des identifiants.** Limite connue : Spark est insensible à la casse des
identifiants, tandis que le rendu Snowflake les cite à casse exacte. Un alias `Total`
référencé comme `total` ailleurs échoue sur Snowflake (ou lie une autre colonne si
les deux existent) ; il en va de même pour `Country` projeté et `country` dans le
`GROUP BY`. La casse doit donc être cohérente dans tout le YAML ciblant Snowflake ;
aucune normalisation automatique n’est appliquée. `current_date` et
`current_timestamp` restent des fonctions, mais `localtimestamp` sans parenthèses
est rendu comme la colonne `"localtimestamp"`. Ces rendus sont épinglés par des tests
locaux ; ils n’ont pas été exécutés sur un compte Snowflake.

Le langage compile une fois en SQL Spark, puis rend ce SQL pour l'une des quatre
cibles fermées : `databricks`, `duckdb`, `snowflake`, `fabric`. Installer
`pip install 'skifer[dialects]'` pour les rendus DuckDB, Snowflake et Fabric ; `sqlglot`
est chargé uniquement lors de ces rendus. Databricks conserve le SQL octet pour octet.

La cible `fabric` rend un sous-ensemble fermé de T-SQL et ne porte encore aucune capacité
`Supported` : le Warehouse réel n'a pas été exécuté. La garde de l'arbre, les limites de la
matrice et le connecteur non publié sont détaillés dans
[l'intégration Microsoft Fabric](integrations/fabric.md).

Trois `Protocol` étroits et vérifiables à l'exécution vivent dans `core.connector` :

- `ExecutionContract.execute_sql_with_metadata(sql)` retourne un `ExecutionResult`
  (`dataframe`, `statement_id`, `metadata`), également ré-exporté depuis `semantic.evidence`.
- `CatalogContract` expose `table_exists`, `columns` (des `ColumnInfo`) et `resolve_fqn`.
- `PublicationContract` expose `create_or_replace_view` et `write_table` ; l'appelant
  valide le mode contre `WRITE_MODES` (`overwrite`, `append`) et les écritures déclarées
  dans `ConnectorCapabilities(dialect, writes)`.

La matrice `core.capability_matrix.MATRIX` utilise des clés préfixées
`filter:equals`, `op:cast`, `agg:sum`, `join:left` et trois statuts :
`Supported()` pour la référence Databricks, `Conditional(reason)` pour une capacité
soumise à une condition ou en attente de parité exécutée, `Refused(reason)` pour
une capacité indisponible. `capability(target, key)` lève `KeyError` pour toute
cible ou clé inconnue.

`window:row_number` est `Supported` sur Databricks, DuckDB et Snowflake.
Sur Fabric, son statut est `Conditional` car T-SQL regroupe les clés texte
qui diffèrent uniquement par des espaces finales. Les clés gardent leur valeur d’origine.

`used_capabilities(parsed)` collecte les opérations du pipeline, conditions
imbriquées comprises. `capability_report(parsed, dialect)` retourne leurs statuts
et motifs pour la cible, triés par clé, sans effet de bord. Après les refus
historiques des constructions non compilables, `compile_select(..., dialect=...)`
consulte la matrice : les `Refused` lèvent une seule `SqlCompilationError` listant
toutes les clés refusées et leurs motifs, triées ; un
`Conditional` laisse compiler sans journalisation et **ne prouve aucune parité**.
Le rapport est le canal explicite pour consulter ces conditions.
La comparaison des valeurs entre runtimes est décrite dans la sous-section [Parité exécutée](#parite-executee-plan-463). Sur Snowflake, `first`,
`last`, `left_semi` et `left_anti` sont refusés.
Les fragments SQL bruts `expr:` et `filter:sql`, écrits en Spark SQL, sont refusés
hors Databricks. Le rendu utilise `unsupported_level=ErrorLevel.RAISE` : toute
traduction non prise en charge lève une erreur, sans approximation silencieuse.

```python
from skifer.core.ir import parse_to_ir
from skifer.core.schema_loader import parse_schema
from skifer.core.sql_compiler import compile_select

parsed = parse_to_ir(parse_schema("""
tables:
  - name: orders
    alias: ord
select_final:
  - [amount, amount, [cast:double]]
"""))
sql = compile_select(parsed, dialect="duckdb")
# WITH "ord" AS (SELECT * FROM "orders") SELECT TRY_CAST("amount" AS DOUBLE) AS "amount" FROM "ord"
```

Le SQL rendu tient sur une seule ligne (sans `pretty`) ; sqlglot rend ici le cast
Spark en `TRY_CAST` pour DuckDB.

`QueryResolver` partage ce rendu. `SemanticEngine.from_backend` accepte un
`ExecutionContract` ou le chemin historique `execute_sql`, sans avertissement de
dépréciation. Ces contrats ne fournissent pas encore les connecteurs de runtime.
Voir l'[ADR 0001 — architecture SQL-first](adr/0001-sql-first-multi-platform.md).
L'exemple `examples/26_portable_sql/` compile pour Databricks et DuckDB, affiche les capacités
et exécute le SQL DuckDB sur un Parquet local sans Spark.
L'exemple `examples/27_fabric_tsql/` compile du T-SQL Fabric hors ligne, affiche les conditions
non prouvées et montre deux refus nommés sans pilote ni connecteur.

### Parité exécutée (Plan 46.3)

Le harnais `tests/parity/` exécute le même YAML sur trois voies :

- **A — Spark DataFrame** : `engine.process_schema`, avec le `SparkBackend` local.
- **B — Spark SQL** : `spark.sql(compile_select(parsed))`.
- **C — DuckDB SQL** : `duckdb.execute(compile_select(parsed, dialect="duckdb"))`.

Le jeu canonique contient 30 commandes, 12 clients et 6 pays. Les mêmes lignes Python
(`Decimal`, `date`, chaînes, nombres et `None`) alimentent des vues temporaires Spark
et des tables DuckDB en mémoire ; chaque colonne déclare côte à côte ses deux types.
Il comprend des valeurs nulles, négatives, décimales, des cas d'arrondi, du texte Unicode,
des clés sans correspondance et des clients sans commande. Les 24 cas couvrent les filtres,
les opérations de colonnes (y compris les conditions imbriquées), les agrégats et les sept
jointures. Sept tests supplémentaires épinglent respectivement l'arrondi de cast, l'échec de
cast, le type d'AVG, les valeurs décimales textuelles, le pourcentage échappé dans `LIKE`, la
barre oblique inverse dans `contains` et la clé droite après jointure.

La comparaison porte sur les **valeurs, pas les types SQL** : elle ne dit rien du type SQL
rendu. Les colonnes sont projetées dans l'ordre de leurs noms triés. `None`, les booléens
et les chaînes sont conservés ; les nombres deviennent `Decimal(str(v))`, quantifiés à
`1e-9` ; dates et dates-heures deviennent `isoformat()`. Tout autre type est refusé par
une assertion nommant le type. Les lignes normalisées sont triées par
`tuple((v is None, str(v)) for v in row)`. Un échec indique la voie divergente, les deux SQL
et les premières lignes différentes. Un résultat vide est refusé : il ne prouve aucune parité.

La promotion de la matrice DuckDB est mécanique :

- Une clé est `Supported` si et seulement si au moins un cas de parité vert l'exerce
  sans la déclarer dans ses conditions ; aucun cas ne peut lui attribuer une condition.
- Une clé `Conditional` porte mot pour mot la condition prouvée par un cas. Chaque cas
  qui l'exerce doit déclarer cette même condition.
- Une clé `Refused` possède un YAML dont la compilation DuckDB lève `SqlCompilationError`
  en citant la clé. `filter:sql` et `op:expr` restent refusés.

`test_duckdb_matrix_is_backed_by_executed_parity` vérifie sans démarrer Spark que les 63 clés
relèvent exactement d'une de ces catégories. Les clés exercées sont dérivées par
`used_capabilities(parse_to_ir(parse_schema(yaml)))`, jamais déclarées à la main.
Le bilan est **50 `Supported`, 10 `Conditional`, 3 `Refused`**. Les promotions sont
énumérées dans `_DUCKDB_PROVEN` ; toute autre clé DuckDB est conditionnelle par défaut. Snowflake attend la parité
exécutée de 46.6 ; un rendu SQL valide ne suffit pas à promouvoir une capacité.

| Capacité | Divergence ou limite | Condition prouvée |
|---|---|---|
| `op:cast` | `2.7 → int` donne 2 sur Spark et 3 sur DuckDB ; un texte non convertible lève sur Spark ANSI mais donne NULL via `TRY_CAST` sur DuckDB. | TRY_CAST on DuckDB: a double->int cast truncates on Spark but rounds on DuckDB, and an unconvertible value raises on Spark (ANSI) but yields NULL on DuckDB; parity proven for casts only (numeric text->double, integer->string, decimal->double) |
| `op:round` | Sur `DOUBLE`, DuckDB 2 arrondit la valeur binaire (`ROUND(2.675::DOUBLE, 2) = 2.67`) tandis que Spark arrondit sa représentation décimale (`2.68`). | parity proven on DECIMAL; on DOUBLE, DuckDB 2 rounds the binary value (ROUND(2.675::DOUBLE, 2) = 2.67) while Spark rounds its decimal representation (2.68) |
| `agg:avg` | `AVG(DECIMAL(12,2))` retourne un `Decimal` à 6 décimales sur Spark, un `float` sur DuckDB ; la précision peut différer. | Entrées DOUBLE uniquement. |
| `agg:first`, `agg:last` | L'ordre n'est pas garanti sans `ORDER BY`. | Chaque groupe possède une seule valeur distincte non nulle (`country_name` par `country`). |
| `agg:approx_count_distinct` | Les algorithmes d'approximation diffèrent selon le moteur. | approximate algorithms differ by engine; parity proven exact on the canonical dataset (at most 2 distinct values per group on the canonical dataset) |
| `op:split` | Spark et DuckDB utilisent des regex (Java et RE2) ; sqlglot décale l'index de base 0. | Séparateur littéral `-`, indices 0 et 1. |
| `op:to_date` | sqlglot traduit les tokens Java en formats strptime. | Formats `yyyy-MM-dd` et `dd/MM/yyyy` uniquement. |

Le harnais a aussi révélé un défaut Skifer : `type: cross` appliquait les clés dans la voie
DataFrame (24 lignes au lieu de 360). Le chargement refuse maintenant les clés sur `cross`
pour les deux voies ; sans clé, les colonnes droites sont conservées et les trois voies
rendent le même produit cartésien de 360 lignes. Les dictionnaires passés directement à
`process_schema` conservent l'avertissement si des clés sont ignorées.

Pour ajouter une capacité, ajouter d'abord un cas exécuté et sa condition éventuelle,
passer le gate de parité, puis mettre à jour la matrice avec la preuve obtenue et repasser
le gate complet. Une divergence DataFrame/Spark SQL est un bug Skifer ; une divergence
Spark/DuckDB doit devenir une condition explicite ou un refus, jamais un `skip` ou un `xfail`.
L'exemple `examples/26_portable_sql/` compile un même pipeline pour les deux cibles et exécute
le SQL DuckDB sur un Parquet local, sans démarrer Spark.

## Filter operators

Filters are supported in `tables[].filter` and at the top-level `filter` key.

All operators support both **canonical English names** (recommended) and **SQL abbreviations** (backward compatible).

| Canonical | Abbrev | SQL equivalent | Example value |
|---|---|---|---|
| `equals` | `eq` | `=` | `"completed"` |
| `not_equals` | `ne` | `!=` | `"cancelled"` |
| `greater_than` | `gt` | `>` | `"100"` |
| `less_than` | `lt` | `<` | `"100"` |
| `greater_than_equal` | `gte` | `>=` | `"2024-01-01"` |
| `less_than_equal` | `lte` | `<=` | `"2024-12-31"` |
| `in` | — | `IN (...)` | `"EMEA;APAC"` (semicolon-separated) |
| `not_in` | — | `NOT IN (...)` | `"cancelled;returned"` |
| `contains` | — | `LIKE %val%` | `"order"` |
| `not_contains` | — | `NOT LIKE %val%` | `"test"` |
| `starts_with` | — | `LIKE val%` | `"ORD"` |
| `ends_with` | — | `LIKE %val` | `"2024"` |
| `is_null` | — | `IS NULL` | — |
| `is_not_null` | — | `IS NOT NULL` | — |
| `like` | — | `LIKE (case-sensitive)` | `"ORD%"` |
| `not_like` | — | `NOT LIKE` | `"%test%"` |
| `sql` | — | raw expression | `"year(order_date) = 2024"` |

---

## Column operations

Operations are applied sequentially to a column before the final select.

| Operation | Effect | Example |
|---|---|---|
| `cast:type` | Cast to PySpark type | `cast:double`, `cast:date` |
| `upper` | Uppercase string | `upper` |
| `lower` | Lowercase string | `lower` |
| `trim` | Strip whitespace | `trim` |
| `round:N` | Round to N decimals | `round:2` |
| `abs` | Absolute value | `abs` |
| `length` | String length | `length` |
| `to_date:fmt` | Parse string to date | `to_date:yyyy-MM-dd` |
| `lit:val` | Replace with literal | `lit:0` |
| `col:name` | Replace with another column | `col:amount_ttc` |
| `expr:sql` | Arbitrary SQL expression | `expr:year(order_date)` |
| `coalesce:val` | Fill nulls | `coalesce:0` |
| `nvl:val` | Alias for coalesce | `nvl:0` |
| `split:sep,idx` | Split string, take index | `split:-,0` |
| `substring:start,len` | Substring | `substring:1,4` |
| `when:op:val` | CASE WHEN condition | Part of chained `when/then/else` |
| `then:val` | Then branch value | Part of chained `when/then/else` |
| `else:val` | Else fallback | Part of chained `when/then/else` |

!!! warning "Quote any operation containing a comma"

    In a YAML **flow sequence** the comma is a separator, so
    `[amount, parts, [split:-,0]]` is read as two items — `split:-` and `0` — and the
    operation loses its index. Quote it:

    ```yaml
    select_final:
      - [amount, parts, ["split:-,0"]]        # correct
      - [amount, label, ["lit:Paris, France"]]
    ```

    This affects `split:sep,idx`, `substring:start,len`, and any literal containing a
    comma. An operation left short of an argument is refused at load time, naming the
    column, the operation and what was expected — it is not a silent truncation.

---

## RuleRegistry

Business rules are registered globally and referenced by name in `schema["business_rules"]`.

```python
from skifer import RuleRegistry
from pyspark.sql import functions as F

@RuleRegistry.register_rule(name="flag_vip_orders")
def flag_vip_orders(df):
    """Tags orders above 1000€ as VIP."""
    return {"is_vip": F.col("amount_ttc") > 1000}

@RuleRegistry.register_rule(name="add_month")
def add_month(df):
    """Extracts the order month from order_date."""
    return {"order_month": F.date_format("order_date", "yyyy-MM")}
```

Rules are plain PySpark functions — they can be unit-tested independently of the engine.

`examples/05_rules_join_aggregate/` is the runnable end-to-end example: its YAML
names `classify_order`, its Python registers that projection rule, and the script
prints the joined rows with `priority`/`standard` labels before printing the
declarative aggregate and its `having` result.

```python
# List registered rules
RuleRegistry.list_rules()   # ["flag_vip_orders", "add_month"]

# Retrieve and call directly
fn = RuleRegistry.get_rule("flag_vip_orders")
df_out = fn(df_in)
```

---

## Configuration file

Skifer discovers `config.yaml` by walking up from the current working directory.

```yaml
default_env: DEV

priority_check:
  - PROD
  - QA
  - DEV

environments:
  DEV:
    catalog: my_catalog_dev
    db: my_catalog_dev
    is_production: false

  QA:
    catalog: my_catalog_qa
    db: my_catalog_qa
    is_production: false

  PROD:
    catalog: my_catalog
    db: my_catalog
    is_production: true
    semantic_views_schema: semantic_views
    group_output:
      montage: single_provider
      audiences:
        group_finance:
          entities: [A, B]
```

The engine tests catalog access at startup and selects the first accessible environment from `priority_check`.

Atlas Group publication requires `group_output` in the active environment.
The block accepts only `montage` and `audiences`. Use `single_provider` to
publish. The other valid values, `consolidation_copy` and `federation`, are
unqualified and refused at publication. Each audience accepts only `entities`,
a non-empty list of distinct string IDs. Audience keys and output names begin
with a lowercase ASCII letter and contain only lowercase letters, digits and
single internal underscores. See [Group publication](semantic.md) for the API
and the operator’s responsibility for table access.

### Sandbox mode

In non-production environments, each user gets an isolated schema suffix:

```
user: john.doe@company.com  →  schema suffix: _johndoe
writes to: silver_johndoe.fact_orders (instead of silver.fact_orders)
```

This prevents concurrent notebook runs from overwriting each other.

---

## Local development (no cluster needed)

Skifer works on your local machine without a Databricks cluster:

```bash
# 1. Install with local Spark backend
pip install "skifer[spark]"

# 2. Set local mode in config.yaml
cat > config.yaml << EOF
default_env: LOCAL

environments:
  LOCAL:
    catalog: null          # null = local mode, no Unity Catalog
    is_production: false
EOF

# 3. Run your pipeline locally
python my_pipeline.py
```

When `catalog: null`, the engine:
- Skips all catalog access checks
- Creates a local PySpark session with `local[*]`
- Stores data in a local Delta Lake (with Apache Derby metastore)
- Uses 2-part FQN (`schema.table`) instead of 3-part

No remote credentials needed — perfect for notebook development.
