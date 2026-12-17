# Semantic Layer

The Semantic Layer sits between the Gold tables and the natural-language agent.
It defines **what your data means** — in business terms — independently of SQL.

```
Gold tables (Delta)
      │
      ▼
 YAML semantic models   ←  SemanticBuilder (LLM-generated)
      │
      ▼
 SemanticEngine         ←  catalog-first, lazy-loading
      │
      ▼
 SemanticQuery  →  QueryResolver  →  Spark DataFrame
```

---

## Concepts

| Concept | Description |
|---|---|
| **Semantic model** | A YAML file declaring metrics and dimensions for one table |
| **Dimension** | A grouping axis (country, channel, date…) — maps to a SQL expression |
| **Metric** | A KPI (revenue, orders…) — maps to an aggregation expression |
| **base_filter** | A WHERE clause applied to every query on this model |
| **Catalog** | `semantic_catalog.yaml` — lightweight index loaded once at startup |
| **model_key** | Unique identifier for a model (e.g. `"kpi_orders"`, `"kpi_orders_erp"`) |

---

## SemanticEngine

`SemanticEngine` loads the catalog once and lazy-loads full YAML models on demand.

```python
from skifer.semantic.semantic import SemanticEngine

semantic = SemanticEngine(engine, models_dir="semantic_models")
```

| Parameter | Description |
|---|---|
| `engine` | A `SkiferEngine` instance (used for Spark access) |
| `models_dir` | Directory containing `semantic_catalog.yaml` and model YAML files |

With `SemanticEngine.from_backend()`, omitting `dialect` selects
`backend.capabilities.dialect`. An explicit conflicting value raises `ValueError`
during construction. A backend without a dialect declaration defaults to
`databricks` when the caller omits the argument.

### Versioned calendars

Historical calendars keep the original `key`, `version`, and
`periods: [{name, start, end}]` format and its original behavior. A
declared-grain calendar adds a non-empty `grains` list and a `timezone`; every
period then has a declared `grain` and an ISO `value`. On load, every declared
grain must have periods, values must be unique within a grain, and inclusive
bounds sorted by `start` must be contiguous and non-overlapping. Period names
remain unique across the calendar.

For a `period` query, Skifer selects the first date, timestamp, or datetime
dimension in the required models—the same dimension that receives the date
bounds, including a dimension reached through a join. With a declared-grain
calendar, that dimension must declare exactly the calendar's `timezone`.
Missing or different timezones are refused before SQL rendering or execution;
v1 performs no timezone conversion. Timestamp and datetime dimensions are
compared on their date part (`CAST(column AS DATE)`), so the inclusive end date
covers the entire last day. A declared-grain period is refused when none of the
required models has a date dimension.

Historical calendars and free `date_from`/`date_to` bounds keep their existing
SQL. In particular, historical timestamp filtering still uses
`column <= 'end'`, which excludes most of the last day. This pre-existing defect
is retained for byte-for-byte compatibility; declaring `grains` and `timezone`
uses the date cast and removes it.

Plan 51.5 does not interpret a dimension such as `mois_fiscal` that directly
stores a period `value`: filtering it would require equality with that value,
which remains out of scope.

### Metric additivity

Metrics may declare `additivity: additive | semi_additive | non_additive`.
Hand-authored and legacy models still default to `additive` when the field is
absent. A model marked with `metadata.delivered_by: atlas-export/v1`, however,
must declare additivity on every metric: validation reports an error and lazy
loading refuses the model before caching it, compiling SQL, creating a view,
building evidence, or publishing a metric view. Unknown `delivered_by` values
produce a warning so the format can be extended without tightening
`semantic-model/v1`.

For an Atlas model, set `metadata.atlas_manifest` to a path relative to the
model file, for example `../export.yaml`. Validation checks the path syntax.
On first load, the engine opens the manifest and checks the model key and file,
metric membership in both directions, additivity and non-additive dimensions (R8).
For `combine_results`, the metric must be additive across the entity dimension
and the entities must share a calendar (R9). In either mode, a currency metric
must match the common entity currency or declare a conversion to its own
currency (R10). The Atlas view performs the declared conversion.

During certified publication on DuckDB and Spark, each entity listed in
`contract.completeness.expected_entities` must occur in the staged output.
A missing entity quarantines the run. The local governance service sums each
entity’s recorded period counts from the last promotion. Direct reads require
`control_totals:read`. A reader with `contracts:read` can compare observed counts
and receive the dataset, certification time and a `complete` or `partial` verdict.
See [HTTP routes and CLI usage](services_and_api.md#certified-control-totals).

An Atlas model that declares `completeness` uses the row counts from its physical
dataset's last promoted run. The gate checks the expected entities and observed
periods selected by the query. A pair needs at least
`ceil(threshold × rows_per_entity_period)` rows. The certificate must also be
dated at or after midnight following the period end, plus the declared delay.
Midnight uses the calendar timezone, then the time dimension timezone, then UTC.
With a requested grain, a grained calendar identifies periods by `value` and a
historical calendar by `start`. Without a requested grain the ISO date is the day.

Missing or unreadable counts, an unknown period at the requested grain, or
an open or underfilled period trigger `INCOMPLETE_PERIOD`. In `warn` mode the
query returns its rows and the evidence lists the affected entity/period pairs
under `incomplete_periods`. An empty list with that reason indicates a
model-wide warning. The provenance line flags incomplete periods. In `enforce`
mode the gate denies the query. In `supervised` mode it requires human review.
The gate runs before compilation and again before execution. With policy `off`
the engine skips the certification store. Row counts stay in the store.

For an Atlas-delivered model, the gate reads the contract definition by the
promoted certificate’s hash. Before compilation and again for the sources in
the resolved plan, it compares that definition with the current export and
connector engine version. A missing, unreadable or different digest adds
`PROVENANCE_CHANGED`. With `warn` the query returns rows and a warning.
`enforce` denies the query and `supervised` requires human review. With `off`
the gate skips these reads. Each certified Atlas source in the evidence names
its `certification_level` (`view` or `pipeline`) and `certification_target`
(publication dialect). Both appear in the text and Markdown provenance lines.


With `union_rows`, group by `scope.entity_dimension` on the metric's model
or pin that dimension with an `eq` filter. Both queries and semantic views
require this before SQL compilation. Use these governed entry points for Atlas
metrics and for `non_additive` metrics. Unity Catalog metric view publication
refuses both because Genie could aggregate them above the permitted grain.

With `combine_results`, each group must contain all expected entities for a
cross-entity total. For example, if A and B are expected, a month containing
only A returns `NULL`. A group also returns `NULL` if any row has a null raw
metric value, even when the aggregate has an inline filter. For `COUNT(*)`,
only entity coverage is checked. Queries and semantic views use the same guard.

By default the expected entities come from `scope.expected_entities`. A single
`in` filter on the owning model's entity dimension narrows that set to the
distinct requested IDs. An unknown ID in that filter, a different operator
apart from `eq`, or multiple filters on the entity dimension raises an error
before SQL execution. Grouping by that dimension or pinning it with `eq`
computes a per-entity aggregate without the cross-entity guard.

A `non_additive` metric cannot cross a join. Even without a join, it may only be
queried at its declared grain. For every entity named by `grain`, each entity
key column must map to a dimension (first by dimension name, then by its `sql`)
and that dimension must be grouped or pinned by an `eq` filter. Missing grain,
an undeclared grain entity, or an unmapped key fails closed. The refusal names
the metric, model, missing grain dimensions, and migration: group or pin at the
grain, materialise at the target grain, or use `semi_additive` with explicit
`non_additive_dimensions` when that is the correct business meaning.

### Methods

#### `list_models()`

Returns a summary of all registered semantic models.

```python
semantic.list_models()
# [{'key': 'kpi_orders', 'description': '...', 'tags': [...], ...},
#  {'key': 'kpi_orders_erp', 'description': '...', 'tags': [...], ...}]
```

#### `get_model_summary(model_key)`

Returns a compact dict for a single model (dimensions + metrics names only).

```python
semantic.get_model_summary("kpi_orders")
```

#### `query(semantic_query)`

Executes a `SemanticQuery` on Spark/Databricks and returns a Spark DataFrame.

```python
from skifer.semantic.resolver import SemanticQuery

q = SemanticQuery(
    model_name="kpi_orders",              # model key (unique identifier)
    metrics=["chiffre_affaires", "nb_commandes"],
    group_by=["channel", "country"],
    filters=[{"column": "status", "operator": "equals", "value": "completed"}],
    date_from="2024-01-01",
    date_to="2024-12-31",
)
df = semantic.query(q)
df.show()
```

`examples/03_semantic_and_question/` runs an explicit semantic query over a
certified local table and prints revenue and order count by region together with
the SQL hash, datasets read, and frozen certification snapshot produced by that
same execution.

For cross-model planning, `examples/14_domain_graph/` resolves a declared
orders-to-customers join and a versioned fiscal period, prints the compiled SQL,
and then prints separate pre-SQL refusals for unsafe fanout, many-to-many metric
paths, and ambiguous period/date bounds.

#### `create_view(semantic_query)`

Publishes a persistent SQL view after certification. The connector receives the unquoted name
(`catalog.schema.view` or `schema.view`) and the SELECT through `create_or_replace_view()`.
It quotes the name and executes the DDL. A legacy Databricks backend uses `CREATE OR REPLACE VIEW`.

With certification enabled, the engine rechecks every dataset in the resolved
plan before calling the publisher. A persistent view that would capture the
consumer’s row policy is refused before DDL.

Metric views use `publish_metric_views()`, a Unity Catalog service. Outside the Databricks dialect,
publication raises `PublicationRefused` before any SQL, even with `dry_run=True`.
See [Genie on metric views](genie_metric_views.md).

**Session-local Spark view** — `semantic.query(q).createOrReplaceTempView("my_view")`

Executes the query and registers the result as a Spark temp view.

**Persistent semantic view**

```python
q.mode = "query"
q.view_name = "my_view"
semantic.create_view(q)
```

#### `publish_group_output(semantic_query, *, name, audience, consumer_context=None, override=None)`

For an Atlas root model, this method overwrites `<name>__<audience>` in the
semantic views schema and returns its fully qualified name. Both components
start with a lowercase ASCII letter and use only lowercase letters, digits and
single internal underscores. This reserves the separator and prevents one
audience from overwriting another's table on case-insensitive providers.

```python
query = SemanticQuery("revenu_net", metrics=["revenu_net"], group_by=["entite"])
fqn = semantic.publish_group_output(query, name="revenue", audience="group_finance")
```

Publication is refused if the root model does not come from Atlas or the active
environment has no `group_output` block. As with `create_view`, `consumer_context`
identifies the consumer for policy checks and `override` supplies an optional certification override.

Declare the audience in the active environment's `group_output` block.
Publication checks its entitlement against the root manifest's expected
entities after any `eq` or `in` filter on the root entity dimension. Missing
entitlements refuse the whole write. The published SELECT retains the query’s
multi-entity rules. The engine applies the certification gate before compilation
and rechecks the compiled sources. A consumer row policy prevents publication.
If the audience lacks entitlement, the engine lists the uncovered entities in manifest
order and writes no table, so a partial Group total cannot appear under the same name.

On `single_provider`, the active connector must implement both catalog and
publication contracts, declare overwrite support and find every source relation.
The operator grants access to the resulting audience table. See the
[environment configuration](core.md#configuration-file).

#### `get_llm_context()`

Returns the compact catalog string sent to the LLM (~500 tokens).
Useful for debugging what the agent sees.

```python
print(semantic.get_llm_context())
```

#### `update_catalog` (class method)

Called automatically by `SemanticBuilder` after generating a new model.

```python
SemanticEngine.update_catalog(models_dir, catalog_entry_dict)
```

---

## Projected semantic models (Plan 29)

A pipeline that declares `data_product:`, `contract:` and `semantic:`
(see [Core Engine](core.md#semantic-projection-metadata-data_product-contract-semantic-plan-29))
is the deterministic source of the semantic model. The model is prepared in the
same PR as the table, without Spark and without an LLM.

```text
pipeline YAML → OutputProjector → SemanticDraftBuilder → .drafts/<model>.yaml
                                          │
                                          └→ SemanticSynchronizer → promote → semantic_models/<model>.yaml
```

### Managed drafts

`SemanticDraftBuilder` turns a `ProjectedSchema` into a **managed draft** under
`semantic_models/.drafts/<model_key>.yaml`. The draft is a pure function of its
input: identical input yields a byte-identical file. It is written atomically
(temp file + `os.replace`) and carries a `_generated_by` marker plus a
`metadata` block with the source contract, its version, the projection
definition hash, the generated field names, and the declared grain. The builder
refuses to overwrite a file that does not carry that marker.

It is deliberately conservative:

- dimensions are emitted only when **declared** (in the semantic seed or
  `contract.output`) or structurally safe — a field whose type could not be
  inferred is never guessed into a dimension;
- a dimension whose type cannot be mapped onto a validator-supported semantic
  type keeps no `type` key and is flagged `needs_curation: [type]` rather than
  being coerced to `string`;
- the pipeline supports more aggregates than the semantic layer
  (`stddev`, `variance`, `sum_distinct`, `approx_count_distinct`, `first`,
  `last`); those measures are listed under `metadata.unmapped_measures` for
  curation instead of failing the draft;
- when no measure maps at all, a `row_count` `COUNT(*)` placeholder keeps the
  draft valid and is flagged `needs_curation` so it is replaced before promotion.

Drafts live in a hidden `.drafts/` directory and are **never** preloaded:
`SemanticEngine` still only reads `semantic_catalog.yaml` at startup.

### Synchronization

`SemanticSynchronizer` is a **three-way merge against the last generation**, not
a diff between two files. It reconciles the last managed draft (the base), the
curated model (the human's current state) and a freshly regenerated candidate,
so curated edits survive regeneration.

`SyncReport` exposes `.changes`, `.conflicts`, `.suggestions` and
`.safe_to_apply`. **Any ambiguity yields a non-empty report and writes
nothing** — including a rename suggestion, which is reported for a human to
decide rather than auto-applied. Conflicts include a removed column still used
by a curated metric, a narrowing type change, and a change to the declared
grain.

### CLI workflow

```bash
skifer semantic sync PIPELINE --check         # report only, writes nothing
skifer semantic sync PIPELINE --write-draft   # apply when the report is clean
skifer semantic sync PIPELINE --promote       # draft → curated model + catalog
skifer semantic validate PIPELINE MODEL       # cross-validate a model against a pipeline
skifer semantic validate --schema MODEL [MODEL ...]  # standalone full model validation
```

For Atlas exports, run `skifer atlas check-export DIR [--json]` on the directory
containing `export.yaml`. It validates the manifest and checks R1–R15 across its
files. [Atlas CI setup and exit codes](integrations/atlas/README.md)

With `--schema`, pass model documents and any project-owned extension files.
The release containing this command is not published yet; from a Git clone
containing these commits, install with
`python -m pip install "skifer[schema] @ git+file://$(git rev-parse --show-toplevel)"`.
Validation runs the generated JSON Schema per file, then one `SemanticValidator`
validation over the supplied models, locally without Spark, LLM or network access.
Cross-file relationship targets are checked; duplicate model keys fail at both
file origins. Targets not supplied remain accepted with an explicit warning.
Do not pass `semantic_catalog.yaml`: it is a discovery catalog, not a model.
The schema is necessary, not sufficient: cross-member references still require
the validator. Warning-only metadata (including non-standard dimension types)
remains accepted and every warning is printed as `<file>: warning: …`. The command
reports each file and the JSON path for schema
errors; it continues across files and returns `0` only when all pass, `1` on a
validation or technical failure. Missing jsonschema reports the extra to install.
The generator ships in the Python package; no repository `schemas/` file is needed.
The historical `PIPELINE MODEL` command keeps its output and exit codes. See the
[published semantic JSON Schema](https://github.com/morzu117/skifer/blob/main/schemas/skifer-semantic-model.schema.json)
(draft-07, `$id: https://skifer.io/schemas/semantic-model/v1`) and the
[Atlas integration recipe](integrations/atlas/README.md).
Schema `v1` remains `v1` for widening changes; any tightening requires `v2`.

### Adding a project-owned join

Place `orders.extend.yaml` beside `orders.yaml` when the project owns a
relationship from delivered orders to its customer directory.

```yaml
extends: orders
entities:
  - {name: buyer, type: foreign, key: customer_id}
relationships:
  - name: orders_customers
    from_entity: buyer
    to_model: customers
    to_entity: customer
    cardinality: many_to_one
    join_type: left
```

Here the orders model exposes the physical column `customer_id` as a dimension,
and the customers model declares the entity `customer`. A query rooted at
`orders` can now group an order metric by `customers.segment`. To check both
ends of the join before running it, pass all three files together.

```bash
skifer semantic validate --schema orders.yaml orders.extend.yaml customers.yaml
```

At startup the engine reads the catalog. On first access to orders it reads
and merges the sibling file in memory. Adding, editing or removing the extension
refreshes the cached model and the graph on the next access. The planner applies
its grain and fanout checks to the resulting joins. Under `enforce`, each joined
table needs its own valid certificate. Source evidence records the definition
hash of the certified table contract.

Exit codes are the CI contract:

| Code | Meaning |
|---|---|
| `0` | already current / valid / promoted |
| `1` | technical or validation failure |
| `2` | drift detected (or applied by `--write-draft`) |
| `3` | conflict or unresolved rename suggestion |

`--check` is strictly side-effect free. `--promote` refuses on conflicts or
validation failure, is a no-op when the curated model is already current, and
refuses outright rather than writing whenever promotion would drop content a
human authored. It updates the catalog through the existing
`SemanticEngine.update_catalog()` path.

`examples/13_semantic_projection/` projects the managed draft twice to show
byte-identical output, then prints `semantic sync --check` exit codes `0`, `2`,
and `3` for current, drift, and conflict states, along with the refusal to
overwrite an unmanaged human-owned draft.

---

## SemanticBuilder

`SemanticBuilder` uses an LLM to generate YAML semantic models from business context.

```python
from skifer.semantic.builder import SemanticBuilder
from skifer.semantic.llm_provider import get_llm_provider

builder = SemanticBuilder(
    llm_provider=get_llm_provider(),
    output_dir="semantic_models",
)
```

### `build()`

```python
yaml_path = builder.build(
    model_key="kpi_orders",              # Changed: single identifier (no split_value)
    table="gold.fact_orders",
    layer="gold",
    description="Sales KPIs by channel, country and category",
    base_filter="status = 'completed'",
    tags=["orders", "revenue"],
    source_notebook="notebooks/transform_orders.ipynb",
    glossary_path="glossaries/business_terms.json",
    extra_context="Revenue is always in euros (EUR).",
)
```

| Parameter | Type | Description |
|---|---|---|
| `model_key` | `str` | Unique model identifier (e.g. `"kpi_orders"`, `"kpi_orders_erp"`) — no longer separate `model_name` + `split_value` |
| `table` | `str` | Source table (e.g. `"gold.fact_orders"`) |
| `layer` | `str` | Layer (`"gold"`, `"silver"`) |
| `description` | `str` | Human-readable description |
| `base_filter` | `str` | SQL WHERE clause applied to all metrics |
| `tags` | `list[str]` | Tags for catalog search |
| `source_notebook` | `str` | Path to a `.ipynb` transformation notebook |
| `glossary_path` | `str` | Path to a business glossary (JSON/YAML/TXT/PDF/PPTX) |
| `extra_context` | `str` | Free-text business context |

**Returns:** absolute path to the generated YAML file.

The builder:

1. Extracts context from the notebook and glossary
2. Calls the LLM with a strict structural prompt
3. Validates the output (up to 3 attempts — on failure, asks for correction)
4. Writes `output_dir/<model_key>.yaml` (flat structure)
5. Updates `semantic_catalog.yaml`

If all 3 attempts fail, the context is saved to `output_dir/.errors/` and a `RuntimeError` is raised.

### `build_from_projection()` — constrained enrichment (Plan 29)

When a managed draft already exists, the LLM must not author structure. This
entry point keeps the draft authoritative and treats the model's response as
**untrusted input**:

```python
yaml_path = builder.build_from_projection(
    projected=projected,          # ProjectedSchema from OutputProjector
    schema=parsed_schema,         # ParsedSchema from parse_to_ir
    managed_draft=draft_payload,  # from SemanticDraftBuilder
)
```

Accepted from the LLM: `description` and `synonyms` at model, dimension and
metric level, plus new metrics whose `sql` is either `"*"` with `count` or the
exact name of a projected output.

Rejected: any new dimension, any rename/retype/redefinition of a managed field,
any metric whose dependency is not a projected output, any unrecognised key,
any aggregate type outside the supported set, and any name that is not a plain
SQL identifier. The last one matters because `QueryResolver` interpolates
dimension and metric names directly as SQL aliases (`<expr> AS <name>`) — a name
like `n FROM secrets; DROP TABLE audit--` would otherwise reach the emitted SQL.
`SemanticValidator` enforces the same identifier rule, so it also covers the
legacy `build()` path and `--promote`.

A rejected suggestion is a normal outcome: it is dropped and the draft stands.
The merged result is then re-checked by both `SemanticValidator.validate_yaml()`
and `validate_against_projection()` before anything is written.

---

## NotebookExtractor

`NotebookExtractor` extracts business context from Jupyter notebooks for use by `SemanticBuilder`.

```python
from skifer.semantic.extractor import NotebookExtractor

extractor = NotebookExtractor()
context = extractor.extract("notebooks/transform_orders.ipynb")
print(context)
```

The extractor keeps:

- **Markdown cells** — business descriptions and documentation
- **Code cells containing SQL** — transformation logic
- **`[DOC]`** tagged cells — explicit documentation blocks
- **`[SQL]`** tagged cells — explicit SQL blocks
- **`[CODE]`** tagged cells — explicit code blocks

It discards boilerplate (imports, `print`, `display`, `show`) to minimize token usage.

---

## RuleInspector

`RuleInspector` extracts docstrings from registered `RuleRegistry` functions to provide business context to `SemanticBuilder`.

```python
from skifer.semantic.extractor import RuleInspector

inspector = RuleInspector()
context = inspector.extract_all()
```

---

## GlossaryReader

`GlossaryReader` reads business glossaries in multiple formats and converts them to plain text for LLM injection.

```python
from skifer.semantic.glossary import GlossaryReader

reader = GlossaryReader()
text = reader.read("glossaries/business_terms.json")
```

Supported formats:

| Format | Notes |
|---|---|
| `.json` | Flattens nested structures |
| `.yaml` / `.yml` | Flattens nested structures |
| `.txt` | Read as-is |
| `.pdf` | Extracted via `pypdf` or `pdfminer` |
| `.pptx` | Extracted via `python-pptx` |

---

## LLM Provider

`get_llm_provider()` returns a provider-agnostic `LLMProvider` instance.

```python
from skifer.semantic.llm_provider import get_llm_provider

llm = get_llm_provider()              # auto-detect from env vars
llm = get_llm_provider("anthropic")   # force provider
llm = get_llm_provider("openai", model="gpt-4o")  # force model
```

### Auto-detection priority

The provider is detected from environment variables in this order:

1. `OPENAI_API_KEY` → OpenAI (GPT-4o)
2. `ANTHROPIC_API_KEY` → Anthropic (Claude Sonnet)
3. `GOOGLE_API_KEY` → Google (Gemini 1.5)

Override with `LLM_PROVIDER=openai|anthropic|google`.

### Supported providers

| Provider | Default model | Env var |
|---|---|---|
| `openai` | `gpt-4o` | `OPENAI_API_KEY` |
| `anthropic` | `claude-sonnet-4-5` | `ANTHROPIC_API_KEY` |
| `google` | `gemini-1.5-flash` | `GOOGLE_API_KEY` |

### Methods

```python
# Single-turn completion
response = llm.complete(
    system_prompt="You are a BI expert.",
    user_message="What are common sales KPIs?",
    temperature=0.1,
)

# Multi-turn with history
response = llm.complete_with_history(
    system_prompt="...",
    history=[
        {"role": "user",      "content": "What is the revenue?"},
        {"role": "assistant", "content": "..."},
    ],
    temperature=0.0,
)
```

---

## semantic_catalog.yaml

The catalog is a lightweight index automatically maintained by `SemanticBuilder`.
The LLM only ever sees this file — never the full model YAML.

```yaml
models:
  - key: kpi_orders
    file: kpi_orders.yaml              # Flat structure (no subdirectory)
    layer: gold
    table: gold.fact_orders
    description: Sales KPIs by channel, country and category
    tags: [gold, kpi_orders, orders, revenue]
    dimensions: [channel, country, category, brand, order_date]
    metrics: [chiffre_affaires, nb_commandes, panier_moyen]
    base_filter: "status = 'completed'"
    generated_at: "2024-01-15"
  - key: kpi_orders_erp
    file: kpi_orders_erp.yaml
    layer: gold
    table: gold.fact_orders_erp
    description: ERP sales metrics
    tags: [gold, kpi_orders, erp, revenue]
    dimensions: [region, sales_org]
    metrics: [total_revenue, order_count]
    base_filter: "source = 'erp'"
    generated_at: "2024-01-15"
```

This keeps the LLM context window small (~500 tokens regardless of model count) while giving the agent enough information to select the right model.

## SQL backend integration (Plan 45)

`SemanticEngine.from_backend()` accepts an application-owned SQL connector without creating a
Spark session. The connector implements `execute_sql(sql)` and returns either a Spark DataFrame
or bounded rows, or implements `execute_sql_with_metadata(sql)` and returns
`ExecutionResult(dataframe=..., statement_id=...)`. The connector owns connection credentials,
timeouts, cancellation, and row/byte limits. Skifer owns semantic planning, certification,
row policy, SQL generation, and evidence. Install `skifer[analyzer]` when selecting `duckdb`;
the Databricks dialect keeps the existing SQL renderer.

```yaml
# In the full model YAML, not in semantic_catalog.yaml
models:
  - key: orders
    name: orders
    table: gold.orders
    row_policy:
      column: tenant_id       # physical source column, SQL-safe identifier
      attribute: tenant       # verified ConsumerContext attribute
    dimensions:
      - {name: region, sql: region, type: string}
    metrics:
      - {name: revenue, sql: amount, type: sum}
```

```python
from skifer.semantic.resolver import SemanticQuery
from skifer.semantic.access_policy import ConsumerContext, SemanticAccessDenied
from skifer.semantic.semantic import SemanticEngine

semantic = SemanticEngine.from_backend(
    backend,                         # application-owned, bounded SQL connector
    models_dir="semantic_models",
    catalog=None,                    # use "analytics" for a Databricks catalog
    dialect="duckdb",                # or "databricks"
    environment="DEV",
    config=config,                   # certification policy for this environment
    certification_store=store,
)
reader = ConsumerContext(
    consumer_id="board",
    consumer_class="dashboard",
    user_id=verified_subject,
    attributes={"tenant": verified_tenant},
)
try:
    result = semantic.query_with_evidence(
        SemanticQuery("orders", metrics=["revenue"], group_by=["region"]),
        consumer_context=reader,
    )
except SemanticAccessDenied as denial:
    # Inspect denial.decision, denial.reasons and denial.recommended_action.
    # DENY / REQUIRE_HUMAN never call the connector.
    raise

rows = result.dataframe
proof = result.evidence.to_dict()  # sql_dialect, sql_hash, redacted policy filters
```

The caller must derive `user_id` and `attributes` from a verified identity, never from query
filters. A missing required attribute refuses before SQL execution. Each joined model's policy
is applied to its own source before the join. Removing an exploration filter does not remove
the row policy; an administrator role does not bypass it. Policy values and RLS SQL are withheld
from the public evidence. `sql_hash` covers the SQL actually sent to the connector and must be
interpreted together with `sql_dialect`.
