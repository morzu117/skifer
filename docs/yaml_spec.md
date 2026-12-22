# YAML Model Reference

Semantic models are YAML files stored in `semantic_models/<model_key>.yaml` (flat structure).
They define the business vocabulary — dimensions, metrics, filters — for one Gold table.

---

## Pipeline governance metadata — Plan 31

Pipeline schemas may attach ownership and lifecycle governance to the existing
`data_product` and `contract` blocks:

```yaml
data_product:
  id: sales.orders
  version: 2.0.0
  owner:
    team: sales-analytics
    steward: alice@example.com
    domain: commerce
    contact: data-sales@example.com
  description: Certified order facts

contract:
  status: active                 # draft | active | deprecated; default: active
  reviewers: [alice@example.com, bob@example.com]
  effective_from: 2026-01-01    # inclusive ISO date
  effective_until: 2026-12-31   # inclusive ISO date; must not precede effective_from
  grain: [order_id]
  sla:
    refresh_frequency: daily
    max_latency: 2h
  security:
    level: restricted
    access_policy: row_filter:region
  output:
    order_id:
      logical_type: identifier
      required: true
      unique: true
      classification: internal
      description: Stable order identifier
    customer_email:
      logical_type: string
      classification: pii
      description: Customer contact email
```

An owner may still be a legacy string. The structured mapping accepts only
`team`, `steward`, `domain`, and `contact`; `data_product.domain` remains the
product-level domain and takes precedence over `owner.domain` for the effective
domain.

Field classification uses one ordered taxonomy, from least to most sensitive:
`public`, `internal`, `confidential`, `restricted`, `pii`. Static column lineage
propagates the strongest upstream classification. A missing non-public target
declaration warns in the default mode and raises in strict mode; an explicit
lower classification remains explicit but is logged. Regardless of evidence
disclosure settings, filter values for columns supplied in
`EvidencePolicy.sensitive_columns` are always rendered as `<redacted>`; callers
use that set for `restricted` and `pii` fields.

A pipeline may declare the following block under `contract`:

```yaml
  completeness:
    entity_column: region
    period_column: order_date
    expected_entities: [North, South]
```

Both column names must be identifiers in the pipeline output. The block accepts
exactly these three keys. Supply a non-empty list of distinct strings in manifest
order. Certified publication records one count per expected entity for every
observed non-null period, including zeros. An empty set of periods yields an empty
list. The certification store retains the sorted JSON counts with the run. The
warning check records an error above 10,000 pairs and permits promotion.
Adding, removing or changing this block, including entity order, changes the
contract hash and counts as a breaking change.

Contract identity uses canonicalization version 2. `sla` and `security` are part
of the SHA-256 definition hash. Lifecycle workflow metadata—`status`,
`reviewers`, `effective_from`, and `effective_until`—is intentionally outside
the hash, as are ownership and descriptions. `diff_contracts(old, new)` marks
field removals, retypes, required hardening, uniqueness hardening,
classification downgrades, grain redefinitions, security downgrades, and any SLA
or security change it cannot compare, as breaking.

Every attribute that changes the definition hash is visible to the diff, with
one declared exception: the `semantic:` seed, which is a model hint co-authored
with the pipeline rather than a promise made to a consumer of the table. A test
fails when that stops being true, because an attribute the hash reacts to and
the diff cannot see is a contract that changes identity while the tooling
reports nothing.

`semantic.source_candidate_id` (Plan 44) records which [metric candidate](metric_candidates.md) a
pipeline was promoted from. Its value must be `candidate:v1:<64 hex>`; anything else is rejected at
load. `skifer candidates promote` writes it into the pipeline draft, and the draft builder copies
it into the semantic draft's `metadata`. `skifer semantic sync --promote` then appends a
`certified` event to that candidate's history. It is provenance, not part of the contract: it is
outside the definition hash, so a pipeline promoted from a candidate certifies as the same contract
as the same pipeline written by hand.

ODCS 3.1 documents can be imported to these two YAML blocks:

```bash
skifer contract import contract.odcs.yaml
```

The importer validates the supported ODCS shape, maps supported ownership,
fields, quality, SLA, and security metadata, and emits comments for information
that has no Skifer mapping instead of dropping it silently.

See [Services and local API](services_and_api.md) for metadata indexing,
incident management, and the governance coverage audit.

---

## Arithmetic and boolean column values

`calc:` and `bool:` replace the current column value. A calculation reads the
columns it names, including when a previous operation changed the current value.

```yaml
select_final:
  - [amount, net, ["calc:amount * (1 - margin_rate)"]]
  - [amount, has_amount, ["when:is_not_null", "then:bool:true", "else:bool:false"]]
```

Skifer parses `calc:` at load time. Use ASCII identifiers matching
`[A-Za-z_][A-Za-z0-9_]*`, unsigned decimal tokens such as `12`, `1.2`, or
`.5`, and spaces between tokens. Unary minus binds first, then `*` and `/`,
then `+` and `-`. Binary operators associate to the left. Parentheses override
precedence. The payload allows 512 characters and 32 nested parentheses or unary
minuses. The arithmetic tree also allows up to 32 operator levels. A trailing decimal point, exponent, quoted name or function call fails
validation. A null operand produces a null result.

In a flat chain such as `a+b+c`, each operator counts as one level of nested
operations. A sum of 33 operands reaches the 32-level limit.

Division preserves fractions for integer inputs on Spark, DuckDB and Snowflake.
With a zero divisor, Spark ANSI raises `DIVIDE_BY_ZERO` (ANSI off returns null).
DuckDB returns signed infinity for a nonzero dividend and NaN for zero over zero.
Snowflake documents error 22012. Fabric refuses any calculation containing division
because T-SQL truncates integer quotients. [Snowflake division examples](https://docs.snowflake.com/en/sql-reference/functions/div0)

`bool:true` and `bool:false` produce typed booleans. The argument is
case-insensitive and works in `then:` and `else:`. Use `lit:true` for the
string `true`.

## Civil and fiscal periods in a pipeline

`calendar_period` maps a civil date to a fiscal period after the joins and before
`where`, business rules, `add_columns` and aggregation. A named fiscal calendar uses
`calendars/<key>.yaml` relative to the pipeline file. For inline YAML, pass
`base_dir` to `parse_schema`.

```yaml
tables:
  - name: main.factures
    fields:
      - [jour, jour, ["cast:date"]]
      - [montant, montant]
calendar_period:
  - {column: jour, calendar: fiscal_nordis, grain: month, target: mois_fiscal}
aggregate:
  group_by: [mois_fiscal]
  measures: [[montant, revenu_net, sum]]
```

The loader reads no source catalog. Use explicit source `fields` so it can
establish the joined date and check that each target is new. The input must
be a projected `DATE` (final `cast:date` or `to_date`), or the date produced
by an earlier calendar binding. Supply a civil date in the calendar's timezone.
Resolve timestamp inputs to civil dates upstream using their declared timezone.
A timestamp or unknown projected type fails at load.

Calendar, column and target names are SQL identifiers. The calendar's internal
key must match its filename. The requested grain must have consecutive,
non-overlapping periods with validated ISO bounds and date values. Each
inclusive interval produces its declared `value`. A null or out-of-range date
drops the row. The definition hash includes the complete calendar file read at
load, including its version. The operation runs under strict authoring.

Use the reserved key `civil` to produce the first date of a civil period:

```yaml
calendar_period:
  - {column: jour, calendar: civil, grain: month, target: mois}
```

The target is a DATE for all five grains: `day`, ISO `week` (Monday), `month`,
`quarter` and `year`. Every row survives, including a NULL date, which produces
a NULL target. The same projected DATE requirement applies. The built-in
calendar has no version or file. A pipeline-relative `calendars/civil.yaml`
(including a dangling symlink) is refused without reading it. Inline civil
pipelines can omit `base_dir`. The definition hash includes `civil` and the grain.

A direct source-field `cast:date` feeding a named or civil period uses capability
`cast:date_identity` on every target. Skifer checks the source schema before
execution or publication, including for empty tables. TIMESTAMP, text and unknown
types are refused. A chain ending in `cast:date` cannot establish this identity;
use `to_date` for explicit parsing. Other casts retain their ordinary capability.

## Pipeline SQL compilation guardrails

The SQL compiler accepts a closed grammar for the type argument of a
`cast:type` operation. Scalar names are case-insensitive:

```text
string | varchar | char | int | integer | bigint | long | smallint | short
tinyint | byte | double | float | real | decimal | numeric | dec | boolean
bool | date | timestamp | timestamp_ntz | datetime | binary
```

Only `decimal`, `numeric`, `dec`, `varchar`, and `char` accept an integer
precision `(p)` or `(p,s)`. Composite types are `array<T>`, `map<K,V>`, and
`struct<field:T,...>`; field names are identifiers and types may nest at most
four levels. Whitespace is accepted between tokens. The compiler rebuilds the
type from parsed tokens, maps `datetime` to `timestamp`, and raises
`SqlCompilationError` for an unknown name, malformed type, forbidden character
or deeper nesting. Examples:

```yaml
select_final:
  - [amount, amount_decimal, ["cast:decimal(18,2)"]]
  - [attributes, attributes, ["cast:map<string,array<int>>"]]
```

Two join shapes are also refused on the compiled-SQL path instead of producing
silently different rows or columns:

- With several entries in `tables:`, every alias other than the join base must
  appear as `table_from` or `table_to` in `join:`. A table never joined is
  refused because the compiled SQL would otherwise ignore it. The Spark
  DataFrame path retains its historical behavior and emits a warning.
- A final `SELECT *` projection (`keep_all_columns: true`, or neither
  `select_final` nor `aggregate`) is refused when an `inner`, `left`, `right`,
  or `full` join uses differently named left and right keys. SQL keeps the
  right key while the DataFrame path drops it; declare `select_final:`
  explicitly. Same-name keys, `cross`, `left_semi`, and `left_anti` do not have
  this ambiguity.

---

## Pipeline row selection with `keep_rank`

This batch pipeline keeps the latest score per ticker and day. When two scores share
a timestamp, the smaller cycle ID wins.

```yaml
tables: [{name: scores}]
keep_rank:
  partition_by: [ticker, day]
  order_by: [[scored_at, desc]]
  tiebreak: [[cycle_id, asc]]
  k: 1
select_final: [[ticker, ticker], [day, day], [score, score]]
```

For the penultimate score, use the same ordering and set `k: 2`. A partition
with fewer than two rows then contributes no row. With `aggregate:` in place
of `select_final:`, the aggregation sees only the selected rows.

Ranking runs after joins, `where:`, `where_groups:` and `add_columns:`. All three
column lists must be non-empty. Use a simple column identifier once across the
three lists and specify `asc` or `desc` in each ordering pair. Declare enough
tiebreak columns to order tied rows uniquely. The loader checks the declaration.
Actual uniqueness depends on the data. The optional `k` defaults to 1 and must
be a positive integer. Booleans, unknown fields, streaming inputs and
`keep_all_columns: true` are refused. Provide an explicit projection or aggregation.
Missing source columns raise an error when the engine resolves the input.
The name `_skifer_keep_rank` is reserved for the intermediate row number.

Partition keys retain the target's native equality. Fabric places text keys
such as `'A'` and `'A '` in the same partition.

## File location

```
semantic_models/
├── semantic_catalog.yaml          ← lightweight index (auto-maintained)
├── kpi_orders.yaml                ← model key: kpi_orders
├── kpi_orders_erp.yaml            ← model key: kpi_orders_erp
├── kpi_inventory.yaml             ← model key: kpi_inventory
└── kpi_inventory_warehouse.yaml   ← model key: kpi_inventory_warehouse
```

The **model key** is a unique identifier (e.g. `"kpi_orders"`, `"kpi_orders_erp"`).
No longer uses `<model_name>/<split_value>` structure.

---

## Full YAML structure

```yaml
key: kpi_orders                            # unique model key
description: "Sales KPIs by channel, country and product category"
layer: gold                                # gold | silver | bronze
table: gold.fact_orders                    # fully-qualified table name
base_filter: "status = 'completed'"        # applied to every query
tags: [orders, revenue, ecommerce]
grain: [order]                             # optional semantic grain (entity names)
calendar: fiscal_fr                        # optional — enables period names (see below)

entities:
  - name: order
    type: primary
    key: order_id
  - name: customer
    type: foreign
    key: [customer_id, customer_source]

relationships:
  - name: orders_customer
    from_entity: customer
    to_model: customers
    to_entity: customer
    cardinality: many_to_one
    join_type: left
    verified_by_contract: false

dimensions:
  - name: channel
    sql: channel
    type: string
    description: "Sales channel (web, mobile, store)"

  - name: country
    sql: country
    type: string
    description: "Customer country (ISO code)"

  - name: order_date
    sql: order_date
    type: date
    description: "Order date"

metrics:
  - name: chiffre_affaires
    sql: amount_ttc
    type: sum
    description: "Revenue incl. VAT (EUR)"

  - name: nb_commandes
    sql: order_id
    type: count_distinct
    description: "Number of unique orders"

  - name: panier_moyen
    sql: amount_ttc
    type: avg
    description: "Average basket size (EUR)"

  - name: ca_web
    sql: amount_ttc
    type: sum
    description: "Revenue from web channel only"
    filters:
      - sql: "channel = 'web'"
```

---

## Field reference

### Model-level fields

| Field | Required | Type | Description |
|---|---|---|---|
| `key` | yes | string | Unique model key (e.g. `"kpi_orders"`, `"kpi_orders_erp"`) |
| `description` | yes | string | Human-readable description |
| `layer` | yes | string | Source layer: `gold`, `silver`, `bronze` |
| `table` | yes | string | Fully-qualified table name (e.g. `gold.fact_orders`) |
| `base_filter` | no | string | SQL WHERE clause applied to every query |
| `tags` | no | list | Tags used for catalog search and model selection |
| `grain` | no | list | Ordered list of semantic entity names defining the model grain |
| `entities` | no | list | Local entity definitions and ordered key columns |
| `relationships` | no | list | Declared semantic joins to other models |
| `calendar` | no | string | Key of a declared calendar in `calendars/<key>.yaml`, enabling named periods |
| `dimensions` | yes | list | List of dimension definitions |
| `metrics` | yes | list | List of metric definitions |

---

### Dimension fields

| Field | Required | Type | Description |
|---|---|---|---|
| `name` | yes | string | Dimension name used in `SemanticQuery.group_by` and `filters` |
| `sql` | yes | string | Column name or SQL expression (e.g. `year(order_date)`) |
| `type` | yes | string | Data type: `string`, `date`, `timestamp`, `integer`, `float` |
| `description` | no | string | Business description |

**Dimension `sql` examples:**

```yaml
- name: channel
  sql: channel           # direct column reference

- name: order_year
  sql: year(order_date)  # SQL expression

- name: country_upper
  sql: upper(country)    # function call

- name: revenue_bucket
  sql: "CASE WHEN amount_ttc > 1000 THEN 'premium' ELSE 'standard' END"
```

---

### Metric fields

| Field | Required | Type | Description |
|---|---|---|---|
| `name` | yes | string | Metric name used in `SemanticQuery.metrics` |
| `sql` | yes | string | Column or expression to aggregate — **without** the aggregate itself; `type` applies it |
| `type` | yes | string | Aggregation: `sum`, `count_distinct`, `count`, `avg`, `min`, `max` |
| `description` | no | string | Business description |
| `filters` | no | list | Inline filters (applied as CASE WHEN inside the aggregation) |
| `additivity` | no | string | `additive` (default), `semi_additive`, or `non_additive` |
| `non_additive_dimensions` | required for `semi_additive` | list | Dimensions the metric must not be summed across |

**Metric `type` to SQL mapping:**

| Type | Generated SQL |
|---|---|
| `sum` | `SUM(sql)` |
| `count_distinct` | `COUNT(DISTINCT sql)` |
| `count` | `COUNT(sql)` |
| `avg` | `AVG(sql)` |
| `min` | `MIN(sql)` |
| `max` | `MAX(sql)` |

`sql` is wrapped in the aggregate — it must **not** already contain one. `sql: SUM(amount_ttc)` with
`type: sum` compiles to `SUM(SUM(amount_ttc))` and fails at query time; the correct form is
`sql: amount_ttc` with `type: sum`. `SemanticValidator` rejects a `sql` that starts with
`SUM`/`COUNT`/`AVG`/`MIN`/`MAX`.

**Inline metric filters:**

```yaml
- name: ca_completed
  sql: amount_ttc
  type: sum
  description: "Revenue for completed orders only"
  filters:
    - sql: "status = 'completed'"

- name: ca_france
  sql: amount_ttc
  type: sum
  description: "Revenue in France only"
  filters:
    - sql: "country = 'France'"
    - sql: "status = 'completed'"   # multiple filters are ANDed
```

Inline filters are applied as `CASE WHEN` conditions:

```sql
SUM(CASE WHEN status = 'completed' THEN amount_ttc END) AS ca_completed
```

---

### Semantic domain fields

`grain`, `entities`, and `relationships` are optional. A legacy single-table
model without them remains valid.

#### `entities`

| Field | Required | Type | Description |
|---|---|---|---|
| `name` | yes | string | Stable semantic entity identifier |
| `type` | yes | string | `primary`, `foreign`, or `unique` |
| `key` | yes | string or list | One column name or an ordered composite key |

Composite keys preserve order exactly as declared. Every entity name and every
key column must match `^[A-Za-z_][A-Za-z0-9_]*$`.

#### `relationships`

| Field | Required | Type | Description |
|---|---|---|---|
| `name` | yes | string | Stable semantic relationship identifier |
| `from_entity` | yes | string | Local entity name |
| `to_model` | yes | string | Target semantic model key |
| `to_entity` | yes | string | Target entity name in `to_model` |
| `cardinality` | yes | string | `one_to_one`, `many_to_one`, `one_to_many`, `many_to_many`, or `unknown` |
| `join_type` | yes | string | `inner` or `left` only in v1 |
| `verified_by_contract` | no | boolean | Whether the join safety was certified from a contract/check |

`unknown` cardinality is not queryable: validation rejects it with an explicit
actionable error so ambiguous or unsafe joins fail closed.

#### Project-owned model extensions

For a model file `<stem>.yaml`, place `<stem>.extend.yaml` in the same directory.
Its required `extends` field names the model key, which can differ from the
filename. The only other fields are `entities` and `relationships`. Supply at
least one entry across the two lists. Each new entity has type `foreign` and
its ordered key consists of physical columns exposed by the model's dimensions.
Entity names must be unique among the merged entities. The same uniqueness
rule applies to relationship names. Use the relationship fields above and
set `from_entity` to an entity in the base model or the extension. An invalid
extension prevents the model from loading. [Example and validation command](semantic.md#adding-a-project-owned-join)

#### How relationships are planned

`SemanticPlanner` resolves a query of names into a join path before any SQL
exists. It refuses, with a message naming what to fix:

- no declared path between the metric and the dimension;
- more than one minimal path — the ambiguity is reported with both paths, never
  resolved by picking one;
- `many_to_many` or `unknown` cardinality in a metric query, each with its own
  cause so a declared `many_to_many` is not reported as undeclared.

#### Grain safety and fanout

A relationship duplicates rows of whichever side it is crossed **from** when that
side is the "one" side — which depends on the direction of travel, not on the
declared cardinality alone. Starting from the model that owns the metric, the
planner walks the join graph outward and refuses the first edge that fans:

| Situation | Verdict |
|---|---|
| Metric upstream of a `one_to_many` | refused — `Unsafe fanout: metric grain 'order' crosses one_to_many relationship 'order_lines'.` |
| Metric on the direct many-side of a `one_to_many` | allowed — computed at its own grain |
| Metric reached *beyond* a fanout, e.g. `orders -1:N-> lines -N:1-> products` | refused — the product measure repeats once per line |
| Metric on the one-side of a `many_to_one` | refused — its row repeats once per row of the many-side |
| Query with no metric at all | allowed — nothing to duplicate |

#### Metric additivity

- `additive` (default) — no restriction; a legacy metric without the key behaves
  exactly as before.
- `semi_additive` — must declare `non_additive_dimensions`; each listed dimension
  has to be pinned by the query, either in `group_by` or by an `eq` filter.
- `non_additive` — refused as soon as the plan contains a join, since a ratio or
  a distinct count does not survive a change of row multiplicity.

---

## Calendars — `calendars/<key>.yaml`

A fiscal period is resolved from a declared, versioned definition. It is never
computed in Python and never produced by the LLM, which only ever emits a period
*name*.

```yaml
key: fiscal_fr
version: "2024.1"
periods:
  - name: FY2024_Q3
    start: "2024-10-01"
    end: "2024-12-31"
```

A model opts in with `calendar: fiscal_fr`; `SemanticQuery.period` then resolves
to the declared bounds, and the calendar key and version are recorded on the
plan. Calendar files are loaded lazily and cached — none is opened at startup.

Fail-closed rules: `period` combined with `date_from`/`date_to` is refused as
ambiguous rather than silently preferring one; an unknown period name, a model
with no `calendar:`, and a `period` passed to a resolver built without a planner
are all explicit errors. Every date bound, declared or supplied, must parse as
`YYYY-MM-DD` before it can reach the SQL.

---

## semantic_catalog.yaml

The catalog is a lightweight index automatically maintained by `SemanticBuilder`.
The LLM only ever reads this file — never the full YAML.

```yaml
models:
  - key: kpi_orders.ecommerce
    file: kpi_orders/ecommerce.yaml
    layer: gold
    table: gold.fact_orders
    description: "Sales KPIs by channel, country and product category"
    tags: [gold, kpi_orders, ecommerce, orders, revenue]
    dimensions: [channel, country, category, brand, order_date]
    metrics: [chiffre_affaires, nb_commandes, panier_moyen, ca_web]
    entities: [order, customer]
    related_models: [customers]
    base_filter: "status = 'completed'"
    generated_at: "2024-01-15"
```

### Catalog field reference

| Field | Description |
|---|---|
| `key` | Unique model key (e.g. `"kpi_orders"`, `"kpi_orders_erp"`) |
| `file` | Relative path to the YAML file |
| `layer` | Source layer |
| `table` | Fully-qualified table name |
| `description` | Short description for model selection |
| `tags` | Tags for semantic search |
| `dimensions` | List of dimension names (for display only) |
| `metrics` | List of metric names (for display only) |
| `entities` | List of local entity names only (no keys or SQL) |
| `related_models` | Target model keys declared by relationships only |
| `base_filter` | Base filter (for display only) |
| `generated_at` | ISO date of last generation |

---

## Special character handling

YAML values that contain `:`, `#`, `[`, `]`, or quotes **must be double-quoted**:

```yaml
# ✅ Correct
description: "CA : chiffre d'affaires total"
base_filter: "status = 'completed'"
sql: "CASE WHEN amount_ttc > 1000 THEN 'premium' ELSE 'standard' END"

# ❌ Will cause YAML parse error
description: CA : chiffre d'affaires total
base_filter: status = 'completed'
```

`SemanticBuilder` enforces this rule in its LLM system prompt and re-tries up to 3 times on validation failure.

---

## Naming conventions

| Entity | Convention | Example |
|---|---|---|
| Model key | `snake_case` | `kpi_orders`, `kpi_orders_erp` |
| Dimension name | `snake_case` | `order_date`, `customer_segment` |
| Metric name | `snake_case` | `chiffre_affaires`, `nb_commandes` |
| Table | `layer.table_name` | `gold.fact_orders` |

Dimension and metric names are **enforced**, not merely conventional: they must
match `^[A-Za-z_][A-Za-z0-9_]*$` and `SemanticValidator` rejects anything else.
`QueryResolver` interpolates them directly as SQL aliases (`<expr> AS <name>`),
so a name containing spaces, punctuation or SQL syntax would be an injection
vector. Accents and dashes are not allowed in names — put them in `description`
or `synonyms` instead.

The same identifier rule also applies to semantic entity names, relationship
names, model keys referenced by relationships, and declared key columns. Those
values also reach generated SQL (aliases and join conditions), so they are part
of the same injection boundary.

---

## Authoring a model manually

You can write YAML models by hand without using `SemanticBuilder`. After writing, register the model in the catalog:

```python
from skifer.semantic.semantic import SemanticEngine

catalog_entry = {
    "key": "kpi_orders_manual",
    "file": "kpi_orders_manual.yaml",
    "layer": "gold",
    "table": "gold.fact_orders",
    "description": "Manually authored model",
    "tags": ["orders", "manual"],
    "dimensions": ["channel", "country"],
    "metrics": ["chiffre_affaires"],
    "base_filter": None,
    "generated_at": "2024-01-15",
}
SemanticEngine.update_catalog("semantic_models", catalog_entry)
```

### Jointures à clés composées et cardinalité

`keys: [[mois, mois], [entite, entite]]` déclare les paires de colonnes dans l’ordre.
La forme compacte à une clé reste valide. La cardinalité accepte `one_to_one`,
`many_to_one`, `one_to_many` et `many_to_many`. Un `check: required` exige au moins un côté « one ».
Chaque côté « one » est contrôlé après résolution, filtres et projection.
Le contrôle compte les groupes de clés répétées avant publication et ignore
toute ligne dont une des clés est NULL.
Le défaut est `none`. Le streaming ne permet pas de vérifier une unicité globale
avant la première écriture et refuse `required`.

Les appelants SQL externes exécutent les requêtes de `compile_join_checks`
avec le même dialecte et le même résolveur que `compile_select`. Chaque triplet
`(join, side, sql)` donne un SELECT de comptage. Appeler
`join.verify_count(side, count)` avant d'exécuter le SELECT de la jointure.

### Dépendance certifiée

Sur une table du catalogue, `depends_on: {data_product: revenu-net, version: 4.0.0}`
exige une promotion de cette table physique pour ce produit, à la même majeure et
à une version au moins égale. Le contrôle précède la lecture, y compris le clonage
interactif. Les connecteurs acceptent le registre via `pipeline.execute` ou
`pipeline.publish` (`certification_store=`). La publication certifiée utilise son
registre. Une dépendance exige le résolveur de la source effectivement lue.
En sandbox, le certificat utilise le même nom physique avant tout clonage.
La publication conserve dans le contrat aval la table, le produit, les versions exigée
et promue, et le hash de définition promu. Un DataFrame fourni par l'appelant ne
peut pas attester l'identité de la table.

### Métrique dérivée

Une métrique de type `derived` déclare `expr: revenu_net / NULLIF(nb_commandes, 0)`.
Les opérandes sont les métriques du même modèle et des littéraux décimaux.
Les opérateurs sont `+`, `-`, `*`, `/`, les parenthèses, `NULLIF(x, 0)` et
`COALESCE(x, littéral)`. Chaque composante est agrégée avant le calcul et
conserve ses restrictions de service. La division convertit le numérateur agrégé
en flottant, y compris lorsque les deux composantes sont entières. Une dérivée n'a pas d'additivité propre.
Les cycles, composantes inconnues et chaînes de plus de quatre dérivées sont
refusés au chargement. Les metric views refusent les dérivées.
