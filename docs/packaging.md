# Packaging and connector contract

Skifer is published as several distributions from one source tree. Install the
distribution that owns the runtime or platform you use; the Python import namespace
remains `skifer` in every case.

## Which distribution to install

| Need or platform | Install | What it brings |
|---|---|---|
| Parse YAML, inspect capabilities, compile SQL | `pip install 'skifer-core[dialects]'` | The 12 Spark-free language modules, SQL dialect rendering and connector contracts |
| Governed semantic layer, agents and observability | `pip install skifer` | The governed layer and `skifer-core`, without an execution engine or PySpark |
| MCP server | `pip install 'skifer[mcp]'` | The governed layer plus the official MCP SDK |
| Local API | `pip install 'skifer[api]'` | The governed layer plus FastAPI and Uvicorn |
| Local PySpark and Delta | `pip install 'skifer-engine[spark]'` | The pipeline engine plus PySpark and Delta |
| Databricks Runtime notebook or job | `pip install skifer-engine` | The pipeline engine; the runtime supplies PySpark and Delta |
| Databricks SQL warehouse driver | `pip install skifer-databricks` | SQL DB-API driver and language core with dialects |
| Databricks SQL warehouse connector | `pip install skifer-databricks` | `skifer.databricks.warehouse.DatabricksWarehouseConnector` on a borrowed DB-API connection. Live evidence for reads, catalog inspection and ordinary views is recorded below. |
| ↳ Warehouse connector result cursor | | For statements returning rows, the caller owns the live cursor and releases its server handle with `connector.fetch_rows(result.dataframe, limit)` or `result.dataframe.close()`. |
| Databricks workspace helpers | `pip install 'skifer-databricks[services]'` | Workspace SDK, UC mirroring, metric views and query-history access; no MLflow or engine |
| Databricks Model Serving or Connect serverless | `pip install 'skifer-databricks[serving]'` | Workspace services, MLflow, OpenAI, Databricks Connect and bare `skifer-engine` |
| DuckDB | `pip install skifer-duckdb` | The external DuckDB connector and the language core |
| Governed reads on DuckDB | `pip install 'skifer-duckdb[semantic]'` | Connector plus the governed semantic layer |
| Certified publication on DuckDB (49.11 pilot) | `skifer-duckdb[certified]` from the connector branch | Install the Plan 49 core and governed distributions alongside the connector. The branch is pending PR. |
| Governed reads on a Databricks SQL warehouse | `pip install skifer skifer-databricks` | Semantic engine and warehouse connector |
| Certified publication on local Spark | `pip install skifer 'skifer-engine[spark]'` | Governed publisher and local Spark/Delta runtime |
| Snowflake | `pip install skifer-snowflake` | The external Snowflake connector and the language core |
| Microsoft Fabric Warehouse | `pip install skifer-fabric` | The external Fabric connector and the language core; **not yet published (Plan 48 D4: real Warehouse run 48.9 first)** |

The bare `skifer-engine` distribution deliberately has no `pyspark` or `delta-spark`
dependency. Its `[spark]` extra is for a classic local Spark runtime. Conversely,
`skifer-databricks[serving]` installs bare `skifer-engine`; Databricks Connect supplies
its compatible PySpark runtime. Never combine the serving extra with
`skifer-engine[spark]`.

The governed `skifer` distribution retains convenience extras (`[spark]`, `[engine]`,
`[databricks]`, and `[serving]`) that delegate to the distributions above. Direct
distribution names make deployment boundaries explicit and are used throughout this
guide.

For the DuckDB pilot, run the following in the connector checkout on
`feat/plan49-49.11-certified`. Set `SKIFER_CHECKOUT` to the Plan 49 Skifer checkout.
The second command keeps the local Skifer distributions installed by the first.
[Connector installation and certified example](https://github.com/morzu117/skifer-duckdb/blob/0fd9b7a/README.md#certified-publication)

```sh
python -m pip install "${SKIFER_CHECKOUT}/packaging/skifer-core[dialects]" "${SKIFER_CHECKOUT}/packaging/skifer" 'duckdb>=1.5.6,<3'
python -m pip install --no-deps -e '.[certified]'
```

## Qualified operations by surface

| Surface | Governed read evidence | Certified table publication |
|---|---|---|
| Local Spark/Delta | Semantic queries enforce certification on the datasets in the compiled plan. | `SparkCertifiedPublisher` passes the common kit. Target replacement and certification are separate writes (`atomic=False`). Serialize independent writers externally (`concurrent_writers=False`). |
| Databricks SQL warehouse | Board queries exercised row policy for two tenants. Ordinary views were created, replaced and read back outside caller transactions. | No qualified certified publisher. The connector also refuses ordinary table append and overwrite. [Warehouse integration](integrations/databricks_warehouse.md) |
| DuckDB | The installed-wheel test reopens the database read-only and checks the aggregate and the executed SQL hash. | The 49.11 pilot passed the full kit on DuckDB 1.5.6 and 2.0.1. `DuckDBCertifiedPublisher` commits replacement and certification together (`atomic=True`). Independent connections in one process arbitrate concurrent promotions (`concurrent_writers=True`). |

## SQL warehouse qualification

The caller supplies the open connection, catalog and schema and owns the connection throughout.
The connector reads the driver's `Cursor.query_id` after execution. An unavailable ID yields
`None`. Consume a query cursor with `fetch_rows(cursor, limit)` or close it directly.

| Capability | SQL warehouse qualification (Plan 49.6 C) |
|---|---|
| SQL execution, bounded rows and Unity Catalog inspection | Executed on the warehouse, including server-issued statement IDs and the Board semantic query |
| Ordinary view creation or replacement | Qualified outside caller transactions. A failed replacement preserves the existing rows and schema. The warehouse refuses view DDL inside a transaction. |
| Table append | Refused by the connector. Native INSERT preserved the target after a runtime error. The warehouse refused INSERT inside a caller transaction on a default Delta table. |
| Table overwrite | Refused by the connector. Native replacement preserved the target after a runtime error. The warehouse refused replacement DDL inside a caller transaction. |
| Caller transactions for writes | Unsupported on the qualified surface (`supports_caller_transactions = False`). Participation on `catalogManaged` tables remains unmeasured. |
| Table format | Delta observed after native append and overwrite. Neither connector mode qualifies for a format guarantee (`guarantees_table_format` returns `False`). |

Bounded reads preserve values delivered by the DB-API driver. The conversion depends on
the Python value returned by the driver, including its configured handling of complex types.

| Driver result or value | Value in Skifer rows |
|---|---|
| Named driver row | Dictionary via `asDict(recursive=True)`, including nested named rows |
| DB-API tuple | Dictionary keyed by column names from `cursor.description` |
| SQL NULL, boolean, integer, floating point, text, binary | Original Python value (`None`, `bool`, `int`, `float`, `str`, or driver binary value) |
| Decimal, date, timestamp | Original `Decimal`, `date`, or `datetime` with precision and timezone preserved as supplied |
| Lists and mappings | Native containers, with nested named rows converted by the driver's recursive conversion |

## Connector contract v1

The contract lives in `skifer.core.connector` and has no DataFrame or runtime
dependency. `CONTRACT_VERSION` is `1`; a connector declares its SQL dialect, supported
write modes and contract version with `ConnectorCapabilities`. The only write modes in
v1 are `overwrite` and `append`.

| Protocol | Required behavior |
|---|---|
| `ExecutionContract` | `execute_sql_with_metadata(sql)` returns `ExecutionResult`. Its `dataframe` is the native result object, `statement_id` is platform-issued or `None`, and `metadata` is connector-owned. |
| `RowsContract` | `fetch_rows(result, limit)` consumes a native result and returns at most `limit` dictionaries with string keys. A negative limit is refused before reading and the native resource is released on success or failure. |
| `CatalogContract` | `table_exists`, `columns`, and `resolve_fqn` accept literal, unquoted names of one to three non-empty parts. Quoting delimiters are refused; missing columns raise `LookupError`. |
| `PublicationContract` | `create_or_replace_view` and `write_table` accept one SELECT and publish atomically. Append requires exactly the target's column names; type checking is declared separately by the implementation. |

`ExecutionResult.dataframe` is intentionally native: a DuckDB relation, Snowflake or Fabric
cursor, or Spark DataFrame does not get wrapped into a lowest-common-denominator
DataFrame. Bounded conversion happens only through `RowsContract`.

The stateless helpers in `skifer.core.pipeline` are the shared orchestration layer:
`report()` evaluates the capability matrix, `compile()` resolves sources and renders the
connector's dialect, `execute()` returns the connector's `ExecutionResult`, and
`publish()` writes a table. Connector publication refuses governed `data_product`
pipelines, non-Delta sinks, `sink.schema`/`sink.table` target overrides, and
materializations other than `table`; those require `SkiferEngine`. The FQN passed
to `publish()` is the authoritative publication target.

For a versioned `data_product` table, the governed distribution also provides
`skifer.observability.certified_publisher.publish_certified(parsed, *, target_fqn, run_id, publisher, monitor, store)`.
Its optional `CertifiedPublisher` protocol sits outside connector contract v1.
Before staging, the entry checks policy and supported checks, calls
`publisher.require_store(store)` and reads the last promoted run for the target.
It validates the run’s immutable staging table, persists the complete report and
calls `commit_validated` with the expected predecessor, or quarantines a failed
critical check. An exception after staging triggers `discard_staging`.

The DuckDB pilot requires a file-backed database, an existing destination schema
and a `DuckDBCertificationStore` in the same file (pass `store=publisher.store`).
Its portable check profile supports `NullCheck`, `VolumeCheck` and `RowsPerEntityPeriodCheck`. Spark uses
its configured monitor and requires the publisher’s own store instance.

Publisher authors subclass `CertifiedPublicationConformance` in
`skifer.observability.certified_conformance`. The common cases exercise store
compatibility, staging cleanup, validation ownership and completeness, quarantine,
idempotent replay and predecessor conflicts. The atomic profile also probes visibility
from another connection and recovery after interruption. The concurrent profile
requires two independent writers racing on the same predecessor. See the
[governed publication example](observability.md) for the Spark call.

An explicit `sink: {type: delta}` is a physical format requirement during connector
publication: the connector must guarantee that the requested mode and destination write
or extend a Delta table, otherwise publication is refused before compilation or writing.
This is an optional connector capability outside the v1 protocols. To migrate YAML that
used `sink: {type: delta}` merely to mean “a table”, remove the `sink` block; `publish()`
will then write the connector's native table format and the supplied FQN remains sovereign.

### Précontrôle

Pour vérifier une action avant de l’exécuter, passez le pipeline et le dialecte à
`skifer capabilities`. L’action par défaut est `compile`. Pour `publish`, indiquez
le mode d’écriture. Par exemple, pour une projection qui arrondit un montant sur DuckDB,
lancez une première fois la commande pour lire la raison associée à `op:round`.
Si cette condition convient aux données traitées, acceptez-la pour cet appel.

```bash
skifer capabilities orders.yaml --target duckdb --action publish --mode append
skifer capabilities orders.yaml --target duckdb --action publish --mode append --accept op:round --json
```

En Python, `preflight(parsed, connector, action="publish", mode="append",
accepted_conditions=("op:round",))` utilise le dialecte, les noms de tables et
les modes déclarés par le connecteur. Le verdict d’auteur (`authoring_ok`) et le statut
de chaque capacité utilisée (`capabilities`) restent consultables même si la politique
d’auteur bloque le rendu. Le rapport expose les conditions et leurs
raisons dans `conditions`, les refus dans `blocking` et le SQL rendu dans `sql`
quand `ok` vaut vrai. L’acceptation vaut pour un seul appel. La compilation v1
continue de permettre les capacités conditionnelles.

`preflight` accède uniquement à `capabilities` et à `resolve_fqn` sur le connecteur.
Le contrat de `resolve_fqn` impose une résolution littérale du nom de la source, sans
requête. Une implémentation qui interroge un catalogue sort de ce contrat.

`preflight` ne reçoit aucun nom pleinement qualifié (FQN) de destination. Les refus
statiques de `publish` sont indépendants de ce nom. Les contrôles qui dépendent de la
cible figurent dans `requires_destination`, notamment les droits d’écriture, le format
d’une table existante et la garantie Delta lorsque le pipeline déclare `sink: {type: delta}`.

La CLI travaille hors connexion avec les noms du YAML et les modes du contrat v1.
Le verdict statique vérifie la politique d’auteur, les capacités et le rendu SQL.
Pour publier, il reste à vérifier sur la liaison réelle le mode pris en charge,
les droits d’écriture, l’existence et le format de la cible. Une déclaration
`sink: {type: delta}` exige en plus la garantie de format du connecteur pour cette
écriture. Le champ `requires_destination` énumère les contrôles de destination.
La commande sort avec le code `0` pour un verdict statique favorable, `2` pour
un blocage et `1` pour une erreur technique.

### Publication transactions

A connector chooses exactly one declaration, and documents it:

| Platform behavior | `supports_caller_transactions` | `joins_caller_transaction` | Required publication behavior |
|---|---:|---:|---|
| Joins a caller transaction | `true` | `true` | Participate without committing; caller rollback removes the publication. |
| Refuses a caller transaction | `true` | `false` | Refuse before changing either the target or the caller's transaction. |
| No caller-side multi-statement transactions | `false` | `false` | Preserve publication atomicity: failure leaves the previous object unchanged. |

The combination `supports_caller_transactions=false` and
`joins_caller_transaction=true` is invalid. A connector never commits a transaction
opened by its caller.

## Writing a connector

Depend on the language distribution, normally with dialect rendering:

```toml
[project]
dependencies = [
  "skifer-core[dialects]",
  "your-database-driver>=1",
]
```

Then implement the four structural protocols on one connector object. The following is
an illustrative skeleton, not a runnable connector: construction of `self.connection`
and its lifecycle are deliberately omitted.

```python
from skifer.core.connector import (
    ColumnInfo,
    ConnectorCapabilities,
    ExecutionResult,
)


class ExampleConnector:
    capabilities = ConnectorCapabilities(
        dialect="duckdb",
        writes=frozenset({"overwrite", "append"}),
    )

    def execute_sql_with_metadata(self, sql: str) -> ExecutionResult:
        result = self.connection.sql(sql)
        return ExecutionResult(result, statement_id=None, metadata={"dialect": "duckdb"})

    def fetch_rows(self, result, limit: int) -> list[dict]:
        if limit < 0:
            raise ValueError("limit must be non-negative")
        # Convert no more than limit rows and release/consume result here.
        ...

    def resolve_fqn(self, name: str) -> str: ...
    def table_exists(self, fqn: str) -> bool: ...
    def columns(self, fqn: str) -> list[ColumnInfo]: ...
    def create_or_replace_view(self, fqn: str, select_sql: str) -> None: ...
    def write_table(self, fqn: str, select_sql: str, mode: str) -> None: ...
```

Validate every object name as data before quoting it, validate that publication input is
exactly one SELECT, and reject an unsupported mode before any mutation. Do not invent a
statement ID, implicitly create namespaces or hide an unbounded fetch behind
`fetch_rows`.

### Run the conformance kit

`skifer.testing.ConnectorConformance` is a runner-independent suite made only of
explicit checks and `try`/`except`. Its checks remain active under optimized Python
(`python -O`). Subclass it in the connector repository; pytest can collect the
inherited checks directly:

```python
from skifer.testing import ConnectorConformance


class TestExampleConnector(ConnectorConformance):
    append_checks_types = True
    supports_caller_transactions = True
    joins_caller_transaction = False

    def make_connector(self):
        return ExampleConnector.for_disposable_namespace()
```

`for_disposable_namespace()` is an illustrative factory placeholder, not a method
defined by this skeleton; implement the equivalent setup in the connector repository.
`make_connector()` must return a fresh connector pointed at a disposable namespace. The
suite checks all four protocols, v1 capabilities, literal FQNs, catalog behavior,
overwrite/append semantics, exact append columns, optional type validation, SELECT-only
publication, atomicity and the declared transaction mode, platform-issued statement
IDs, bounded rows and resource cleanup. Run it alongside the connector's own dialect
and live-integration tests; structural protocol conformance alone is not proof of SQL
result parity.

## Recette sur wheels installés

`python scripts/check_wheels.py --manifest wheel-manifest.json` builds four
candidate wheels, then installs two fresh environments outside the checkout.
Pip resolves the dependencies of each local wheel and the pinned Git connector.

1. With `skifer-core[dialects]` and `skifer-duckdb`, the recipe parses a YAML
   projection and filter, compiles and executes the SELECT, reads at most one row
   through `RowsContract`, and publishes a DuckDB table through `core.pipeline.publish`.
2. The second environment adds the governed wheel with its `semantic-full` extra
   and requests the connector's `semantic` extra. It reopens the same database
   read-only and queries the published table through `query_with_evidence`.
   The total must include both published rows, and the evidence hash must match
   the SQL observed at execution. The probe checks that `pyspark`, `delta`,
   `mlflow` and `databricks` are absent from the loaded modules.

**Empreintes, jamais un numéro de version.** Before running either workload, the
recipe compares pip's installed archive fingerprints with the SHA-256 digests
of the candidate files, verifies the connector's installed Git commit, and
rejects unexpected Skifer distributions. In particular, the first environment
excludes the governed wheel and both exclude the engine.

Download `wheel-manifest` from the CI job or read the local JSON file.
`git_sha` identifies the Skifer checkout, `connector_sha` the connector revision,
and `wheels_sha256` the exact four archives. `versions` records Python, DuckDB
and sqlglot separately for each environment. Without `--manifest`, the script
prints the location of `manifest.json` under `--keep DIR` or a temporary directory.

### Qualification sur une surface réelle

Marquer chaque test qui exerce le service réel avec `@pytest.mark.live("warehouse")`
pour Databricks SQL warehouse (49.6), `@pytest.mark.live("snowflake")` ou
`@pytest.mark.live("fabric")`. Dans le job de qualification, lancer par exemple
`SKIFER_LIVE_QUALIFICATION=warehouse python -m pytest tests/ -m live`.
Au moins un test marqué pour cette surface doit réussir. Si la sélection est
vide, si tous ses tests sont sautés ou si seule une autre surface réussit, la
session échoue avec `Live qualification did not execute: warehouse`. En dehors
de ces jobs, laisser la variable absente pour conserver le comportement de pytest.
La garde vérifie uniquement qu’au moins un test marqué `live(<surface>)` a réussi : même un test vide la satisfait.
Chaque test doit appeler la surface et vérifier un identifiant qu’elle a émis, comme le `statement_id` renvoyé par le warehouse que vérifiera le test de 49.6.
