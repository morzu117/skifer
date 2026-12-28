# Services and local API

Plan 31 adds a transport-neutral application layer for local tools and a thin,
optional HTTP adapter. The service classes are the authority boundary: the CLI,
FastAPI routes, and future clients delegate to them instead of reproducing
validation, scope checks, serialization, or execution behavior.

## Install and run

FastAPI and Uvicorn are optional:

```bash
pip install -e ".[api]"

# Bind the project API to 127.0.0.1:8000.
skifer api serve --project . --port 8000

# Print a deterministic OpenAPI document without starting a server.
skifer api openapi --project .
```

The server always binds to `127.0.0.1`; the CLI does not expose a host option.
CORS accepts only `localhost` and `127.0.0.1` origins. `GET /health` returns the
constant `{"status": "ok"}` and contains no project data.

## Application services

`build_services(project_dir)` creates a `ServiceContainer` without opening a
Spark session. Its SQLite stores live in the project directory; semantic catalog
reads remain Spark-free until an execution session is connected.

| Service | Responsibility | Principal scopes |
|---|---|---|
| `ProjectService` | Open a project, inspect or write pipeline YAML, expose the JSON Schema and operation catalog, run coverage audit | `project:read`, `pipelines:write` |
| `RuleService` | Discover and inspect rules, build dependency graphs, generate snippets, persist rule files | `project:read`, `rules:write` |
| `SemanticService` | Browse models and check/write/promote managed semantic drafts | `models:read`, `pipelines:write` |
| `GovernanceService` | Contracts, data products, certifications, control totals, runs, dictionary, registry lineage and impact | `contracts:read`, `control_totals:read`, `lineage:read` |
| `QualityService` | Derived checks, report history, incident listing and transitions | `contracts:read`, `incidents:write` |
| `AgentService` | Conversational queries and builder-agent requests with allowlisted results | `query:execute`, `pipelines:write` |
| `ExecutionService` | Lazy runtime session, background jobs, cancellation, logs, bounded results | `execute:run` |

Every method receives a `RequestContext`. `require_scope()` checks an exact name
from `NAMED_SCOPES`; limits are hard refusals rather than silent clamps. DTOs are
converted to JSON-native values through explicit fields, not a generic dump of
internal objects.

For the local API, `LocalIdentity` obtains the subject from the local environment
and supplies a static set of local scopes. Request fields cannot add authority.
The `certification_override` scope is deliberately absent from both
`NAMED_SCOPES` and the local identity.

## Liaison et fournisseurs

Depuis Python, `open_binding(project_dir, *, provider=None, environ=None)` ouvre
une liaison à partir du `config.yaml` situé à la racine du projet de confiance.
Le plan 49 D5 réserve le choix de `project_dir` à l’opérateur au démarrage.
Ce chemin ne doit jamais provenir d’une requête, car `open_binding` exécute la
fabrique nommée dans le `config.yaml` de cette racine.
Le serveur local utilise cette même fonction au premier `POST /session/connect`.
Le catalogue reste consultable avant la connexion et après la déconnexion.

L’opérateur installe la fabrique dans l’environnement Python et la déclare dans
le fichier de démarrage. Par exemple, pour une fabrique du projet :

```yaml
providers:
  local:
    factory: my_project.providers:open_analytics
    options:
      schema: analytics
    environments: [dev, qa]
```

La sélection suit l’ordre `provider=`, puis `SKIFER_PROVIDER` dans le processus,
puis dans le `.env` non suivi à la racine. Avec un bloc `providers:`, la sélection
est obligatoire. Seules les clés déclarées sont admises. Les noms d’environnements
sont une déclaration facultative des étapes du fournisseur. L’ouverture ne sonde
aucun catalogue pour choisir le fournisseur. Les secrets viennent de l’environnement.
Le chargement du `.env` préserve les valeurs déjà présentes dans le processus.
Un projet qui fournit un `.env.template` y laisse le nom `SKIFER_PROVIDER` sans valeur.
L’argument de test `environ` remplace la source des variables du processus pour la
sélection et désactive leur écriture par la liaison.

La fabrique reçoit `**options` et renvoie un `Binding(connector, certification_store,
runtime=..., owned=...)`. Le connecteur fournit les contrats d’exécution et de
lecture bornée. `binding.resolve_destination(layer, table)` qualifie la destination
avec `connector.resolve_fqn`. Une fabrique peut fournir son propre appelable
`resolve_destination(layer, table)` pour appliquer sa convention de nommage.

```python
from skifer.services.binding import open_binding

binding = open_binding(project_dir)
try:
    result = binding.execution.execute_sql_with_metadata("SELECT 1 AS n")
    rows = binding.rows.fetch_rows(result.dataframe, 1)
finally:
    binding.close()
```

Par défaut, la fabrique prête ses ressources. Pour transférer leur gestion à la
liaison, elle passe leurs rappels de libération, par exemple `owned=[store.close]`.
`close()` les appelle une seule fois en ordre inverse. Lors d’un remplacement,
le propriétaire appelle `close()` sur l’ancienne liaison. Les appels ultérieurs
sur celle-ci, même via une méthode de connecteur déjà obtenue, lèvent
`BindingClosedError`. La connexion prêtée reste utilisable par son propriétaire.

Le verrou de chaque liaison sérialise ses opérations protégées. `close()` attend
la fin de l’opération en cours. Après fermeture, toute nouvelle lecture d’un
attribut de ressource via la liaison lève `BindingClosedError`. Un objet non
appelable obtenu avant la fermeture, tel qu’un client imbriqué, échappe à cette
protection une fois transmis à l’appelant.

Sans bloc `providers:` et sans sélection, l’appel explicite à `open_binding`
constitue la demande de démarrage Spark. Il utilise la fabrique d’exécution
historique avec le chemin du fichier de démarrage. La liaison partage son registre
SQLite avec le moteur, applique son suffixe de sandbox aux destinations et ferme
les stores créés à l’ouverture. Seule une session Spark en mode local est arrêtée.

Dans le projet généré, la fabrique du fournisseur Spark appelle
`skifer.services.binding.open_spark_binding(config_path)` avec le chemin de son
`config.yaml`. Cette fonction publique ouvre directement la liaison Spark
historique, y compris lorsque le projet déclare plusieurs fournisseurs.
Un appelant qui ouvre lui-même cette liaison doit la fermer avec `close()`.

## HTTP routes and scopes

Routes are thin adapters over the same container. Each business route declares
its scope through `Scope(...)`; the route modules do not import `SkiferEngine` or
the core runtime.

| Route group | Scope |
|---|---|
| `/project`, `/config`, read-only `/pipelines`, read-only `/rules`, `/me` | `project:read` |
| `PUT /pipelines/*`, semantic draft write/promote, `POST /agents/build` | `pipelines:write` |
| `PUT /rules/*` | `rules:write` |
| `/catalog` and `POST /semantic/check` | `models:read` |
| `POST /semantic/query` and `POST /agents/ask` | `query:execute` |
| contracts, data products, certifications, quality history/check definitions, incident reads | `contracts:read` |
| `GET /certifications/{dataset}/totals` | `control_totals:read` |
| `POST /certifications/{dataset}/verify` | `contracts:read` |
| lineage and dictionary | `lineage:read` |
| incident acknowledge/assign/resolve | `incidents:write` |
| `/session` and `/jobs` | `execute:run` |

Pipeline writes accept only resolved `.yaml` or `.yml` targets that no importable Python module in the project links to via a symlink.

Service errors have stable HTTP mappings. Unknown resources are not exposed as
raw Python exceptions; the explicit service error hierarchy determines the
public status and response code.

### Certified control totals

`GET /certifications/{dataset}/totals` returns a JSON object mapping every
expected entity to its total, including zero. The local operator has the
`control_totals:read` scope. The MCP interface exposes neither operation.

`POST /certifications/{dataset}/verify` accepts the observed mapping directly as
its JSON body, for example `{"A": 2, "B": 1}`. Keys must be unique declared
entities and values must be non-negative integers. Omitting an expected entity
or giving a different count yields `partial`. A successful comparison returns
only `dataset`, `certified_at` (ISO timestamp) and `verdict` (`complete` or
`partial`). The API returns HTTP 413 if the body exceeds 64 KiB or contains
more entries than expected entities. Other invalid observations return HTTP 400,
an absent scope returns 403, and unavailable certified counts return 503.
The service allows five comparisons per subject, dataset and promoted run.
Further comparisons return HTTP 429 with code `verification_budget_exhausted`.

```sh
skifer certification totals reports.revenu_net
skifer certification verify reports.revenu_net --observed observed.json
```

The commands use the configured provider’s certification store or the local
`.skifer_certification.db`. Use `--store PATH` for an explicit SQLite store.
Exit codes are 0 for totals or a complete match, 3 for a partial match, 1 for
an error and 2 for incorrect command usage.

## Async execution

Send `{}` to `POST /session/connect`. The operator supplies the project root and
provider at startup. An optional `config_path` must match the startup file
(`config.yaml` relative to the project root, or its absolute path). Supplying
another path or a non-null `force_env` returns HTTP 400 before opening a binding.
Connector sessions use the operator’s `default_env` (default `DEV`).
Spark sessions use the environment selected by the runtime.
Pipeline writes also refuse the operator’s `config.yaml` and `.env`.

Repeated connects reuse the current session ID. Semantic queries use the
binding’s connector and certification store. Spark jobs use its runtime and
read their publication outcome from the same store. A `run` requires its runtime
to publish to that registry. Connector-only sessions
refuse all four Spark job kinds with HTTP 503 and `SparkRuntimeRequired` before
starting a worker. A factory failure appears in `GET /session` as `failed` with
a named cause.

Use `DELETE /session` to disconnect and `POST /session/connect` to open a new
session. Closing or expiring a session invalidates its binding, including
retained calls, and releases owned resources. Idle expiry is checked on access.
A connect superseded during opening closes the obsolete binding.

Submit a Spark job and poll its result:

```text
POST /session/connect
POST /jobs                 {"kind": "run", "path": "schemas/gold/orders.yaml"}
GET  /jobs/{job_id}
GET  /jobs/{job_id}/logs?after=0
GET  /jobs/{job_id}/result
```

Supported job kinds are `preview`, `run`, `full_refresh`, and `check`. Version 1
allows one active job per project; a second submission is an explicit conflict.
The identifier minted at submission is passed to the engine, so
`job_id == run_id` throughout publication, certification, logs, and the final
`ResultView`.

`ResultView` is JSON-native and bounded. Depending on the job kind, it carries
rows and schema plus the monitor report, publication decision, quarantine
summary, or a failure. Cancellation uses the available Spark job-group
or job-tag mechanism; it does not create a second execution path.

## Metadata registry and cross-pipeline lineage

`DatasetRecord` stores the physical target, pipeline path, data-product and
contract identity, definition hash, owner, columns, latest run ID, and serialized
column-lineage graph. `SqliteMetadataStore` is the local backend and
`DeltaMetadataStore` is the Databricks backend. Upsert is idempotent for an
unchanged definition.

Indexing is static and opens no Spark session:

```bash
skifer index schemas/silver/orders.yaml --db .skifer_metadata.db
skifer dictionary catalog.silver.orders --db .skifer_metadata.db
skifer lineage catalog.silver.orders.customer_id --direction up --format json
skifer lineage catalog.silver.orders --direction down --format mermaid
```

`MetadataRegistryQuery` merges the stored graphs, rejects cycles, and follows
upstream or downstream column closures across pipeline boundaries. Its impact
report lists downstream datasets, columns, edges, and whether traversal hit the
configured depth bound. The same registry operations are available through
`GovernanceService`; dictionary and lineage have local API routes.

After a successful certified publication, metadata indexing attaches the same
run ID. Indexing and incident hooks are non-blocking: a registry failure emits a
warning but cannot change the publication decision.

## Governance coverage audit

The audit reports five Spark-free coverage metrics for pipeline YAML files:
`data_product`, `contract`, `structured_owner`, `field_descriptions`, and
`field_classification`. Invalid or unreadable files stay in the denominator and
are reported as unparsed.

```bash
skifer audit "schemas/**/*.yaml"
skifer audit "schemas/**/*.yaml" --json
skifer audit "schemas/**/*.yaml" --min-coverage 90
```

The command exits `2` when a non-empty audit falls below `--min-coverage`, which
makes the threshold directly usable in CI. See [pipeline governance metadata](yaml_spec.md#pipeline-governance-metadata-plan-31)
for the fields measured by the audit.
