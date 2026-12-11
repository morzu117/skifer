# Plan 49 — Skifer agnostique de la plateforme : même contrat pour Databricks, composition neutre, gouvernance portable

| | |
|---|---|
| **Statut** | Proposé le 4 décembre 2026. Décisions D1 – D7 arbitrées le même jour (recommandations retenues, §5). Aucun code n'est écrit ; le lancement de l'implémentation reste à déclencher par Julien. |
| **Branche du plan** | `docs/plan49-platform-agnostic` (depuis `main` @ `1678fc8`) |
| **Dépôts touchés** | `skifer` (cœur, couche gouvernée, wheel `skifer-databricks`), `skifer-duckdb` (49.11) |
| **Suite de** | [Plan 46](46_multi_platform_plan.md), [Plan 47](47_wheel_boundaries_plan.md), [Plan 48](48_fabric_plan.md), [ADR 0001](../adr/0001-sql-first-multi-platform.md) |
| **Dépend de** | Un SQL warehouse Databricks réel pour 49.6. Rien d'autre : Snowflake et Fabric gardent leurs propres points (46.6, 48.9). |
| **Élaboration** | Binôme Claude + Codex (`gpt-6.2-astra`, effort high, lecture seule), trois tours : deux propositions indépendantes, une contre-revue croisée, une convergence, sans désaccord résiduel. |

## 1. Contexte

Les Plans 46 à 48 ont donné à Skifer un langage sans Spark (`skifer-core`), un contrat de
connecteur v1, un kit de conformité, quatre distributions et trois cibles SQL hors Databricks.
La question posée le 4 décembre 2026 est celle du **rang** : pourquoi Databricks n'est-il pas un
connecteur comme les autres ?

La réponse mesurée tient en trois phrases. Le langage est déjà neutre. Databricks n'est atteint
que par une session Spark (`SparkConnector` dans `skifer-engine`), jamais par un connecteur mince.
Et tout ce qui fait la valeur de la couche gouvernée au-delà de la lecture — publication
certifiée, quarantaine, API locale connectée, commandes `candidates` et `knowledge` — exige
encore `SkiferEngine`.

Ce plan ne cherche pas la symétrie pour elle-même. Il vise un résultat observable : **le même
YAML et le même modèle sémantique, sur DuckDB, sur Spark et sur un SQL warehouse Databricks
réel, avec la même décision de gouvernance** ; seuls changent la connexion, la résolution des
noms physiques et les capacités déclarées.

## 2. Constats mesurés le 4 décembre 2026

Lecture du code sur `origin/main` @ `1678fc8`. **Rien n'a été exécuté** pour établir ces
constats, sauf mention contraire ; le §16 liste ceux qu'un brief doit rejouer en premier.

### 2.1 Trois défauts du produit actuel, indépendants de l'agnosticisme

| Défaut | Où | Effet |
|---|---|---|
| **La création de vue ne recontrôle pas les datasets joints.** | `semantic/semantic.py`, `create_view()` rappelle `enforce_certification_gate(..., deps=deps)` avec les dépendances du précontrôle ; `query_with_evidence()` passe `_plan_dependencies(resolved, model)`. | Une vue sur deux modèles joints est créée alors qu'une source jointe n'est pas certifiée — fail-open, sur Databricks aujourd'hui. |
| **La reprise promeut un run dont les checks n'ont pas fini d'être enregistrés.** | `observability/publication.py`, `resume()` → `promote_staging()` : exige l'état `STAGED`/`PROMOTING` et l'absence d'échec critique **enregistré**. | Un crash entre `STAGED` et l'enregistrement des résultats, puis une reprise, publie des données non contrôlées. |
| **`sink.type: delta` est accepté pour toute cible.** | `core/pipeline.py`, `publish()` ne refuse que `sink.type != "delta"`. | Sur DuckDB, une table native satisfait à tort une demande explicite de Delta. Sur Spark, `append` passe par `insertInto` sans vérifier le format de la table existante. |

### 2.2 Asymétries entre Databricks et les autres cibles

| Axe | DuckDB / Snowflake / Fabric | Databricks |
|---|---|---|
| Accès aux données | Connecteur mince, connexion injectée | Session Spark uniquement (JVM ou Databricks Connect) |
| Dépend de | `skifer-core[dialects]` ; `skifer` par l'extra `semantic` | `skifer-engine` et `skifer-databricks` dépendent de `skifer` |
| Dialecte | Inféré de rien : à passer à la main | Défaut `"databricks"` à cinq endroits |
| Publication certifiée | Refusée (Plan 47 D5) | Disponible par `SkiferEngine` |
| API locale connectée, `candidates`, `knowledge sync` | Indisponibles | Disponibles |

### 2.3 Couplages de la couche gouvernée

- **Checks.** `DataContract.evaluate(backend, fqn)` appelle `backend.sql(query).collect()` avec
  du Spark SQL écrit à la main (backticks, `COUNT(DISTINCT a, b)` dans `UniqueCheck`).
  `LoadFreshnessCheck` consulte un registre et une horloge, `SchemaDriftCheck` un schéma,
  `CustomSqlCheck` du SQL d'auteur : ils ne se ramènent pas tous à « une requête, une ligne ».
- **Publication certifiée.** `PublicationCoordinator` appelle six primitives du backend
  (`write_staging`, `read_staging`, `write_table`, `drop_staging`, `tag_row_violations`,
  `list_columns`). `PROMOTING`, l'écriture de la cible et `PROMOTED` sont **trois effets
  successifs** : le chemin Spark actuel n'est pas atomique entre la cible et le registre.
- **Contrat v1.** Ni suppression de table ni création de namespace ; la création implicite est
  interdite. `_skifer_staging` et `_skifer_quarantine` n'ont pas de propriétaire côté connecteur.
- **Stores.** Quatre `Delta*Store` passent par le port `observability/store_backend.py` ;
  `DeltaMetadataStore` et `DeltaHistoryStore` font encore `backend.spark` (dette nommée du
  Plan 47, D1).
- **Certificats.** `SemanticEngine._get_certification()` cherche d'abord le nom physique, puis
  retombe sur le nom du modèle : deux catalogues portant le même `schema.table` peuvent se
  prêter un certificat.

### 2.4 Composition

- `skifer mcp serve` est **déjà neutre** : `mcp/config.py` nomme une fabrique de service
  (cible d'import), `mcp/runtime.py` l'appelle.
- `services/container.py` construit le moteur sémantique sur un `_CatalogOnlyCore` dont
  `_get_backend()` lève, et, séparément, un `ExecutionService`. Connecter une session ne donne
  donc pas son backend au service sémantique.
- `ExecutionService` accepte une `engine_factory`, mais sa fabrique par défaut construit
  `SkiferEngine`. La route `POST /session/connect` accepte un `config_path` **dans la requête**.
- `cli.py` construit `SkiferEngine(config_path=…)` pour cinq commandes `candidates`, pour
  `knowledge sync` et pour `analyze parity`. Les commandes `candidates` lisent
  `core._context.env_config()`.

### 2.5 Distribution

- PyPI porte `skifer`, `skifer-core`, `skifer-engine`, `skifer-databricks` en 4.2.0, **coupée
  81 commits avant `main`** : les frontières de wheels du Plan 47 et la cible Fabric ne sont pas
  publiées. `skifer-duckdb`, `skifer-snowflake`, `skifer-fabric` ne sont pas sur PyPI
  (vérifié par requête à l'index le 4 décembre 2026).
- Le dépôt `morzu117/skifer-engine` est un squelette (dernier push le 9 novembre 2026) ; le
  wheel est construit depuis ce dépôt, contrairement à ce que prévoit l'ADR 0001.

### 2.6 Rayon d'impact (index structurel — un plancher, pas un périmètre)

`codegraph impact`, en symboles affectés : `DataContract` 153, `PublicationCoordinator` 102,
`DeltaCertificationStore` 60, `DataMonitor` 55, `capability` 42, `DatabricksProvider` 28,
`get_clean_username` 22, `SemanticEngine.from_backend` 16, `PublicationContract` 10,
`core.pipeline.publish` 6. Les flux pilotés par YAML (extraction des checks, matrice) ne sont pas
vus par l'index.

## 3. Ce que « agnostique » veut dire ici

### 3.1 Critères d'acceptation

| # | Propriété | Preuve exigée | Point |
|---|---|---|---|
| A1 | **Le langage a un sens commun.** | Même YAML, mêmes données typées : Spark DataFrame, Spark SQL compilé, cible. Comparaison des noms, valeurs, `NULL` et multiplicités ; ordre et types des colonnes éprouvés à part là où la publication les engage. | 49.3 |
| A2 | **Un refus précède l'effet qu'il interdit.** | Clé inconnue, opération refusée, rendu infidèle ou mode absent : erreur nommant cible et motif, et un espion constate zéro appel d'exécution ou d'écriture. | 49.2, 49.5 |
| A3 | **La gouvernance porte sur les objets réellement lus ou écrits.** | Deux modèles joints, racine seule certifiée : requête **et** vue refusées sous `enforce`. Deux catalogues homonymes : aucun prêt de certificat. | 49.0, 49.4 |
| A4 | **L'utilisateur choisit ses dépendances.** | Depuis des wheels installés hors checkout : le connecteur minimal exécute sans `skifer` ; avec l'extra sémantique il interroge sans `skifer-engine`, sans JVM, sans SDK Databricks. | 49.3 |
| A5 | **Databricks passe par le même contrat.** | Un connecteur SQL warehouse passe `ConnectorConformance` sur un warehouse réel et le parcours installé sans moteur. | 49.6 |
| A6 | **Les entrées du produit ne supposent pas Spark.** | Une requête traverse l'API locale sur DuckDB sans `skifer-engine` ; chaque commande `candidates` / `knowledge` réussit ou nomme la capacité manquante, sans lancer Spark. | 49.7, 49.8 |
| A7 | **La publication certifiée est prouvée là où elle est promise.** | Un kit partagé éprouve dernière bonne cible, complétude des checks, quarantaine, reprise et courses ; DuckDB passe le profil atomique. | 49.10, 49.11 |
| A8 | **Databricks ne régresse pas.** | Les appels publics historiques passent ; le SQL Databricks épinglé reste identique octet pour octet ; chaque fermeture d'un cas incorrect est nommée et testée. | tous |

### 3.2 Ce qui reste légitimement spécifique

- **Règles et loaders Python** : Spark seulement (décision du 23 novembre 2026, non rouverte).
- **Streaming, checkpoints, CDC, materialized views, Smart Sandbox et clone** : garanties natives
  du runtime Spark.
- **Metric views Unity Catalog, Genie, tags UC, `system.query.history`, Model Serving** :
  services Databricks. Une vue SQL ordinaire, une MV et une metric view sont trois contrats.
- **Aucun DataFrame universel** : `RowsContract` suffit aux lectures bornées.

### 3.3 Ce que ce plan refuse de faire

- Remplacer `databricks` par un dialecte « ansi » : cela casserait un rendu historique épinglé.
- Déprécier `from_backend(execute_sql_only)` ou les défauts `databricks` : Board s'en sert et
  aucune requête n'y gagne.
- Déménager en bloc les imports paresseux restants (`DatabricksProvider` fonctionne avec
  `host` + `token` sans SDK ; `environment.py` sert aussi l'identité locale) : la liste reste
  fermée et testée.
- Étendre le contrat v1 d'une suppression de table, ou bâtir un store générique sur
  `write_table(..., "append")` : ni l'un ni l'autre ne couvre une panne entre le remplacement de
  la cible et l'inscription du certificat.
- Découvrir les plateformes par entry points, ou déplacer du code vers d'autres dépôts.

## 4. Architecture cible

Deux axes, et non une liste de plateformes : **runtime** (connecteur SQL mince | moteur Spark
DataFrame) × **plateforme** (Databricks, Fabric, Snowflake, DuckDB, local). Databricks a deux
transports pour un même dialecte ; Fabric a plusieurs surfaces.

| Composant | Responsabilité | Change dans ce plan |
|---|---|---|
| `skifer-core` | YAML, IR, compilation, rendu de dialecte, matrice, contrat v1, kit, orchestration SQL sans état | `preflight()` ; garantie de format de `sink` |
| `skifer` | Sémantique, politiques, certification, preuves, incidents, services, CLI. Reçoit un connecteur et un registre de certification injectés. | Vue par le contrat ; liaison active ; protocole optionnel `CertifiedPublisher` et son kit |
| `skifer-engine` | Runtime Spark : `SkiferEngine`, `SparkConnector`, règles Python, streaming, Delta | Aucun déplacement ; adaptateur du chemin certifié historique |
| `skifer-databricks` | Services workspace et UC ; `[serving]` | **Connecteur SQL warehouse** (contrat v1, sans Spark) |
| `skifer-duckdb`, `skifer-snowflake`, `skifer-fabric` | Connexion, noms physiques, catalogue, transactions | `skifer-duckdb` : premier profil de publication certifiée |

Un seul `src/` pour les quatre wheels : l'appartenance au wheel et les contrats d'import sont
les frontières qui comptent.

## 5. Décisions (arbitrées le 4 décembre 2026)

Julien a retenu les sept recommandations du binôme le 4 décembre 2026. Elles sont arrêtées :
un brief ne les rouvre pas, et s'arrête s'il rencontre une question de conception qu'elles ne
couvrent pas. Les points marqués « ⚖ » sont ceux qui appliquent une de ces décisions. Deux
décisions du Plan 47 sont rouvertes par là même : **sa D5**, de façon ciblée (D6 ci-dessous),
et **sa D7** (D1 ci-dessous).

| # | Question | Décision retenue | Alternative écartée et conséquence | Concerne |
|---|---|---|---|---|
| **D1** | Que veut dire « Databricks au même rang », et comment le connecteur warehouse est-il distribué ? | Même contrat, même kit, warehouse réel, installation sans moteur. **Base de `skifer-databricks` inversée** : option (b) du §5.1. | Options (a) et (c) du §5.1. | 49.6 |
| **D2** | Que signifie `sink.type: delta` ? | Une **garantie physique**, vérifiée pour le mode et la destination. Migration documentée : retirer `sink` pour demander une table native. | En faire un synonyme de « table » garde la compatibilité apparente mais écrit dans un autre format que celui demandé. | 49.2 |
| **D3** | Que fait-on d'une capacité `conditional` ? | La compilation et les usages v1 restent permis. Le nouveau parcours **strict** exige une acceptation nominative par appel, qui ne modifie jamais la matrice. | Imposer le strict partout rompt les campagnes de qualification ; exécuter en silence donne à une divergence connue le statut d'une opération portable. | 49.5 |
| **D4** | Deux connecteurs pour le dialecte `databricks` ? | **Oui**, avec addendum à l'ADR 0001 : session Spark et warehouse sont deux transports aux garanties différentes. Parité à trois voies épinglée entre eux. | Un seul connecteur (`SparkConnector`) : Board, MCP et l'API restent tributaires d'une session Spark. | 49.6 |
| **D5** | Comment l'API locale et la CLI choisissent-elles leur liaison ? | Une **cible d'import choisie au démarrage par l'opérateur**, sur le modèle de la fabrique MCP ; jamais par la requête, y compris via `config_path`. Pas d'entry points. | Garder l'injection dans la seule API Python : moins de chargement dynamique, mais la CLI reste tributaire d'un lanceur sur mesure. | 49.7, 49.8 |
| **D6** | Rouvrir la D5 du Plan 47 (`data_product` hors `SkiferEngine`) ? | **Oui, de façon ciblée** : une entrée gouvernée facultative, par un protocole optionnel prouvé par un kit. `core.pipeline.publish` garde son refus. | Ne pas rouvrir : annoncer « lecture gouvernée multibase, publication certifiée Spark seulement ». | 49.10, 49.11 |
| **D7** | Exiger de Spark la même atomicité cible/certificat que du pilote ? | **Non.** Publier séparément les garanties prouvées par surface ; DuckDB est le premier profil atomique. | L'exiger ajoute au runtime historique un chantier de transaction et de registre, à estimer comme tel. **C'est le choix qui pèse le plus sur le coût.** | 49.10 |

### 5.1 D1 — distribution du connecteur warehouse

Trois options étaient ouvertes. **L'option (b) est retenue** ; la D7 du Plan 47 est rouverte
en conséquence.

| Option | `pip install skifer-databricks` apporte | Coût |
|---|---|---|
| **(a)** Extra `skifer-databricks[sql]` | Services UC + SDK ; le connecteur est un extra | Aucun changement de base ; mais le connecteur dépend transitivement de `skifer` et du SDK — Databricks reste « plus lourd » que Snowflake. |
| **(b)** Base inversée — **retenue** | **Le connecteur seul** (`skifer-core[dialects]` + pilote DB-API en dépendance de base) ; services dans `[services]` (`skifer` + SDK) ; `[serving]` reprend explicitement les dépendances de services qu'il recevait de la base ; `skifer[databricks]` → `skifer-databricks[services]` | Rouvre la D7 du Plan 47. À faire **avant** la prochaine release pour ne rompre qu'une fois : les frontières du Plan 47 ne sont pas encore publiées, et la 4.2.0 publiée plaçait déjà MLflow et Connect en base. Note de migration pour les utilisateurs directs. |
| **(c)** Wheel distinct | Inchangé ; un cinquième wheel porte le connecteur | Un nom PyPI de plus, définitif. |

L'option (b) **dépasse un changement de métadonnées** : `semantic/metric_views.py` importe le
résolveur gouverné au chargement. L'import du connecteur doit donc rester indépendant des
services, et une demande de service sans ses dépendances doit nommer l'extra `[services]`.

## 6. Règles communes à tous les briefs

Celles des Plans 47 §4 et 48 §4, inchangées : un point = un brief = un commit ; insertion-only ;
aucun bump de version ; aucun push, PR ou merge sans accord explicite ; gate **complet** après
chaque point (`pytest tests/ -x --tb=short && ruff check src/`, `lint-imports`,
`python scripts/check_wheels.py` quand le packaging bouge, `mkdocs build --strict` quand
`docs/` bouge) ; un échec pré-existant se prouve sur la base ; un agent de dev à la fois.
S'y ajoutent :

- **Chaque modification de `src/` porte son test et son entrée `CHANGELOG.md`.**
- **Un refus se teste par l'absence d'effet** : espion à zéro appel, destination inchangée.
- **Une capacité ne devient `Supported` que par un cas exécuté sur la surface concernée.** Le
  SQL qui se rend, le connecteur qui respecte son contrat et le moteur qui produit le résultat
  sont trois preuves distinctes.
- **Aucun secret** dans le dépôt, les logs, les goldens ni les messages d'erreur.
- **Le premier acte d'un brief est de rejouer le constat qu'il corrige** (§16).
- **Les listes de tests et les extraits de ce plan sont un minimum, pas un inventaire.** La
  référence exhaustive d'un comportement à préserver est le code et les tests existants,
  désignés par leur chemin ; aucun exemple du plan ne la remplace.
- **Le brief prime sur le plan quand il est plus précis**, tests compris. Un point non fait est
  un écart à déclarer, jamais une conformité au plan ; le compte rendu porte une table
  « point du brief → fait / écart ».
- **Un point qui touche plus d'une dizaine de fichiers dans plusieurs paquets se coupe en deux
  briefs** à une frontière naturelle (49.4, 49.7 et 49.8 sont les candidats), chacun avec son
  commit et son compte rendu.
- **Un jalon n'est atteint que par son parcours de bout en bout**, joué depuis les wheels
  installés — pas par la somme de points verts un à un.

## 7. Lot 0 — Correctifs du produit actuel (publiables seuls)

### 49.0 — Fermer le défaut de certification des vues (M, 3 à 5 h) · indépendant

**Fichiers.** `src/skifer/semantic/semantic.py`, `tests/test_semantic_certification_gate.py`,
`CHANGELOG.md`.

**Spécification.** `create_view()` précontrôle la racine, compile avec le contexte
consommateur, puis recontrôle `_plan_dependencies(resolved, model)` juste avant le DDL — le
même enchaînement que `query_with_evidence()`, mutualisé plutôt que recopié. En mode `off`,
zéro lecture du registre, comme aujourd'hui. Une vue persistante dont le plan incorpore une
identité individuelle est refusée avant DDL :
`PublicationRefused("A persistent view cannot capture a consumer row policy")`. Signature,
FQN retourné, suffixe sandbox et commentaire de provenance inchangés.

**Tests.** `test_joined_uncertified_source_blocks_view_before_ddl`,
`test_view_rechecks_certification_after_compile`,
`test_persistent_view_refuses_consumer_row_policy`.

**Terminé quand** une source jointe décertifiée entraîne zéro DDL, et que les tests existants
des vues Databricks autorisées (nom, SQL, provenance) restent verts.

### 49.1 — Exiger une validation complète à la reprise (M, 5 à 8 h) · indépendant

**Fichiers.** `src/skifer/observability/{publication,certification_store}.py`,
`tests/test_{certified_publication,certification_store}.py`, `CHANGELOG.md`.

**Spécification.** Pour chaque `run_id`, persister le manifeste des checks attendus, l'identité
du staging, le hash de définition et un **marqueur de fin** posé après persistance des
résultats. La garde vit dans `promote_staging()` lui-même, pas dans ses appelants : identités
concordantes et tous les résultats attendus présents, y compris le cas explicite « zéro
check ». Sinon : `ValueError("Validation incomplete for run '…'")`. Un run ancien, sans
marqueur, n'est revalidé que si le staging et la spécification exacte des contrôles sont encore
vérifiables ; un run terminal reste idempotent.

**Tests.** Crash injecté après `STAGED`, au milieu des résultats, après validation, après
écriture de la cible ; run ancien sans marqueur ; run déjà `PROMOTED`. Les tests qui promeuvent
aujourd'hui un simple `STAGED` sont adaptés **explicitement**, chacun avec sa raison.

**Risque.** Rendre irrécupérables des runs en cours au moment de la mise à jour : la
revalidation depuis le staging est le chemin de sortie, et il est testé.

### 49.2 ⚖ D2 — Donner à `sink.type: delta` sa garantie physique (M, 3 à 5 h) · indépendant

**Fichiers.** `src/skifer/core/{pipeline,spark_connector}.py`,
`tests/test_{pipeline,spark_connector}.py`, `docs/packaging.md`, `CHANGELOG.md`.

**Spécification.** Sans `sink`, `publish()` écrit une table native ; le FQN passé reste
souverain. Avec `sink.type: delta`, le chemin de publication demande la garantie Delta **pour
ce mode et cette destination**. Déclaration absente, format non vérifiable ou `append` vers une
table non-Delta : `PublicationRefused("Sink format 'delta' is not guaranteed for this write")`.
Les refus existants (overrides `sink.schema/table`, JDBC, MV, streaming, `data_product`)
restent en place.

**Tests.** `test_explicit_delta_refused_by_native_table_connector`,
`test_spark_append_refuses_existing_non_delta_table`,
`test_native_table_without_sink_still_publishes`.

**Terminé quand** aucun refus ne modifie la destination et que la migration des YAML qui
écrivaient `delta` au sens de « table » est documentée.

## 8. Lot A — Le même parcours, prouvé sur trois surfaces

### 49.3 — Recette sur wheels installés et qualification par surface (M, 5 à 8 h) · après 49.0–49.2

**Fichiers.** `scripts/check_wheels.py`, `.github/workflows/tests.yml`,
`tests/test_packaging.py`, `tests/parity/`, `docs/packaging.md`.

**Spécification.** Dans un venv neuf, hors checkout, sans editable ni `--no-deps` : installer
les wheels candidats et le vrai connecteur DuckDB épinglé par SHA ; parser, compiler, exécuter,
lire des lignes bornées, publier une table. Dans un second venv, ajouter l'extra sémantique et
interroger cette table avec preuve. Enregistrer SHA, empreintes des wheels, versions de Python,
du moteur et de `sqlglot`. Une distribution qui ne fournit pas `RowsContract` ou
`core.pipeline` fait échouer la vérification avec `Connector contract v1 unavailable`. Les
goldens Databricks sont figés **avant** les refactorings des points suivants. La liste fermée
des imports paresseux de plateforme du wheel `skifer` est vérifiée par un test qui échoue si
elle s'allonge.

**Tests.** `test_installed_duckdb_pipeline_without_governed_wheel`,
`test_installed_duckdb_semantic_without_engine`, `test_databricks_sql_baseline_bytes`. La
parité conserve doublons et `NULL` ; une assertion dédiée couvre l'ordre et les types de
colonnes là où l'écriture les promet (le harnais actuel trie les colonnes et normalise les
nombres à `1e-9`). Un job de qualification « réelle » dont les cas ont été sautés échoue :
`Live qualification did not execute`.

**Terminé quand** le parcours DuckDB est reproductible depuis les artefacts. La même recette
reçoit les preuves warehouse (49.6), Snowflake (46.6) et Fabric (48.9, 48.10).

**Risque.** Deux artefacts estampillés `4.2.0` au contenu différent : la recette travaille sur
un répertoire de wheels et des empreintes explicites, jamais sur un numéro de version.

### 49.4 — Lier dialecte, objets physiques et vue ordinaire au connecteur (M, 5 à 8 h) · après 49.0, 49.3

**Fichiers.** `src/skifer/semantic/{semantic,resolver,dependencies,evidence}.py`,
`src/skifer/agentic/agent.py`, `tests/test_{semantic_evidence,board_semantic_contract,spark_connector}.py`.

**Spécification.**

- `SemanticEngine.from_backend(..., dialect: str | None = None)` infère le dialecte de
  `backend.capabilities`. Un argument explicite contradictoire lève, avant toute requête,
  `ValueError("Explicit dialect '…' conflicts with connector dialect '…'")`. Le backend
  historique `execute_sql(sql)` garde son défaut et ne reçoit aucun avertissement ;
  `compile_select(parsed)` et `QueryResolver()` gardent les leurs.
- Sur le parcours connecteur, chaque table du modèle est résolue par `resolve_fqn()` et **cette
  identité** sert à la compilation, aux deux contrôles de certification et à la preuve. La casse
  est préservée. Aucun repli sur le nom court n'autorise une base homonyme ; la lecture des
  anciens registres n'est conservée que lorsque l'équivalence physique est établie.
- La vue ordinaire passe par `create_or_replace_view(fqn_non_cité, select_sql)` : le connecteur
  cite le nom et possède le DDL. `catalog=None` ne fabrique pas de catalogue `None`. Un backend
  historique d'un autre dialecte, sans publication, reçoit
  `PublicationRefused("Semantic view publication requires create_or_replace_view")`. Le chemin
  historique Databricks garde son DDL épinglé.
- Les metric views restent déléguées au service UC ; sur une cible incompatible la demande
  échoue avant `CREATE SCHEMA`. La présence du wheel Databricks sur le poste n'autorise rien.

**Tests.** `test_from_backend_infers_dialect_and_rejects_mismatch`,
`test_legacy_execute_sql_keeps_default`,
`test_homonymous_table_in_other_catalog_cannot_authorize`,
`test_v1_only_connector_creates_readable_view`,
`test_metric_views_refused_before_schema_creation`,
`test_agent_and_engine_attest_same_executed_sql`.

**Terminé quand** DuckDB relit la vue sans `dialect="duckdb"`, qu'un certificat d'une autre
base ne peut pas l'autoriser et que les contrats Board et Atlas restent verts.

**Risque.** Changer la clé de lecture d'un registre Databricks déjà peuplé : une fixture de
registre antérieur au changement fait partie du point. Autre piège : `writes=frozenset()`
décrit les écritures de **tables**, pas l'interdiction d'une vue (endpoint Fabric).

### 49.5 ⚖ D3 — Unifier le précontrôle d'une action portable (M, 5 à 8 h) · après 49.2, 49.3

**Fichiers.** `src/skifer/core/{pipeline,sql_compiler,capability_matrix}.py`,
`src/skifer/cli.py`, `tests/test_{pipeline,capability_matrix,cli}.py`.

**Spécification.** `preflight(parsed, connector, *, action, mode=None, accepted_conditions=(),
allow_raw_sql=False)` rend les conditions, les motifs bloquants et, en cas de réussite, le SQL
effectivement rendu. Il **appelle** les gardes structurelles, la matrice et le rendu existants ;
il ne réimplémente aucune grammaire. Le parcours strict refuse une condition non admise :
`Conditional capability 'op:round' on 'duckdb': …`. `skifer capabilities PIPELINE --target T`
expose ce qui se décide hors connexion et **distingue** « verdict statique » de « nécessite une
liaison ou une inspection de la destination » (droits d'écriture, format d'une table existante).
`report()`, `compile_select()` et les usages expérimentaux v1 sont conservés.

**Tests.** Règle Python ; jointure Fabric refusée au rendu ; `round` conditionnel ; mode absent ;
format à inspecter. Pour chaque refus : motif exact et zéro appel d'exécution ou d'écriture.

**Terminé quand** un utilisateur peut dire, avant publication, pourquoi un YAML est exécutable,
conditionnel, refusé ou à vérifier sur sa destination — et qu'une acceptation donnée pour un
appel ne change jamais la matrice.

**Renvoi (Plan 50, 5 décembre 2026).** `preflight` appelle la politique d'auteur centralisée par
le point 50.2 et lui ajoute le verdict de capacité, les conditions acceptées par appel et les
vérifications qui exigent une destination ; il ne la duplique pas.

### 49.6 ⚖ D1, D4 — Connecteur Databricks SQL warehouse, sans Spark (L, 8 à 14 h) · après 49.3, 49.4

**Fichiers.** `src/skifer/databricks/__init__.py` (vide ou paresseux) et
`src/skifer/databricks/warehouse.py`, attribués au wheel `skifer-databricks` ;
`packaging/skifer-databricks/pyproject.toml` et `packaging/skifer/pyproject.toml` (extras, selon
D1) ; `scripts/check_wheels.py` ; `tests/test_packaging.py` ;
`tests/test_databricks_warehouse_connector.py` ; addendum à
`docs/adr/0001-sql-first-multi-platform.md` (deux connecteurs pour un dialecte, axes runtime ×
plateforme, nouvelle D7).

**Spécification.** `DatabricksWarehouseConnector(connection, *, catalog, schema)` implémente le
contrat v1 sur une connexion DB-API **empruntée** : le connecteur ne lit aucun secret, ne
construit aucun jeton, ne ferme pas la connexion. Curseur libéré après lecture bornée ou
erreur ; `statement_id` = identifiant émis par le serveur, sinon `None` ; FQN littéraux.
`capabilities.dialect == "databricks"`. La vue ordinaire est prouvée. **Chaque mode d'écriture
de table n'est annoncé qu'après essai** de conservation de la cible et de transaction
appelante ; à défaut il est refusé avant mutation — le verdict peut différer entre vue,
`append` et `overwrite`. Installer le connecteur n'amène ni PySpark, ni Databricks Connect, ni
MLflow. `skifer.databricks.warehouse` s'importe sans charger le pilote ; les imports absolus
`databricks.sdk` et `databricks.sql` désignent le paquet de premier niveau, et
`check_wheels.py` déclare la correspondance `databricks-sql-connector → databricks` à côté de
celle du SDK.

**Tests.** `ConnectorConformance` sur un warehouse réel ;
`test_warehouse_semantic_query_and_view_without_engine` ; parité à trois voies Spark DataFrame /
Spark SQL de session / warehouse sur le corpus de `tests/parity/` ;
`test_warehouse_module_imports_without_driver` ; installation éprouvée dans **trois venvs
neufs** — base, `[services]`, `[serving]` — en conservant le contrôle d'appartenance unique des
fichiers.

**Terminé quand** le même modèle répond par le test de contrat Board, que la vue se relit sur
le warehouse et que chaque capacité annoncée a sa preuve attachée à cette surface. Disposer de
l'accès permet de commencer tôt — la qualification peut s'ouvrir dès 49.3 — ; cela ne tient
pas lieu de résultat, et M1 n'est déclaré atteint qu'après 49.4 et le run réel.

**Jalon M1 — le même YAML et le même modèle sémantique sur DuckDB, Spark et un warehouse réel.**

## 9. Lot B — Les entrées du produit sans moteur

### 49.7 ⚖ D5 — Une liaison active partagée par l'API et l'exécution (L, 8 à 12 h) · après 49.4, 49.5

**Fichiers.** `src/skifer/services/binding.py` (nouveau),
`src/skifer/services/{container,execution}.py`, `src/skifer/api/routes/session.py` si
nécessaire, `tests/test_{services_container,services_execution,api}.py`.

**Spécification.** Une fabrique de confiance, désignée par la configuration de démarrage de
l'opérateur, crée une **liaison** : connecteur, registre de certification, runtime Spark
optionnel. Le catalogue fonctionne déconnecté, comme aujourd'hui. Après `connect`, les requêtes
sémantiques et les jobs admis utilisent la même liaison et les mêmes stores. Déconnexion,
remplacement, TTL et connexion concurrente invalident l'ancienne liaison et ne libèrent que les
ressources qu'elle possède. Une requête ne peut pas choisir un module à importer, **même via
`config_path`**. L'interface de fabrique MCP reste inchangée ; la configuration historique
continue de démarrer Spark à la demande.

**Tests.** Connecter / interroger / déconnecter sur DuckDB ; `full_refresh` refusé sans
runtime ; fabrique invalide ; tentative de sélection de module par la requête.

**Terminé quand** une requête traverse réellement l'API sans `skifer-engine` installé et qu'une
session fermée ne peut plus exécuter.

**Amendement du 5 décembre 2026 ([Plan 50](50_authoring_kit_plan.md), §9) — une liaison de
démarrage partagée par l'API, l'exécution et les notebooks.** La construction de la liaison est
appelable depuis Python hors processus HTTP, à partir de la configuration de démarrage approuvée
par l'opérateur. Le fournisseur sélectionné (`SKIFER_PROVIDER`, clé du bloc `providers:` de
`config.yaml`) désigne la fabrique et ses options ; une sélection explicite est validée avant
toute sonde de catalogue ou initialisation de Spark. Une requête, son `config_path`, les
paramètres du pipeline et le YAML métier ne peuvent pas désigner une fabrique ; la configuration
Spark historique reste prise en charge. La liaison fournit à ses consommateurs le connecteur, le
registre, le runtime Spark éventuel, la résolution de destination et l'accès aux contrats
d'exécution et de lecture bornée ; elle distingue ressources possédées et empruntées, et une
liaison fermée ou remplacée refuse toute nouvelle opération. `open_project()`,
`run_from_yaml()` et `preview()` en sont la façade d'auteur, livrée en 50.8. **Tests ajoutés à
la recette :** un appel hors HTTP sans `skifer-engine`, une sélection explicite sans sonde, un
refus de fabrique choisie par requête, la conservation d'une connexion empruntée après
fermeture. **Ordre :** 49.7 passe en priorité dès que 49.4 et 49.5 sont prêts ; 49.6 avance en
parallèle.

### 49.8 — Brancher `candidates` et `knowledge` opération par opération (L, 6 à 10 h) · après 49.7

**Fichiers.** `src/skifer/cli.py`, `src/skifer/candidates/{service,validator,promotion}.py`,
`src/skifer/knowledge/sync.py`, `tests/test_{candidates_cli,knowledge_cli}.py`.

**Spécification.** Les commandes utilisent la liaison configurée et les stores choisis ; le
parcours portable ne lit plus `_context.env_config()`. Une demande de lineage UC, de tags ou de
metric view sans ce service échoue **avant** toute modification : la promotion de niveau 1 est
indivisible, elle se refuse entière. `analyze parity` garde son exigence Spark.

**Tests.** `test_candidates_reference_without_engine`,
`test_knowledge_sync_models_without_engine`,
`test_level1_refusal_leaves_candidate_and_catalog_unchanged`, plus le parcours historique avec
Unity Catalog.

**Terminé quand** les sous-commandes documentées réussissent en sous-processus depuis les
wheels, et que chacune des autres nomme la capacité manquante sans lancer Spark ni appliquer
une promotion partielle. Le critère est **une opération réelle par commande**, pas « la
commande démarre ».

**Jalon M2 — l'API locale et la CLI servent une cible non-Spark.**

## 10. Lot C — Publication certifiée hors Spark

### 49.9 — Porter les deux contrôles du pilote (M, 4 à 7 h) · après 49.3

**Fichiers.** `src/skifer/observability/{checks,monitor,contracts}.py`,
`tests/test_{observability,contracts}.py`.

Ce point ne dépend ni de l'inférence sémantique (49.4) ni de l'API (M2) : les deux contrôles
travaillent sur le FQN du staging et reçoivent le dialecte du connecteur. Il peut démarrer
pendant M1.

**Spécification.** Pour `NullCheck` et `VolumeCheck` seulement : la requête est construite une
fois, rendue pour la cible par le cœur, exécutée par `ExecutionContract`, lue par
`RowsContract` ; l'interprétation du résultat est partagée avec le chemin Spark. Un résultat
vide ou mal formé pour ces agrégats est une **erreur de contrôle**, pas un succès.
`DataContract.evaluate()` est conservé pour ses appelants. Les autres checks gardent leur
fonctionnement et sont refusés avant staging sur le pilote — y compris un check ajouté par
l'extraction automatique d'un même bloc YAML.

**Tests.** `test_null_check_spark_duckdb_parity`, `test_volume_check_empty_table_parity`,
`test_malformed_scalar_is_check_error` : statut, sévérité, valeur observée, seuil et prédicat de
quarantaine comparés entre les deux moteurs.

### 49.10 ⚖ D6, D7 — Protocole de publication certifiée facultatif et son kit (L, 8 à 12 h) · après 49.1, 49.9

**Fichiers.** `src/skifer/observability/certified_publisher.py` et
`src/skifer/observability/certified_conformance.py` (nouveaux, wheel `skifer`),
`src/skifer/observability/publication.py`, `tests/test_certified_publication.py`, addendum à
l'ADR 0001 (protocole optionnel du wheel gouverné, réouverture ciblée de la D5 du Plan 47,
refus maintenu de `core.pipeline.publish(data_product=…)`). Le kit gouverné reste hors du
`skifer.testing` livré par `skifer-core`.

**Spécification.** Le coordinateur garde les transitions, les décisions et la complétude
(49.1). `CertifiedPublisher.commit_validated(run, validation, expected_previous)` possède la
promotion du staging validé **et** son inscription définitive. Une version précédente différente
de celle attendue : `Concurrent publication conflict`. Le parcours certifié est une entrée
gouvernée explicite `publish_certified(parsed, *, target_fqn, run_id, publisher, monitor,
store)` ; `core.pipeline.publish` continue de refuser `data_product`. Tout contrôle ou
politique que le publisher ne sait pas appliquer est refusé avant staging :
`Certified publication does not support check '…'`. Les schémas de staging et de quarantaine
ont un propriétaire et un cycle de vie explicites, portés par le publisher.

**Tests.** `CertifiedPublicationConformance` : dernière bonne cible conservée, checks
incomplets, quarantaine, identité du run, rejeu. Le **cas fort** injecte une panne entre le
remplacement et l'inscription, et vérifie depuis une seconde connexion qu'aucun état incohérent
n'est visible.

**Terminé quand** le chemin Spark historique passe les cas communs, et que le kit détecte un
faux adaptateur qui perd la certification ou double une promotion. Le **profil atomique**
reste indisponible sur toute implémentation qui échoue au cas fort — Spark compris, tant que
D7 n'en décide pas autrement.

### 49.11 ⚖ D6 — Prouver le profil certifié sur DuckDB (L, 8 à 12 h) · dépôt `skifer-duckdb` · après 49.5, 49.10

**Fichiers.** `src/skifer_duckdb/certified_publication.py`,
`tests/test_certified_publication.py`, avec la dépendance gouvernée optionnelle.

**Spécification.** Base persistante, staging propre au run, et **une transaction DuckDB**
contenant la promotion et l'inscription définitive de la certification, sur une connexion
dédiée. Toutes les exigences du pipeline sont contrôlées avant staging. Refus d'un store
externe incompatible avec l'atomicité, d'une transaction empruntée active, d'une politique non
prise en charge.

**Tests.** Le kit complet, plus `test_promote_then_query_under_enforce`,
`test_crash_reopen_retry_same_run`,
`test_two_writers_cannot_certify_each_others_snapshot`, sur une base sur disque avec
réouverture et deux connexions. Lignes et marqueurs de quarantaine vérifiés après réouverture.

**Terminé quand** une requête gouvernée lit la version certifiée, qu'une panne préserve une
paire cohérente cible/certificat et que deux écrivains ne peuvent pas associer un certificat au
mauvais contenu. Le pilote reste indisponible tant qu'un de ces tests échoue.

**Jalon M3 — un `data_product` publié certifié hors Spark, sur un premier moteur.**

## 11. Clôture

### 49.12 — Documentation et synchronisation (M, 3 à 5 h) · après le dernier point livré

Un commit documentaire, sur le modèle de 47.21. Il ne dispense pas un point qui introduit une
rupture (49.2, 49.6) de documenter sa migration **dans son propre commit**.

`docs/packaging.md` (table d'installation, protocole certifié), nouvelle page
`docs/integrations/databricks_warehouse.md` et entrée `mkdocs.yml`, `docs/semantic.md`
(inférence du dialecte, vue par le contrat), `docs/services_and_api.md` (liaison), `CLAUDE.md`
et `AGENTS.md` (arborescence, table des plans), exemple portable mis à jour si un comportement
qu'il montre a changé. **Terminé quand** ces pages distinguent les installations des capacités
réellement qualifiées par surface, et que `mkdocs build --strict` passe.

## 12. Ordre, estimation, jalons

```text
49.0 ─┐
49.1 ─┼─▶ 49.3 ─┬─▶ 49.4 ─┬─▶ 49.6 ──────────▶ M1
49.2 ─┘         ├─▶ 49.5 ─┴─▶ 49.7 ─▶ 49.8 ──▶ M2
                └─▶ 49.9 ─▶ 49.10 ─▶ 49.11 ──▶ M3 ─▶ 49.12
                    (49.10 exige aussi 49.1 ; 49.11 exige aussi 49.5)
```

| Jalon | Points | Estimation | Décisions requises |
|---|---|---|---|
| **M0** — correctifs, publiables seuls | 49.0 – 49.2 | 11 à 18 h | D2 |
| **M1** — même parcours sur trois surfaces | 49.3 – 49.6 | 23 à 38 h | D1, D3, D4 |
| **M2** — API et CLI sans moteur | 49.7 – 49.8 | 14 à 22 h | D5 |
| **M3** — publication certifiée hors Spark | 49.9 – 49.11 | 20 à 31 h | D6, D7 |
| Clôture | 49.12 | 3 à 5 h | — |
| **Total** | 13 points | **71 à 114 h** | |

Les estimations sont un temps d'exécution (exploration, code, tests, doc, gate complet), hors
relecture et décision ; ce sont des ordres de grandeur, pas des engagements. M0 ne dépend
d'aucune décision hors D2 et peut partir seul. M1 et M2 avancent quelle que soit l'issue de D7.
Les jalons désignent des résultats livrables, pas un ordre imposé : 49.9 peut démarrer pendant
M1.

## 13. Hors périmètre, nommé pour ne pas être redécouvert

- Run Snowflake réel (46.6) et Warehouse Fabric réel (48.9, 48.10) : la recette de 49.3 les
  reçoit, elle ne les remplace pas.
- Moteur Spark sur Lakehouse Fabric (Plan 48, lot D) et son point unique de détection de
  plateforme (48.12).
- Passage de `DeltaMetadataStore` et `DeltaHistoryStore` par le port de stockage (dette du
  Plan 47, D1) : utile, hors chemin critique.
- Portage des checks autres que `NullCheck` et `VolumeCheck` ; publication certifiée sur
  Snowflake, Fabric ou le warehouse Databricks : chacun est un point futur, qui passe le kit de
  49.10.
- Règles Python hors Spark ; un kind `sql_projection` portable.
- Sort du dépôt squelette `skifer-engine` (l'archiver ou y migrer) et alignement de l'ADR 0001
  sur le fait que les quatre wheels partagent un `src/`.
- Release : la version et le moment restent à Julien. Les bornes minimales des connecteurs se
  relèvent vers la première version qui contient réellement le contrat v1.

## 14. Risques

| Risque | Effet | Mitigation |
|---|---|---|
| 49.1 change la sémantique de reprise | Runs en cours bloqués à la mise à jour | Revalidation depuis le staging, testée ; runs terminaux idempotents |
| 49.4 change la clé de lecture des certificats | Un registre Databricks peuplé ne répond plus | Fixture de registre antérieur ; équivalence physique exigée avant repli |
| 49.2 rompt des YAML de connecteurs | Refus là où « delta » voulait dire « table » | D2 explicite ; migration documentée ; refus sans effet sur la destination |
| Deux connecteurs pour un dialecte | Divergence Spark de session / warehouse | Parité à trois voies épinglée (49.6) ; aucun dispatch d'opération par transport |
| Fabrique locale = chargement de code | Une requête choisit du code à importer | D5 : cible fixée au démarrage par l'opérateur ; test de la tentative par `config_path` |
| Promesse d'atomicité prêtée à Spark | Garantie fausse dans la doc | Profil atomique accordé par le kit seulement (49.10) ; garanties publiées par surface |
| Glissement vers un Protocol large | Retour au Plan 01 | `CertifiedPublisher` est optionnel et borné à une opération ; aucun changement du contrat v1 |
| Wheels `4.2.0` au contenu différent | Recette verte sur un assemblage que PyPI ne sert pas | Empreintes et SHA dans la recette (49.3) |
| Régression Databricks | La plateforme principale | Goldens figés avant refactoring ; tests Spark réels et exemples comme filet |

## 15. Vérification

- Gate complet à chaque commit, dans chaque dépôt touché.
- SQL Databricks épinglé identique octet pour octet, comparé au parent des correctifs.
- `lint-imports` et `scripts/check_wheels.py` verts ; la liste fermée d'imports paresseux ne
  s'allonge pas.
- Fin de M1 : la recette de 49.3 jouée sur DuckDB, Spark et un warehouse réel, résultats
  archivés avec SHA et versions.
- Fin de M3 : le kit de 49.10 vert sur DuckDB, profil atomique compris.

## 16. Constats lus, non exécutés — à rejouer en premier

| Constat | Vérifié par | Point |
|---|---|---|
| `create_view()` ne recontrôle pas le plan compilé | Lecture, les deux membres du binôme | 49.0 |
| `resume()` promeut sans résultats enregistrés | Lecture, les deux membres | 49.1 |
| `sink.type: delta` accepté sur toute cible ; `append` Spark par `insertInto` | Lecture, les deux membres | 49.2 |
| Repli du certificat sur le nom du modèle | Lecture, les deux membres | 49.4 |
| `candidates validate` et la promotion de niveau 1 partent de la seule présence d'un catalogue | Lecture, Astra seul | 49.8 |
| `knowledge sync` sans `domains` fonctionne déjà sur SQLite | Lecture, Astra seul | 49.8 |
| Le pilote officiel offre une interface DB-API au warehouse | Documentation éditeur, non essayé | 49.6 |
| Transaction appelante observable, cible préservée après échec, identifiant serveur — par vue, `append`, `overwrite` | **Inconnu** — à mesurer | 49.6 |
| Les contrôles exacts d'un ancien run sont reconstructibles et son staging vérifiable | **Inconnu** — à défaut, le refus est la seule issue démontrable | 49.1 |
| Atomicité DuckDB visible d'une seconde connexion, après crash et réouverture, sous promotion concurrente | **Inconnu** — la conformité v1 n'en prouve aucune | 49.11 |
| Résolution des extras par `pip` ; anciens certificats à FQN homonymes ; SQL Databricks identique à l'octet | Critères de recette, non exécutés | 49.3, 49.4 |

Page mémoire de la phase : `skifer/plan/plan49-platform-agnostic`. Leçons transverses
appliquées au §6 : `lesson/plan/un-exemple-abrege-devient-la-reference-sil-nest-pas-qualifie`,
`lesson/orchestration/le-brief-dit-quil-prime-et-exige-sa-table`,
`lesson/orchestration/un-refactor-transverse-vaut-deux-briefs`,
`lesson/test/vert-par-slice-nest-pas-atteignable`, `lesson/mesure/mesurer-avec-lartefact-livre`.

## 17. Suivi

| Point | État |
|---|---|
| Décisions D1 – D7 | Arbitrées le 4 décembre 2026 : recommandations retenues, dont D1 option (b) |
| M0 · 49.0–49.2 | Livré. Recontrôle des dépendances avant création de vue, validation complète à la reprise et garantie physique exigée pour un sink Delta. |
| M1 · 49.3–49.6 · PR #75 ouverte | Livré. Recette sur wheels, dialecte et identité physique du connecteur, vues par contrat, précontrôle et qualification réelle du warehouse. Le rejeu compte 76 succès et 7 sauts. La vue ordinaire est qualifiée hors transaction. Append et overwrite restent refusés, les tables `catalogManaged` restent hors mesure. [Rapport de qualification](49_warehouse_qualification.md) |
| M2 · 49.7–49.8 · PR #76 ouverte | Livré. Liaison choisie par l’opérateur, partagée par les sessions API et utilisée par les commandes knowledge et candidates. Les opérations UC exigent les services correspondants. |
| M3 · 49.9–49.10 | Livré sur `feat/plan49-m3`. Contrôles de nullité et de volume par connecteur, protocole, kit et adaptateur Spark. Le re-dev 1 de 49.10b ajoute l’abandon du staging sur exception. À la suite de l’escalade de 49.11, le re-dev 2 ajoute `require_store` avant la lecture du prédécesseur et le staging (3c7b6ad). |
| M3 · 49.11 | Pilote implémenté dans `skifer-duckdb`, branche `feat/plan49-49.11-certified` poussée à `0fd9b7a`, en attente de PR. Kit complet sur DuckDB 1.5.6 et 2.0.1, commit atomique dans le même fichier et concurrence entre connexions indépendantes d’un processus. |
| Clôture · 49.12 | Documentation synchronisée avec les qualifications par surface. L’exemple portable conserve les mêmes résultats et le même refus sur DuckDB. |
| Amendement de 49.7 et renvoi de 49.5 | Ajoutés le 5 décembre 2026 depuis le [Plan 50](50_authoring_kit_plan.md), arbitré |
