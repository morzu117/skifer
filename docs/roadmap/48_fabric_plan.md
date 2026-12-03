# Plan 48 — Skifer sur Microsoft Fabric : cible T-SQL, connecteur `skifer-fabric`, moteur sur Lakehouse

| | |
|---|---|
| **Statut** | Proposé le 2 décembre 2026. Décisions D1 – D8 arbitrées le même jour (recommandations retenues, §3). Aucun code n'est écrit ; le lancement de l'implémentation reste à déclencher par Julien. |
| **Branche du plan** | `feat/plan48-fabric` (depuis `main` @ `2f8f0a6`, release 4.2.0) |
| **Dépôts touchés** | `skifer` (cœur : dialecte, matrice, kit, puis moteur), `skifer-fabric` (**à créer**) |
| **Suite de** | [Plan 46](46_multi_platform_plan.md) (qui listait Fabric hors périmètre), [Plan 47](47_wheel_boundaries_plan.md) (contrat v1, kit, frontières des wheels), [ADR 0001](../adr/0001-sql-first-multi-platform.md) |
| **Dépend de** | Un accès Fabric réel pour les lots C et D (§8). Les lots A et B n'en demandent aucun. |

## 1. Contexte

Fabric est la première cible qui n'est **ni** « une plateforme Spark » comme Databricks **ni**
« un entrepôt SQL » comme Snowflake : c'est les deux, sur le même stockage (Delta dans OneLake).
Trois surfaces, trois réponses différentes de Skifer :

| Surface Fabric | Langage | Écriture | Ce que Skifer y branche | Ressemble à |
|---|---|---|---|---|
| **Warehouse** | T-SQL (TDS, port 1433) | oui, transactions multi-instructions | connecteur mince, contrat v1 | `skifer-snowflake` |
| **SQL analytics endpoint** d'un Lakehouse | T-SQL | **non** sur les tables ; vues possibles | le même connecteur, en lecture | — (premier connecteur lecture seule) |
| **Lakehouse Spark** (notebook, Spark Job Definition, Livy) | Spark SQL + PySpark | oui (Delta) | `skifer-engine` : règles Python, streaming, sandbox | `skifer-databricks` |

Conséquence de structure : « le paquet `skifer-fabric` » recouvre **deux chantiers de nature
différente**. Le premier (Warehouse) rejoue le chemin déjà parcouru deux fois — rendu de dialecte,
matrice, connecteur, kit — et ne touche pas le moteur. Le second (Lakehouse Spark) modifie
`skifer-engine`, aujourd'hui couplé à Databricks en plusieurs points. Ce plan les sépare en deux
jalons, livrables l'un sans l'autre.

Les cinq interdits du Plan 46 §1 s'appliquent sans exception, en particulier le n° 1 (aucun
dispatch métier par plateforme) et le n° 5 (aucune dégradation silencieuse). Le §2 montre que le
n° 5 est **déjà violé par le rendu brut de `sqlglot` vers T-SQL** : c'est le fait qui structure le
lot A.

## 2. Constats mesurés le 2 décembre 2026

### 2.1 Le rendu `sqlglot` vers Fabric ne lève jamais, et se trompe en silence

`sqlglot` 30.24 (celui de l'environnement) connaît les dialectes `tsql` et `fabric`. Sonde : les 24
cas de `tests/parity/test_three_way_parity.py`, compilés par `compile_select` puis rendus par
`sqlglot.transpile(read="spark", write="fabric", unsupported_level=ErrorLevel.RAISE)` — exactement
ce que ferait `core.dialect.render` avec une cible de plus.

**24 / 24 se rendent sans erreur. 5 cas contiennent pourtant au moins une construction que
T-SQL n'exécute pas — 6 constructions fautives en tout** (jugées contre la référence T-SQL ; rien
n'a été exécuté sur un Warehouse).

| Cas de parité | Rendu obtenu | Problème |
|---|---|---|
| `split_literal` | `REGEXP_SPLIT([sku], '-')[0]` | ni la fonction ni l'indexation de tableau n'existent en T-SQL |
| `date_formats` | `CAST(STR_TO_TIME([d], '%Y-%mstrict-%dstrict') AS DATE)` | fonction inexistante, format corrompu |
| `functional_dependency_first_last` | `FIRST([c])`, `LAST([c])` | pas d'agrégats `FIRST`/`LAST` |
| *(même cas)* | `INNER JOIN [cty] USING ([country])` | T-SQL n'a pas de `USING` |
| `approx_distinct_small_cardinality` | `APPROX_DISTINCT([c])` | le nom T-SQL est `APPROX_COUNT_DISTINCT` |
| `double_dispersion` | `VARIANCE([x])` | le nom T-SQL est `VAR` |
| `aggregates_having` | `… GROUP BY [country_code] HAVING [nb_orders] > '1'` | T-SQL n'accepte pas un alias de SELECT dans HAVING |

Relecture de 48.0 (2 décembre 2026) : septième construction trouvée en relecture du golden, absente de la sonde initiale ; 6 cas / 7 constructions au total.

Ce qui se rend **correctement** sans rien faire : identifiants entre crochets partout,
`LEFT SEMI JOIN` → `WHERE EXISTS(…)` et `LEFT ANTI JOIN` → `WHERE NOT EXISTS(…)` (mieux que
Snowflake, où les deux sont refusés), `CEIL` → `CEILING`, `COUNT` → `COUNT_BIG`, `STDDEV` → `STDEV`,
`CAST` → `TRY_CAST`.

Divergences de **sens** probables, invisibles au rendu, à épingler par parité exécutée (aucune
n'est prouvée tant que le lot C n'a pas tourné) :

- `LENGTH` → `LEN` : `LEN` ignore les espaces de fin.
- `=` sur des chaînes : T-SQL complète les espaces de fin (`'a ' = 'a'` est vrai), Spark non.
- `AVG` sur une colonne entière : entier en T-SQL, double sur Spark.
- `ROUND` sur un flottant ; `TRY_CAST` (NULL) là où Spark ANSI lève.
- `CAST(… AS string)` → `VARCHAR(MAX)` ; types absents du Warehouse (`nvarchar`, `datetime`…).
- Collation par défaut **sensible à la casse** (`Latin1_General_100_BIN2_UTF8`) : les identifiants
  le sont aussi. Même classe de problème que la casse exacte de Snowflake.
- Pas de type booléen projetable (`SELECT a > 1 AS flag` est invalide), pas de CTE imbriquée.

### 2.2 Le moteur prend déjà un notebook Fabric pour Databricks

`spark_factory.get_spark_session()` rend le mode `"databricks_notebook"` dès qu'une session Spark
est active — ce qui est vrai dans un notebook Fabric. `SkiferEngine` s'y croirait donc sur
Databricks : `is_local=False`, FQN en trois parties `catalog.schema.table`, sandbox par
`SHALLOW CLONE`, détection d'environnement par `SHOW SCHEMAS IN <catalog>`, mode job lu dans
`dbutils`, nom d'utilisateur via `WorkspaceClient`, materialized views via le SDK Databricks.
Rien de tout cela n'a été **exécuté** sur Fabric : c'est une lecture du code, pas une mesure. Le
point 48.11 la remplace par une mesure avant tout brief du lot D.

### 2.3 Le kit de conformité suppose un connecteur qui écrit

`skifer.testing.ConnectorConformance` exécute toujours les contrôles `overwrite` et `append`. Un
connecteur lecture seule (`writes=frozenset()`, cas du SQL analytics endpoint) ne peut pas le
passer aujourd'hui. Le contrat v1 l'autorise ; le kit ne le sait pas.

### 2.4 Rayon d'impact (index structurel — un plancher, pas un périmètre)

`codegraph impact TARGETS` : **66 symboles**. Hors tests : `core/dialect.py` (`TARGETS`, `render`),
`semantic/resolver.py`, `semantic/planner.py`, `semantic/metric_views.py`, `mcp/tools.py`,
`agentic/data_service.py`, quatre exemples (03, 14, 15, 16). S'y ajoutent, non vus par l'index
parce que pilotés par données : `core/capability_matrix.py` (colonne à ajouter, garde de dérive),
`core/connector.py` (`ConnectorCapabilities` valide le dialecte contre `TARGETS`),
`tests/test_dialect.py` et `tests/test_capability_matrix.py` (paramétrés sur
`["duckdb", "snowflake"]`).

## 3. Décisions (arbitrées le 2 décembre 2026)

Julien a retenu les huit recommandations ci-dessous le 2 décembre 2026, dont le nom
**`skifer-fabric`** (D1). Elles sont arrêtées : un brief ne les rouvre pas.

| # | Décision | Retenu |
|---|---|---|
| **D1** | Nom de la distribution | **`skifer-fabric`** (module `skifer_fabric`). Le produit s'appelle « Fabric » ; les voisins sont `skifer-duckdb`, `skifer-snowflake`, `skifer-databricks`. Un nom PyPI ne se renomme pas. Disponibilité du nom **non vérifiée** (pas de requête externe lancée) : à contrôler avant 48.4. |
| **D2** | Périmètre du premier jalon | **Warehouse T-SQL d'abord** (lots A, B, C), moteur Lakehouse ensuite (lot D). Le premier ne touche pas le moteur et se teste hors ligne ; le second porte la valeur « règles Python » mais exige l'accès dès sa première heure. |
| **D3** | Clé de cible dans le cœur | **Une seule clé, `fabric`**, pour le T-SQL de Fabric (Warehouse et SQL endpoint). Le Lakehouse Spark n'est pas un dialecte nouveau : c'est du Spark SQL, déjà rendu octet pour octet par la cible `databricks`. Ne pas renommer `databricks` dans ce plan. |
| **D4** | Run réel avant publication | **Oui, bloquant.** `skifer-snowflake` a été publié sans jamais toucher un compte (Plan 46.6) ; ici l'accès est en cours d'obtention et le §2.1 montre que le rendu non exécuté ne vaut rien. Pas de 0.1 sur PyPI avant 48.9 vert. |
| **D5** | Pilote et authentification | **Connexion DB-API injectée**, comme Snowflake : le connecteur ne lit aucun secret, ne construit aucun jeton, ne ferme pas la connexion. Pilote documenté : `mssql-python` (pas d'installation ODBC système), `pyodbc` en alternative ; aucun des deux en dépendance dure. |
| **D6** | `overwrite` sans `CREATE OR REPLACE TABLE` | **CTAS vers un nom de transit puis bascule dans une transaction explicite** (`DROP` + `sp_rename`). À confirmer sur le moteur réel (48.9) ; repli : refuser `overwrite` plutôt que publier non atomiquement. |
| **D7** | Transactions de l'appelant | **`supports_caller_transactions=True`, `joins_caller_transaction=False`** : refuser avant toute mutation quand une transaction est ouverte, comme la décision `plan47-caller-transactions`. |
| **D8** | Materialized lake views dans le jalon 2 | **Différé** (48.15 optionnel). La planification d'un MLV ne passe pas par le DDL, ce qui casse la correspondance avec `schedule:` ; à instruire après que le moteur tourne. |

## 4. Règles communes à tous les briefs

Celles du Plan 47 §4, inchangées : un point = un brief = un commit ; insertion-only ; aucun bump
de version ; aucun push, PR ou merge sans accord explicite ; gate **complet** après chaque point
(`pytest tests/ -x --tb=short && ruff check src/`, `lint-imports`, `mkdocs build --strict` quand
`docs/` bouge) ; un échec pré-existant se prouve sur la base. S'y ajoutent :

- **Une capacité ne passe à `Supported` que par un cas exécuté sur un Warehouse réel.** Le rendu
  seul, le golden seul ou le faux curseur seul ne promeuvent rien.
- **Aucun secret dans le dépôt, les logs, les goldens ni les messages d'erreur.** Identifiants de
  locataire, d'espace de travail et chaînes de connexion viennent de l'environnement.
- **Un agent de dev à la fois**, lancé après lecture de la notification de fin du précédent
  (rétro du Plan 47).
- **Chaque bloquant de review se vérifie par exécution avant re-dev**, et le triage lit les
  fonctions que le diff appelle.

## 5. Lot A — Le cœur sait rendre et refuser du T-SQL (aucun accès requis)

Dépôt `skifer`. Publiable seul : sans connecteur, la cible sert déjà `skifer.core.pipeline.report`
et `compile`.

### 48.0 — Addendum à l'ADR 0001 et sonde figée (S, 1 à 2 h)

Addendum daté : Fabric a trois surfaces, une seule clé de cible (D3), le Lakehouse Spark reste
hors dialecte. La sonde du §2.1 devient un test : pour chaque cas de parité, le rendu Fabric est
soit **refusé**, soit conforme à un golden relu. **Terminé quand** le test échoue sur la base
(6 constructions fautives) et l'ADR nomme les décisions D1 – D8 retenues.

### 48.1 — Cible `fabric` : rendu avec garde de sortie (M, 5 à 8 h)

`"fabric"` entre dans `dialect.TARGETS`. `render(sql, "fabric")` ajoute une **garde après
rendu** : l'arbre produit est inspecté et tout nœud hors d'une liste fermée de fonctions T-SQL
connues lève `DialectError`. C'est un contrôle du **rendu**, pas un dispatch par plateforme —
l'interdit n° 1 tient. Corrections de nom pur (`VARIANCE` → `VAR`, `APPROX_COUNT_DISTINCT`) faites
au rendu ; tout ce qui demanderait une réécriture de sens (`USING`, `split`, `to_date`,
`FIRST`/`LAST`) est **refusé** ici et déclaré en 48.2. `QueryResolver(dialect="fabric")` suit par
construction ; ses formes propres (`LIMIT` → `TOP`, bornes de dates, alias) sont épinglées.
**Risque :** une liste fermée trop courte refuse du SQL valide — acceptable, c'est le sens sûr.
**Terminé quand** aucun des 24 cas ne rend une fonction hors liste, et le rendu `databricks`,
`duckdb`, `snowflake` est inchangé à l'octet.

### 48.2 — Colonne `fabric` de la matrice de capacités (M, 3 à 5 h)

Toutes les clés naissent `Conditional("parity not executed against a Fabric Warehouse")`. `Refused`
motivé d'emblée : `filter:sql`, `op:expr` (fragments Spark SQL), `op:split`, `agg:first`,
`agg:last`, `literal:like_backslash`. `Conditional` motivé : `op:to_date`, `op:cast`, `op:length`,
`op:round`, `agg:avg`, `literal:decimal_text`, jointure à clés de même nom. **Aucun `Supported`.**
Tests paramétrés étendus à la troisième cible ; garde de dérive verte. **Terminé quand**
`capability_report` sur les 24 cas nomme chaque refus avec son motif.

### 48.3 — Le kit accepte un connecteur lecture seule (S, 1 à 3 h)

Les contrôles d'écriture de `ConnectorConformance` se conditionnent aux `writes` déclarés ; un
connecteur sans écriture doit en revanche **prouver qu'il refuse** `write_table` avant toute
mutation. Aucun connecteur existant ne change de résultat. *Uniquement si le SQL endpoint reste
dans le périmètre (48.10) ; sinon ce point saute.*

## 6. Lot B — Le connecteur `skifer-fabric` sur faux curseur (aucun accès requis)

Dépôt `skifer-fabric`. Prérequis : la version du cœur qui publie 48.1 – 48.3 — **c'est Julien qui
décide de la version** ; d'ici là, la CI du connecteur prend le cœur depuis la branche.

### 48.4 — Squelette, packaging, CI (S, 2 à 3 h)

`pyproject.toml` (`skifer-core[dialects]>=<version décidée>`, extras `[mssql]` et `[pyodbc]`),
README qui dit d'emblée ce qui est prouvé et ce qui ne l'est pas, LICENSE, CODEOWNERS, CI contre
la version minimale déclarée du cœur. Publication PyPI et TestPyPI par jeton d'API, mêmes noms de
secrets que le dépôt cœur.

### 48.5 — Exécution et lecture bornée (M, 4 à 6 h)

`FabricWarehouseConnector(connection, *, database, schema="dbo")`. `execute_sql_with_metadata`
rend le curseur natif ; `statement_id` vaut `None` tant qu'aucun identifiant **émis par la
plateforme** n'est disponible sans requête supplémentaire. `fetch_rows` borné, refus des limites
négatives et des colonnes dupliquées avant lecture, curseur libéré sur succès comme sur échec.

### 48.6 — Catalogue (S, 2 à 4 h)

`INFORMATION_SCHEMA.TABLES` / `COLUMNS` à paramètres liés (`?`), comparaisons exactes.
`resolve_fqn` : une partie → `database.schema.name`, deux → `database.s.n`, trois inchangé (une
troisième partie nomme un autre Warehouse ou Lakehouse du même espace de travail). Aucun schéma
créé implicitement.

### 48.7 — Publication (L, 6 à 10 h)

Le point dur du lot. `create_or_replace_view` par `CREATE OR ALTER VIEW`. `write_table` :
`overwrite` selon D6, `append` par `INSERT … SELECT` après contrôle exact des noms de colonnes ;
contrôle des types déclaré séparément (`append_checks_types`). Validation « exactement un
SELECT » par l'arbre, jamais par préfixe de chaîne ; le SQL de l'appelant n'est **jamais réécrit**
(bloquant de review de 46.6). Refus d'une transaction ouverte (D7) avant toute mutation.

### 48.8 — Conformité, goldens, tests réels écrits (M, 4 à 6 h)

`ConnectorConformance` sur un faux curseur qui exige la fermeture de chaque curseur interne ; une
variante fautive par exigence. Golden du SQL émis pour les cas de parité non refusés. Module
d'intégration **écrit, non exécuté**, activé par variable d'environnement, où chaque scénario
nomme l'hypothèse du §9 qu'il lève. **Terminé quand** la suite est verte hors ligne et le README
liste les hypothèses ouvertes.

## 7. Lot C — Le Warehouse réel (accès requis)

### 48.9 — Run réel : conformité et parité (L, 6 à 10 h)

Schéma jetable dans un Warehouse de test. Le jeu canonique de `tests/parity/dataset.py` y est
chargé ; chaque cas non refusé est exécuté et comparé aux lignes de référence produites par Spark
local, par `skifer.testing.normalize`. Chaque écart devient une ligne `Conditional` ou `Refused`
motivée, jamais un ajustement de la comparaison. Les clés prouvées passent à `Supported` (commit
côté cœur). Sortie : run documenté dans le README, hypothèses du §9 levées ou confirmées une à une.
**L'estimation ne couvre pas les surprises de plateforme** — c'est le point du plan le moins
prévisible, et le seul que Snowflake n'a jamais franchi.

### 48.10 — SQL analytics endpoint en lecture (M, 3 à 5 h)

Le même connecteur pointé sur l'endpoint d'un Lakehouse, `writes=frozenset()` : exécution,
catalogue, vues ; `write_table` refusé avec son motif. Limite à documenter après mesure : le délai
entre une écriture Delta et sa visibilité côté endpoint.

**Jalon M1 — `skifer-fabric` 0.1 publiable** : lots A, B, C et 48.17.

## 8. Lot D — `skifer-engine` sur un Lakehouse Fabric (accès requis)

Dépôt `skifer`, wheel `skifer-engine`. Aucun brief n'est rédigé avant 48.11 : le contenu exact des
points suivants dépend de ce que la sonde mesure.

| Point | Objet | Taille |
|---|---|---|
| **48.11** | **Sonde, sans code** : `SkiferEngine` tel quel dans un notebook Fabric, sur l'exemple 01. Relevé de ce qui casse, ligne par ligne, contre la lecture du §2.2. Décide du reste du lot. | S, 2 à 3 h |
| **48.12** | Détection de plateforme : un notebook Fabric n'est plus étiqueté `databricks_notebook` ; mode job et nom d'utilisateur lus dans le contexte Fabric, sans `dbutils` ni `WorkspaceClient`. | M, 4 à 6 h |
| **48.13** | Nommage et catalogue : ce que vaut `catalog:` sur Fabric (le Lakehouse), FQN, `check_catalog_access`, exigence d'un Lakehouse à schémas. | M, 4 à 8 h |
| **48.14** | Sandbox : clone si le runtime Delta de Fabric l'accepte, sinon CTAS comme en local — décidé par la sonde. | S, 2 à 4 h |
| **48.15** | *(optionnel, D8)* `materialization: materialized_view` → materialized lake view. | L, 8 à 12 h |
| **48.16** | Couche gouvernée : stores Delta de certification, d'historique et de métadonnées sur Lakehouse ; miroir Unity Catalog explicitement inopérant, sans erreur. | M, 3 à 5 h |

**Contrainte de conception du lot :** pas de `if fabric:` semé dans le moteur. 48.12 introduit
**un** point de détection de plateforme ; les différences de comportement s'y rattachent. Si la
sonde montre que cela exige de remodeler `SparkBackend`, c'est un finding d'architecture : il
remonte à Julien, il ne se résout pas dans un brief.

**Jalon M2 — pipelines à règles Python sur Fabric.**

Hors périmètre, nommés pour ne pas être redécouverts : exécution distante depuis un poste (Livy,
pilote ODBC Spark de Fabric — pas d'équivalent de Databricks Connect), Fabric Data Agent (pendant
du Plan 41), export vers un modèle sémantique Power BI / Direct Lake (pendant du Plan 42), base
SQL dans Fabric, Eventstream.

## 9. Hypothèses que seul le run réel lève

| # | Hypothèse | Levée par |
|---|---|---|
| H1 | `CREATE TABLE … AS` accepte une CTE en tête de SELECT | 48.9 |
| H2 | `DROP TABLE` + `sp_rename` dans une transaction explicite est atomique pour un lecteur concurrent | 48.9 |
| H3 | `@@TRANCOUNT` suffit à détecter une transaction de l'appelant à travers le pilote | 48.9 |
| H4 | `TRY_CAST(… AS VARCHAR(MAX))` est accepté dans une table persistée | 48.9 |
| H5 | Les divergences de sens du §2.1 se manifestent telles que décrites | 48.9 |
| H6 | `INFORMATION_SCHEMA` reflète un objet créé dans la même session sans délai | 48.9 |
| H7 | Une vue créée sur le SQL endpoint survit à la resynchronisation des métadonnées | 48.10 |
| H8 | `SHALLOW CLONE` existe sur le runtime Delta de Fabric | 48.11 |
| H9 | Un nom en trois parties `lakehouse.schema.table` se résout dans tout notebook | 48.11 |
| H10 | Deux curseurs actifs sur une connexion sont acceptés ou refusés de façon observable | 48.9 |
| H11 | Fabric accepte CTAS et `sp_rename` dans la transaction explicite utilisée par le connecteur | 48.9 |
| H12 | Un Warehouse accepte l'instruction `CREATE OR ALTER VIEW` émise par le connecteur | 48.9 |
| H13 | `DB_NAME()` identifie fiablement la base courante sur la connexion Warehouse | 48.9 |
| H14 | Les DDL à deux parties et `sp_rename` s'exécutent dans la base courante vérifiée | 48.9 |
| H15 | `autocommit=True` n'altère pas les transactions explicites utilisées pour publier | 48.9 |

H12–H15 ont été numérotées lors de la relecture documentaire de 48.17. Le README du dépôt
`skifer-fabric` local, non poussé, s'arrête encore à H11 et devra reprendre ces numéros.

## 10. Ce qu'il faut obtenir côté accès

Dans l'ordre où le plan en a besoin. Rien n'est requis avant la fin du lot B.

1. **Une capacité Fabric** : essai gratuit (60 jours) ou plus petite capacité payante, mise en
   pause hors séance. Tarif à relever sur la page de prix au moment de la souscription.
2. **Un espace de travail jetable** sur cette capacité, où l'identité de test est au moins
   *Contributor*.
3. **Un Warehouse** à collation par défaut (sensible à la casse) — ne pas choisir la variante
   insensible, c'est la collation par défaut qu'il faut prouver. **Un Lakehouse à schémas** pour
   48.10 et le lot D.
4. **Une identité non interactive** : principal de service (inscription d'application + secret),
   ajouté à l'espace de travail ; réglage de locataire autorisant les principaux de service sur
   les API Fabric — il exige un administrateur du locataire. Pour les toutes premières séances,
   une identité utilisateur via `az login` suffit.
5. **Le port TCP 1433 sortant** vers l'endpoint SQL, depuis le poste (WSL) et depuis la CI si un
   job réel y est voulu.
6. **La chaîne de connexion SQL** du Warehouse et de l'endpoint du Lakehouse.
7. Pour le lot D : droit de créer un notebook et un *Environment* (dépôt d'un wheel).
8. Hors Fabric : le dépôt `morzu117/skifer-fabric`, le nom PyPI (D1), les secrets de publication.

## 11. Ordre, estimation, jalons

```text
Lot A (cœur)      48.0 ─▶ 48.1 ─▶ 48.2 ─▶ 48.3
Lot B (connecteur)                   └──▶ 48.4 ─▶ 48.5 ─▶ 48.6 ─▶ 48.7 ─▶ 48.8
Lot C (réel)                                                              └─▶ 48.9 ─▶ 48.10 ─▶ M1
Lot D (moteur)    48.11 ─▶ 48.12 ─▶ 48.13 ─▶ 48.14 ─▶ (48.15) ─▶ 48.16 ─▶ M2
Lot E (clôture)   48.17 doc et exemple · 48.18 préparation de release
```

48.11 ne dépend que de l'accès : la sonde peut tourner dès qu'il existe, en parallèle du lot B.

| Lot | Points | Mon temps d'exécution | Accès |
|---|---|---|---|
| A — cœur | 48.0 – 48.3 | 10 à 18 h | non |
| B — connecteur | 48.4 – 48.8 | 18 à 29 h | non |
| C — réel | 48.9 – 48.10 | 9 à 15 h | **oui** |
| E — clôture (48.17 doc `docs/integrations/fabric.md`, table de `docs/packaging.md`, exemple, `CLAUDE.md`/`AGENTS.md` : 3 à 5 h ; 48.18 : 1 à 2 h) | 48.17 – 48.18 | 4 à 7 h | non |
| **M1 — `skifer-fabric` 0.1** | | **41 à 69 h** | |
| D — moteur, sans MLV | 48.11 – 48.14, 48.16 | 15 à 26 h | **oui** |
| D — MLV | 48.15 | 8 à 12 h | **oui** |
| **M2 — moteur sur Lakehouse** | | **+ 15 à 38 h** | |
| **Total** | 19 points | **56 à 107 h** | |

Ces heures sont du temps d'exécution (exploration, briefs, code, tests, review, gate complet),
hors relecture et décisions de Julien, et **hors attente d'accès**. Repère de calibrage : 46.6
(connecteur Snowflake) était estimé 8 à 12 h pour un périmètre plus étroit que le lot B — contrat
v1 complet, T-SQL plus éloigné de Spark SQL que ne l'est Snowflake, pas de
`CREATE OR REPLACE TABLE`. Au rythme du Plan 47 (22 points en trois jours), M1 tient en **cinq à
huit séances** ; les lots A et B peuvent être finis avant que l'accès n'arrive.

**Le sujet a une fin.** M1 seul donne un connecteur publié, prouvé sur moteur réel, sur lequel
`SemanticEngine.from_backend` tourne sans autre travail. M2 reporté, rien de M1 n'est à défaire.

## 12. Risques

| Risque | Effet | Mitigation |
|---|---|---|
| L'accès n'arrive pas, ou tard | Second connecteur publié sans preuve | D4 : pas de publication avant 48.9 ; A et B restent utiles au cœur |
| `sqlglot` corrige ou change son générateur T-SQL | Goldens rouges, garde trop stricte ou trop lâche | Borne haute `sqlglot` déjà en place (47.8) ; la garde est une liste fermée indépendante de la version |
| Glissement vers un dispatch par plateforme pour « réparer » `split`/`to_date` | Retour au Plan 01 | `Refused` est un état acceptable ; toute réécriture de sens passe par une décision, pas par un brief |
| `overwrite` non atomique | Table absente pour un lecteur pendant la bascule | H2 mesurée en 48.9 ; repli D6 : refuser |
| Lot D remodèle `SparkBackend` | Régression Databricks, la plateforme principale | 48.11 sans code d'abord ; finding d'architecture → escalade ; les 246 tests Spark et les exemples comme filet |
| Collation sensible à la casse | Un YAML valide sur Spark vise un autre objet sur Fabric | Même règle que Snowflake : casse cohérente exigée, documentée, épinglée |
| Coût de capacité oubliée allumée | Facture | Capacité en pause hors séance ; schémas jetables supprimés en fin de run |

## 13. Vérification

- Gate complet à chaque commit, dans chaque dépôt touché.
- Non-régression à l'octet du rendu `databricks`, `duckdb`, `snowflake` (48.1).
- Le test de sonde de 48.0 reste dans la suite : il échoue si un rendu Fabric fautif réapparaît.
- Frontières des wheels : `scripts/check_wheels.py` vert, aucun import de pilote dans le cœur.
- Fin de M1 sur un venv neuf : `pip install skifer-fabric`, puis l'exemple contre le Warehouse.

## 14. Suivi

| Point | État |
|---|---|
| D1 – D8 | Arbitrées le 2 décembre 2026 (recommandations retenues). |
| 48.0 | **Implémenté** (`3c6dcb4`, `3b5fc09`) — sonde figée : 20 goldens, 4 refus. La relecture a trouvé une 7ᵉ construction fautive (alias de SELECT dans `HAVING`), refusée. |
| 48.1 | **Implémenté** (`8b3507c`, `a233fa1`, `f93e051`) — cible `fabric`, garde fermée sur l'arbre entier (classes de nœuds, types, arités, racine requête), refus des motifs `LIKE` et des départs `SUBSTRING` qui changent de sens. Rendu `databricks`/`duckdb`/`snowflake` inchangé (72/72). « LIMIT → TOP » sans objet : `QueryResolver` n'émet pas de LIMIT. |
| 48.2 | **Implémenté** (`fb0151f`, `b8c02fe`) — 7 `Refused`, conditions motivées, 0 `Supported`. Écart : `op:to_date` est `Refused` (tout format rend `STR_TO_TIME`). Trou nommé : aucune clé ne couvre `HAVING` sur alias. |
| 48.3 | **Implémenté** (`0574f6c`, `1805d8f`) — kit lecture seule / mode partiel ; verdicts des connecteurs existants inchangés. |
| 48.4 | **Implémenté hors ligne** dans le dépôt `skifer-fabric` local, non poussé, branche `feat/plan48-b-connector` (`ff9e8b5`, `0197bd8`) — squelette, packaging, CI et garde D4 ; paquet non publié. |
| 48.5 | **Implémenté hors ligne** dans le même dépôt (`3124dbf`, `2169074`) — exécution du SQL appelant, curseur natif et lecture bornée ; rien n'a été exécuté contre Fabric. |
| 48.6 | **Implémenté hors ligne** dans le même dépôt (`45285e1`, `7cca468`) — résolution des noms et catalogue exact ; comportement serveur non prouvé. |
| 48.7 | **Implémenté hors ligne** dans le même dépôt (`b67b944`, `6b618d2`, `9909b5d`) — vues, tables de transit, transactions D6/D7 et diagnostics d'issue incertaine ; H1–H4 et H11–H15 restent ouvertes. |
| 48.8 | **Implémenté hors ligne** dans le même dépôt (`48e461b`, `5791754`) — kit partagé, variantes fautives, goldens et suite réelle écrite mais non exécutée ; aucune capacité promue. |
| 48.9 | **Non commencé — accès Fabric requis.** Run réel Warehouse de conformité et de parité. |
| 48.10 | **Non commencé — accès Fabric requis.** SQL analytics endpoint du Lakehouse. |
| 48.11 | **Non commencé — accès Fabric requis.** Sonde Lakehouse avant tout code du lot D. |
| 48.12 | **Non commencé — accès Fabric requis.** Détection de plateforme et factory. |
| 48.13 | **Non commencé — accès Fabric requis.** Backend Lakehouse. |
| 48.14 | **Non commencé — accès Fabric requis.** Publication Delta et sandbox. |
| 48.15 | **Non commencé — accès Fabric requis.** Materialized Lake Views, point optionnel. |
| 48.16 | **Non commencé — accès Fabric requis.** Parité moteur et documentation du lot D. |
| 48.17 | **Partiel** sur `feat/plan48-a-core-tsql` — page d'intégration, tables d'installation, documentation du cœur et exemple 27 hors ligne ajoutés. Reste à finaliser après 48.9 : preuves réelles, statuts de capacité et installation du paquet publié. |
| 48.18 | **Non commencé.** Préparation de release ; la version sera décidée par l'utilisateur. |
