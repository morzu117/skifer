# ADR 0001 — Skifer multi-plateforme : SQL-first, connecteurs minces, pas de dispatch par plateforme

**Date :** 23 novembre 2026 · **Statut :** accepté · **Plan :** [46](../roadmap/46_multi_platform_plan.md)

## Contexte

Skifer a été multi-plateforme une première fois (Plan 01) : un `Backend` Protocol d'une quarantaine de
méthodes, implémenté pour Spark, Snowpark, BigQuery et un `sql_base` générique. Le Plan 26 a tout
supprimé pour recentrer le produit sur Spark/Databricks. La raison n'était pas le manque d'ambition :
chaque plateforme réimplémentait le sens métier des opérations YAML, et cette duplication a fait dériver
**la plateforme principale elle-même** (`between`, `not_between`, `ceil` déclarés dans `op_catalog`,
absents du dispatch Spark réel). Un dispatch par plateforme a autant de vérités que de plateformes.

Depuis, le cœur a acquis des briques sans Spark : `compile_select` (YAML → SQL pur Python),
`QueryResolver(dialect=…)` (transpilation `sqlglot`), `SemanticEngine.from_backend` (runtime sémantique
sur n'importe quel exécuteur SQL, utilisé par skifer-board). L'extension à d'autres plateformes est
redevenue un objectif ferme le 9 novembre 2026.

## Décision

1. **SQL-first.** Un schéma YAML est compilé **une fois** en SQL relationnel commun (`core/sql_compiler`),
   puis **rendu** dans le dialecte de la cible par `sqlglot`. Aucune opération n'est réimplémentée par
   plateforme. Hors Spark, Skifer exécute du SQL compilé uniquement ; les règles Python (`RuleRegistry`)
   restent un atout du runtime Spark et **ne sont pas promises hors Spark**.
2. **Connecteurs minces.** Une plateforme est atteinte par trois contrats étroits — exécution, catalogue,
   publication — jamais par un DataFrame ou un Protocol universel.
3. **Capacité explicite.** Une matrice op × cible porte un statut `supported`, `conditional(motif)` ou
   `refused(motif)`. Ce qui n'y est pas est refusé. `supported` exige une **parité exécutée** : même
   résultat sur Spark DataFrame, Spark SQL compilé et SQL compilé de la cible.
4. **Distribution.** Le dépôt `skifer` garde le langage (`constants`, `op_catalog`, `ir`, `schema_loader`,
   `sql_compiler`, `json_schema`, contrats, matrice, dialecte — futur `skifer-core`) et la couche
   gouvernée. Les runtimes vivent dans des dépôts distincts : `skifer-engine` (Spark/Databricks),
   `skifer-duckdb`, `skifer-snowflake`. La découpe en wheels n'est faite qu'après le second connecteur.
5. **Atlas.** Le générateur sémantique vit dans skifer-atlas ; Skifer possède le format, son JSON Schema
   et le validateur. Une divergence de sens d'un KPI est **arbitrée dans Atlas** ; Skifer valide et
   refuse ce qu'il ne peut pas prouver, il n'offre aucun override du sens.

## Les cinq interdits

1. Aucun dispatch métier par plateforme.
2. Aucun DataFrame ni Protocol universel.
3. Aucune capacité implicite.
4. L'égalité des clés n'est pas l'égalité de sens : une op est portable quand son résultat exécuté l'est.
5. Aucune dégradation silencieuse : un connecteur qui ne sait pas faire lève.

Ils sont gardés mécaniquement : contrats `import-linter` en CI (la couche gouvernée ne peut pas entrer
dans le cœur), drift-guard entre `op_catalog` et la matrice, tests de parité comme oracle de tout
`supported`.

## Alternatives écartées

- **Revenir au Protocol universel du Plan 01.** C'est le défaut documenté qui a conduit au Plan 26.
- **Dispatch DataFrame par plateforme (Snowpark, etc.).** Duplique le sens ; refusé pour la même raison.
- **Monorepo pour les runtimes.** Proposé par Claude pour la vitesse ; Julien a choisi des dépôts
  distincts pour que chaque runtime ait sa propre cadence, sa propre CI et ses propres dépendances
  lourdes.
- **Découper les wheels dès maintenant.** Double la maintenance sans second connecteur pour prouver que
  les contrats ne sont pas « Spark-shaped ».

## Conséquences

- `import skifer.core.sql_compiler` doit devenir importable sans charger la couche gouvernée (Plan 46.1).
- `compile_select` gagne un paramètre `dialect` dont la valeur `databricks` est un no-op octet pour octet.
- Toute nouvelle op de `op_catalog` doit déclarer sa ligne de matrice et son test de parité, ou être
  `refused` hors Spark.
- BigQuery, Fabric, règles Python portables et orchestration multi-cible sont hors périmètre.

## Addendum du 28 novembre 2026 — contrat de connecteur v1

Le contrat normatif des connecteurs porte désormais la version `1`, annoncée par
`ConnectorCapabilities.contract_version`. Les trois contrats initiaux restent étroits et un quatrième,
`RowsContract`, ajoute uniquement `fetch_rows(result, limit)`. Cette opération convertit au plus `limit`
lignes du résultat natif en `list[dict[str, Any]]`, puis libère la ressource native. Elle ne constitue pas
un DataFrame universel et n'ajoute aucune transformation au cœur.

Les docstrings des quatre Protocols dans `core/connector.py` sont la spécification normative : noms
littéraux non cités d'une à trois parties, identifiant d'instruction exclusivement fourni par la plateforme,
propriété et libération explicites du résultat, publication atomique sans commit de la transaction appelante,
et append aux mêmes noms de colonnes avec politique de contrôle des types documentée par le connecteur.

## Addendum du 2 décembre 2026 — Microsoft Fabric

Fabric expose trois surfaces distinctes : le Warehouse en T-SQL, le SQL analytics endpoint en T-SQL
et en lecture sur les tables, et le Lakehouse Spark. Le Plan 48 lève donc pour Fabric la mention « hors
périmètre » des conséquences ci-dessus, sous les décisions suivantes :

- **D1 — Distribution.** Le connecteur est distribué sous le nom `skifer-fabric`, avec le module
  `skifer_fabric` ; la disponibilité du nom PyPI reste à contrôler avant sa création.
- **D2 — Jalon initial.** Le Warehouse T-SQL vient d'abord ; le moteur Lakehouse vient ensuite.
- **D3 — Cible.** Une seule clé `fabric` couvre le T-SQL du Warehouse et du SQL analytics endpoint.
- **D4 — Preuve.** Aucun connecteur 0.1 n'est publié avant un run réel concluant sur Warehouse.
- **D5 — Connexion.** Une connexion DB-API est injectée ; le connecteur ne gère ni secret, ni jeton,
  ni fermeture de cette connexion.
- **D6 — Overwrite.** La publication passe par un CTAS de transit puis `DROP` et `sp_rename` dans une
  transaction explicite, sous réserve du run réel (hypothèse H2 du plan), ou refuse si l'atomicité
  n'est pas confirmée.
- **D7 — Transaction appelante.** `supports_caller_transactions=True` signifie que le kit éprouve le
  comportement sous transaction de l'appelant ; `joins_caller_transaction=False` signifie que le
  connecteur ne la rejoint pas et refuse avant toute mutation lorsqu'une transaction est ouverte.
- **D8 — Materialized lake views.** Leur prise en charge est différée après la validation du moteur.

Le Lakehouse Spark n'ajoute aucun dialecte : il emploie Spark SQL, déjà rendu octet pour octet par la
cible `databricks`. La cible `fabric` reste exclusivement celle du T-SQL, conformément à D3.

La sonde figée du Plan 48 montre que `sqlglot` rend vers Fabric sans jamais lever, mais produit sept
constructions fautives dans six des 24 cas de parité, dont une (alias de SELECT dans `HAVING`) trouvée
à la relecture des goldens. Le point 48.1 impose donc une garde sur la sortie rendue ; la sonde conservée
en test empêche qu'une dégradation silencieuse soit réintroduite.

## Addendum D4 du Plan 49 — session Spark et SQL warehouse

**D7 — Le choix du runtime et celui de la plateforme sont deux axes distincts.**
Pour la plateforme Databricks, `SparkConnector` exécute le SQL dans une session Spark
et `DatabricksWarehouseConnector` le transmet à un SQL warehouse par une connexion
DB-API empruntée. Tous deux utilisent le dialecte `databricks` et le même compilateur.

Les garanties dépendent du transport. La qualification des publications Spark/Delta
ne s'étend pas au warehouse. La partie B vérifie le protocole sur curseur simulé.
Sur warehouse, la vue ordinaire reste à qualifier, les écritures de table sont
refusées avant exécution et aucun format de table n'est garanti.

La partie C exige le passage de `ConnectorConformance` sur warehouse réel, la relecture
de la vue, la vérification de la transaction appelante et de la conservation de la cible
en cas d'échec pour chaque publication. Elle exige aussi la parité des résultats sur
le même corpus entre Spark DataFrame, Spark SQL de session et SQL warehouse.

## Addendum D6 et D7 du Plan 49 — publication certifiée

La D5 du Plan 47 est rouverte pour une entrée gouvernée facultative. Le wheel
`skifer` porte le protocole `CertifiedPublisher` et son kit
`CertifiedPublicationConformance`. Le coordinateur conserve les décisions, les
transitions et la preuve de complétude. Le publisher gère ses espaces de staging
et de quarantaine. Son opération de commit possède le remplacement de la cible et
l'inscription définitive de la certification. Le refus de
`core.pipeline.publish` pour les schémas avec `data_product` reste en vigueur.

Le registre de certification appartient au publisher. L’entrée gouvernée appelle
`publisher.require_store(store)` avant de lire le prédécesseur ou d’écrire le
staging. Un registre incompatible entraîne un `ValueError` sans effet de bord.
Spark exige la même instance de store que celle fournie au publisher.

Si la publication gouvernée échoue après le staging, le coordinateur appelle
`discard_staging(run)` puis relève l’exception initiale. Cette opération
idempotente supprime uniquement la table de staging du run.

Les garanties sont publiées par surface. Sur Spark, le remplacement et
l'événement `PROMOTED` sont deux écritures successives. Le profil est non
atomique (`atomic = False`). Le verrou Spark est local au processus
et les producteurs indépendants doivent sérialiser leurs publications
(`concurrent_writers = False`). Une surface déclarant `concurrent_writers = True`
doit départager deux écrivains sur deux connexions ayant lu le même prédécesseur.
DuckDB est la première surface prévue pour le profil atomique. Sa qualification
exige que l’écrivain lise la nouvelle cible avant la panne, tandis qu’une seconde
connexion voit encore l’ancienne publication. Après réouverture, la cible et le
certificat doivent appartenir au même run. Le rejeu doit rendre la nouvelle
publication visible. La partie A livre le protocole et le kit. L'entrée gouvernée relève
de la partie B et la qualification DuckDB du point 49.11.
