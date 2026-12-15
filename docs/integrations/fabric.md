# Microsoft Fabric — cible T-SQL et connecteur hors ligne

**Rien n'a été exécuté contre un Warehouse Microsoft Fabric.** Aucune capacité
`fabric` n'est `Supported` : elles sont toutes `Conditional` ou `Refused`. Le connecteur
`skifer-fabric` existe seulement dans un dépôt local, n'est pas publié, et la décision D4 du
Plan 48 interdit sa publication avant le run réel vert du point 48.9.

## Trois surfaces, trois branchements

Fabric expose plusieurs moteurs sur le même stockage. Skifer ne les confond pas :

| Surface Fabric | Langage et écriture | Branchement Skifer | Statut |
| --- | --- | --- | --- |
| **Warehouse** | T-SQL par TDS, écriture et transactions multi-instructions | connecteur mince `skifer-fabric`, contrat v1 | implémenté et testé hors ligne seulement |
| **SQL analytics endpoint** d'un Lakehouse | T-SQL ; tables en lecture seule, vues possibles | le même connecteur, en lecture | prévu en 48.10, non implémenté et non mesuré |
| **Lakehouse Spark** | Spark SQL et PySpark, écriture Delta | `skifer-engine` pour les règles Python, le streaming et le sandbox | lot D bloqué par l'accès Fabric |

Une seule clé, **`fabric`**, couvre les deux surfaces T-SQL (D3). Lakehouse Spark n'ajoute pas
un dialecte : son SQL reste celui de la cible `databricks`. Cette convention ne prouve pas encore
que le moteur Skifer fonctionne dans un notebook Fabric.

## Installation et propriété de la connexion

La commande visée est :

```bash
pip install skifer-fabric
```

**Cette distribution n'est pas publiée.** Le point 48.9 est requis avant toute release. Le
checkout local déclare provisoirement `skifer-core[dialects]>=4.2.0,<5`; cette borne doit être
remplacée par la release qui publiera la cible `fabric`.

`FabricWarehouseConnector(connection, *, database, schema="dbo")` reçoit une connexion DB-API
déjà ouverte. L'application possède sa connexion : le connecteur ne lit aucun secret, ne
construit aucun jeton et ne la ferme jamais. Aucun pilote n'est une dépendance dure :
`mssql-python` est l'extra recommandé (`skifer-fabric[mssql]`) et `pyodbc` l'alternative
(`skifer-fabric[pyodbc]`). L'affirmation du fournisseur selon laquelle `mssql-python` ne demande
pas d'installation ODBC séparée n'est pas prouvée ici ; des bibliothèques système peuvent rester
nécessaires sous Linux.

L'exécution transmet le SQL de l'appelant sans modification et rend le curseur natif.
`statement_id` reste `None`, faute d'identifiant émis par la plateforme sans requête
supplémentaire. `fetch_rows` borne la lecture, refuse une limite négative ou des noms de colonnes
dupliqués et libère le curseur sur succès comme sur échec. Utiliser une connexion par thread et
un seul résultat non consommé à la fois ; le comportement de plusieurs curseurs actifs n'est pas
prouvé contre Fabric (H10).

## Garde fermée du rendu `fabric`

Le cœur compile d'abord le YAML en SQL Spark, le parse, puis Skifer applique exactement deux
corrections de nom dans l'arbre : `VARIANCE` → `VAR` et
`APPROX_DISTINCT` → `APPROX_COUNT_DISTINCT`. Les autres traductions de nom observées — notamment
`COUNT` → `COUNT_BIG`, `CEIL` → `CEILING`, `LENGTH` → `LEN` et `CAST` → `TRY_CAST` — viennent du
générateur T-SQL `fabric` de sqlglot lui-même, pas de corrections Skifer. Le résultat cite tous
les identifiants entre crochets, puis est parsé de nouveau. La même garde inspecte l'arbre source
et l'arbre rendu. La liste de classes de nœuds, de fonctions, d'arités et de types admis est
fermée : une construction T-SQL valide mais non revue est refusée, pas transmise silencieusement.

Les refus nommés comprennent notamment :

- toute fonction inconnue ou d'arité non admise, dont `STR_TO_TIME`, `FIRST` et `LAST` ;
- `USING`, `NATURAL JOIN`, les formes de jointure non admises et les CTE `WITH` imbriquées ;
- un alias de `SELECT` référencé dans `HAVING` ;
- un motif `LIKE` non littéral, un `ESCAPE`, ou un motif contenant `[`, `]` ou `\` ;
- `SUBSTRING` si le départ n'est pas un entier littéral supérieur ou égal à 1, ou si la
  longueur n'est pas un entier littéral positif ou nul ;
- `DECIMAL` ou `BINARY` sans paramètres valides, les types imbriqués et tout type hors de la
  liste fermée ;
- les opérateurs `+`, `-`, `*` et `/`, absents de la surface admise — par exemple
  `amount * 2` dans le champ `sql:` d'un membre sémantique est refusé ; en particulier, `/` ne
  peut pas être admis sans preuve ou réécriture car la division de deux entiers reste entière en
  T-SQL et ne préserve donc pas nécessairement le sens Spark ;
- un prédicat utilisé comme valeur projetée, une indexation de tableau, `INTERVAL`, `ILIKE`, une
  lambda, `GROUP BY ALL`, `UNION BY NAME`, `INTERSECT ALL`, `EXCEPT ALL` et les variantes
  `* EXCEPT/REPLACE`.

Le rendu exige en outre exactement une requête `SELECT`, ou une opération ensembliste dont les
feuilles sont des `SELECT`. Ces contrôles prouvent une surface syntaxique revue ; ils ne prouvent
ni l'acceptation du T-SQL par Fabric ni sa sémantique.

## Matrice de capacités

La matrice du cœur est l'unique source des statuts : **55 `Conditional`, 8 `Refused`,
0 `Supported`**. Le motif par défaut est
`parity not executed against a Fabric Warehouse`.

| Capacités refusées | Motif |
| --- | --- |
| `filter:sql`, `op:expr` | Les fragments bruts sont écrits en Spark SQL et ne sont pas rendus pour une autre cible. |
| `op:split` | T-SQL n'a pas de fonction scalaire `SPLIT` indexable ; `STRING_SPLIT` est une fonction table. |
| `op:to_date` | sqlglot rend tous les formats Skifer par `STR_TO_TIME`, que la garde refuse. |
| `agg:first`, `agg:last` | T-SQL n'a pas ces agrégats et le résultat serait non déterministe sans `ORDER BY`. |
| `literal:like_backslash` | `\` est un échappement `LIKE` sur Spark et un caractère littéral sur la cible. |
| jointures à clés de même nom (refus de rendu, hors statut de matrice) | Le compilateur produit `USING`, que la garde Fabric refuse toujours. |

Principales conditions conservées par la compilation :

| Capacité | Motif exact de la matrice |
| --- | --- |
| `op:cast` | `TRY_CAST returns NULL where Spark ANSI raises; sqlglot maps type names, and the Fabric guard refuses DECIMAL or BINARY without parameters` |
| `window:row_number` | `T-SQL range dans la même partition deux clés texte qui ne diffèrent que par des espaces finales` |
| `op:length` | `T-SQL LEN ignores trailing spaces` |
| `op:round` | `Spark rounds a DOUBLE half-up on its decimal representation; T-SQL ROUND over FLOAT operates on the binary floating-point value` |
| `agg:avg` | `T-SQL AVG over an integer expression returns an integer` |
| `agg:sum` | `T-SQL SUM over an INT expression returns INT and raises on overflow; Spark returns BIGINT` |
| `literal:decimal_text` | `T-SQL type precedence implicitly converts decimal-looking text according to the compared column type` |
| `join:inner`, `join:left`, `join:right`, `join:full`, `join:left_semi`, `join:left_anti` | Ces statuts `Conditional` couvrent seulement des clés de noms différents, rendues par `ON`, `WHERE EXISTS` ou `WHERE NOT EXISTS` selon le type ; des clés de même nom sont un refus de rendu `USING`, pas une condition. |

`join:cross` est le seul autre statut `join:*` : il couvre une jointure sans clé et reste
`Conditional` faute de parité exécutée sur Warehouse.

Les comparaisons de chaînes, `COUNT(DISTINCT ...)`, les motifs `LIKE`,
`APPROX_COUNT_DISTINCT`, `SUBSTRING` et plusieurs formes sans divergence connue restent aussi
`Conditional`. `capability_report` en expose le motif ; pouvoir compiler n'est jamais une preuve
de parité.

## Catalogue et portée de publication

Un nom à une partie devient `database.schema.name`, un nom à deux parties
`database.s.name`, et trois parties restent inchangées. La casse est préservée et comparée
exactement en Python après les lectures paramétrées d'`INFORMATION_SCHEMA`. Aucun schéma n'est
créé implicitement. La collation et la résolution inter-base d'un Warehouse réel restent non
prouvées.

Le connecteur limite la publication à la base configurée : la première partie du FQN doit égaler
`database`, puis il exige que `SELECT DB_NAME()` rende exactement ce même nom avant toute
mutation. Cette protection repose encore sur deux hypothèses serveur non prouvées : `DB_NAME()`
identifie fiablement la base courante (H13), et les DDL à deux parties ainsi que `sp_rename`
s'exécutent bien dans cette base (H14). La connexion doit avoir
`connection.autocommit is True` ; un attribut absent, faux ou seulement truthy est refusé. Que ce
mode laisse les transactions explicites du connecteur se comporter comme prévu reste non prouvé
(H15).

Pour une vue, le connecteur émet `CREATE OR ALTER VIEW` ; l'acceptation de cette instruction par
un Warehouse reste non prouvée (H12). Pour une table, le connecteur valide une unique requête en
lecture seule sans réécrire le SQL de l'appelant, puis émet un CTAS vers une table de transit du
même schéma :

- `overwrite` renomme directement le transit si la cible est absente ; sinon, entre
  `BEGIN TRANSACTION` et `COMMIT TRANSACTION`, il supprime la table cible puis appelle
  `sp_rename` sur le transit (D6). Le nouvel objet ne conserve pas permissions, propriétés ni
  historique ; l'atomicité reste non prouvée ;
- `append` compare exactement les noms et les facettes de types de la cible et du transit, puis
  exécute l'`INSERT` dans une transaction explicite.

Conformément à D7, le connecteur déclare `supports_caller_transactions=True` et
`joins_caller_transaction=False`. Il refuse toute profondeur `@@TRANCOUNT` non nulle avant une
mutation, ne rejoint ni ne commit une transaction de l'appelant, et contrôle de nouveau la
profondeur autour de ses transactions. Les tests hors ligne exercent les séquences, les rollbacks
et le nettoyage ; ils ne prouvent aucun comportement du serveur.

## Hypothèses ouvertes H1–H15

| # | Hypothèse encore non prouvée | Point |
| --- | --- | --- |
| H1 | Un CTAS accepte un `WITH` en tête du `SELECT`. | 48.9 |
| H2 | `DROP TABLE` + `sp_rename` est atomique pour un lecteur concurrent. | 48.9 |
| H3 | `@@TRANCOUNT` suffit à garder les transactions à travers les pilotes. | 48.9 |
| H4 | `TRY_CAST(... AS VARCHAR(MAX))` persiste par CTAS. | 48.9 |
| H5 | Les divergences de sens relevées au [§2.1 du plan](../roadmap/48_fabric_plan.md#21-le-rendu-sqlglot-vers-fabric-ne-leve-jamais-et-se-trompe-en-silence) se manifestent comme attendu. | 48.9 |
| H6 | `INFORMATION_SCHEMA` voit immédiatement un objet créé dans la session. | 48.9 |
| H7 | Une vue du SQL analytics endpoint survit à la resynchronisation des métadonnées. | 48.10 |
| H8 | `SHALLOW CLONE` existe sur le runtime Delta Fabric. | 48.11 |
| H9 | Un FQN à trois parties se résout dans tout notebook. | 48.11 |
| H10 | Deux curseurs actifs sur une connexion sont acceptés ou refusés de façon observable. | 48.9 |
| H11 | Fabric accepte CTAS et `sp_rename` dans la transaction explicite utilisée par le connecteur. | 48.9 |
| H12 | Un Warehouse accepte l'instruction `CREATE OR ALTER VIEW` émise par le connecteur. | 48.9 |
| H13 | `DB_NAME()` identifie fiablement la base courante sur la connexion Warehouse. | 48.9 |
| H14 | Les DDL à deux parties et `sp_rename` s'exécutent dans la base courante vérifiée. | 48.9 |
| H15 | `autocommit=True` n'altère pas les transactions explicites utilisées pour publier. | 48.9 |

H12–H15 sont ajoutées ici après la documentation hors ligne du connecteur : son README, qui
s'arrête actuellement à H11, devra reprendre ces numéros lors de sa prochaine mise à jour.

La suite réelle est écrite mais n'a pas été exécutée. Tant que 48.9 n'est pas vert, le
repli D6 est de refuser `overwrite`, jamais de publier non atomiquement.

## Exemple hors ligne

[`examples/27_fabric_tsql/`](https://github.com/morzu117/skifer/tree/main/examples/27_fabric_tsql)
compile un pipeline vers le T-SQL entre crochets, affiche ses conditions, puis montre un refus
de matrice (`op:split`) et un refus de garde (`contains:[x]`). Il n'importe ni pilote ni
`skifer-fabric` et n'ouvre aucune connexion.
