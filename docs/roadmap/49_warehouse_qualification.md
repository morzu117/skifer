# 49.6 C — Qualification du SQL warehouse

Qualification du 8 décembre 2026 sur le Serverless Starter Warehouse 2X-Small, avec le profil `atlas-free`, le pilote SQL 4.10.0 et le SDK 0.173.0. Les tests empruntent une connexion DB-API et travaillent dans `workspace.skifer_qualification`. Chaque session choisit son préfixe `skifer_q_<uuid>_`.

## Verdict par opération

| Opération | Identifiant serveur | Conservation après échec | Transaction appelante | Capacité publiée |
|---|---|---|---|---|
| Vue ordinaire | Oui | La définition invalide échoue à l’analyse. Les lignes et les colonnes de la vue précédente restent identiques. | Le warehouse refuse le DDL de remplacement. | Création, remplacement et relecture hors transaction. |
| Append | Oui, sur l’INSERT natif | Une erreur d’évaluation pendant l’INSERT conserve les lignes et les colonnes. | Le warehouse refuse l’INSERT sur la table Delta témoin créée avec les options par défaut. | Refus avant mutation dans le connecteur. |
| Overwrite | Oui, sur le remplacement natif | Une erreur d’évaluation pendant le remplacement conserve les lignes et les colonnes. | Le warehouse refuse le DDL de remplacement. | Refus avant mutation dans le connecteur. |

Le jeu de mesures distingue `BEGIN`, qui échoue à l’analyse, de `BEGIN TRANSACTION`, accepté par ce warehouse. Après le refus de publication, le test exécute `ROLLBACK` sur la même connexion et relit la cible. La comparaison porte sur toutes les lignes et les métadonnées ordonnées des colonnes, avec nom, type et nullabilité.

`DESCRIBE DETAIL` donne `delta` après les deux écritures SQL natives. La qualification exige aussi la conformité du connecteur. Sa déclaration `writes` reste vide et sa garantie de format reste fausse pour les deux modes.

## Conformité, sémantique et parité

La sous-classe déclare `supports_caller_transactions = False` et `joins_caller_transaction = False` pour les écritures sur cette surface. Les commandes d’ouverture et de rollback restent testées dans les mesures C0. Le contrat demande de laisser `append_checks_types` absent tant qu’aucun append n’est annoncé.

Lors de la qualification initiale, le kit a ouvert une transaction sur une table témoin créée avec les options par défaut. Le premier `INSERT` a échoué avec `TRANSACTION_NOT_SUPPORTED.WRITE_NON_CATALOG_MANAGED_TABLE`. Avec la déclaration corrigée, le test hérité vérifie le refus de l’overwrite sans mutation. La participation à une transaction appelante sur une table `catalogManaged` reste non mesurée.

Le test sémantique réutilise le modèle Board, sa politique de ligne et les deux locataires. Seul le nom physique de la table est adapté. La vue ordinaire conserve la colonne locataire et ses quatre lignes sont relues après publication.

Les 39 cas du corpus de parité comparent les trois exécutions, DataFrame Spark local, SQL Spark local et SQL warehouse. Ils couvrent les projections, les agrégations, les jointures, les calculs, les doublons nuls, la somme entière et les trois formes de filtre. Les comparaisons utilisent la normalisation de valeurs du harnais, conservent les doublons et vérifient l’ordre et les types natifs de toutes les colonnes, y compris précision et échelle décimales.

## Rejouer

Renseigner les quatre variables `SKIFER_DBX_PROFILE`, `SKIFER_DBX_WAREHOUSE_ID`, `SKIFER_DBX_CATALOG` et `SKIFER_DBX_SCHEMA` avec les accès de qualification. La session possède ses objets jetables et vérifie leur suppression en teardown.

```sh
SKIFER_LIVE_QUALIFICATION=databricks_warehouse PYSPARK_PYTHON="$PWD/.venv/bin/python" \
  .venv/bin/python -m pytest tests/test_databricks_warehouse_connector.py tests/parity -m live -rA
```

La garde 49.3b vérifie le marqueur et le succès pytest. Les tests vérifient donc aussi un identifiant émis par le serveur. Les cas du kit qui exigent un mode non annoncé sont comptés comme sautés.

## Sortie de la session

Session initiale de 49.6c, avant correction de la déclaration.

```text
view statement_id=01f1f305-c66b-185f-968c-6b92961a0ee2
append statement_id=01f1f305-c8c2-1245-ac2d-ca544580dc5f
append format=delta
overwrite statement_id=01f1f305-cc2a-1074-a4e7-4976f6f56b15
overwrite format=delta
view rows_and_schema_preserved=True
append rows_and_schema_preserved=True
overwrite rows_and_schema_preserved=True
view BEGIN=syntax_error BEGIN_TRANSACTION=01f1f305-d451-192c-8bbe-e7ed4c3c92dc write=TRANSACTION_NOT_SUPPORTED.COMMAND ROLLBACK=01f1f305-d4a7-14d1-96d1-d59fa7ea4d23 target_restored=True
append BEGIN=syntax_error BEGIN_TRANSACTION=01f1f305-d6db-1e9d-9b81-4637c3d5c926 write=TRANSACTION_NOT_SUPPORTED.WRITE_NON_CATALOG_MANAGED_TABLE ROLLBACK=01f1f305-d740-1480-84d5-97a13d9466bf target_restored=True
overwrite BEGIN=syntax_error BEGIN_TRANSACTION=01f1f305-d963-111b-9770-b369b1f8228d write=TRANSACTION_NOT_SUPPORTED.COMMAND ROLLBACK=01f1f305-d9ca-1627-aa5d-b89a177767a2 target_restored=True
FAILED tests/test_databricks_warehouse_connector.py::TestWarehouseConformance::test_publication_obeys_caller_transaction_declaration
===== 1 failed, 75 passed, 7 skipped, 198 deselected in 133.75s (0:02:13) ======
workspace.skifer_qualification skifer_q_* count=0
```

## Re-dev 1

Rejeu sur le même warehouse après correction de la déclaration. Les sept cas sautés exigent un mode d’écriture que le connecteur refuse.

```text
view statement_id=01f1f307-74ad-1e14-aacb-4f98bc2c717c
append statement_id=01f1f307-77bf-156c-b45d-c58511ee3330
append format=delta
overwrite statement_id=01f1f307-7aa7-13f1-acbb-394d67fb5b88
overwrite format=delta
view rows_and_schema_preserved=True
append rows_and_schema_preserved=True
overwrite rows_and_schema_preserved=True
view BEGIN=syntax_error BEGIN_TRANSACTION=01f1f307-82f4-1f40-b52a-4fed130113ad write=TRANSACTION_NOT_SUPPORTED.COMMAND ROLLBACK=01f1f307-834f-1a44-920d-f99cf8a0f109 target_restored=True
append BEGIN=syntax_error BEGIN_TRANSACTION=01f1f307-859c-15d2-84b1-c07f950f29ae write=TRANSACTION_NOT_SUPPORTED.WRITE_NON_CATALOG_MANAGED_TABLE ROLLBACK=01f1f307-85ef-1403-97d2-8e0685ef00de target_restored=True
overwrite BEGIN=syntax_error BEGIN_TRANSACTION=01f1f307-8848-11da-90a8-947e1516903b write=TRANSACTION_NOT_SUPPORTED.COMMAND ROLLBACK=01f1f307-88b5-1e03-93f4-7ac4167492f6 target_restored=True
PASSED tests/test_databricks_warehouse_connector.py::TestWarehouseConformance::test_publication_obeys_caller_transaction_declaration
========== 76 passed, 7 skipped, 198 deselected in 135.91s (0:02:15) ===========
workspace.skifer_qualification skifer_q_* count=0
```
