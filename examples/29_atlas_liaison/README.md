# 29 · Liaison Atlas ↔ Skifer sur DuckDB

Depuis la racine du dépôt, avec l’environnement de développement Skifer activé
(extras `dev,schema,dialects` et connecteur `skifer-duckdb` au commit CI
`c86de9efc73ab17c3f3c83099c426efb6c846f5d`) :

```sh
python examples/29_atlas_liaison/run.py
```

Le script fonctionne hors ligne. Un fichier DuckDB temporaire contient les
tables et le registre de certification. Une assertion échoue si un montant,
un rang, un décompte ou une décision de certification change.

## What you should see

```text
Export Atlas valide
2026-01-01 A 140.00 EUR
2026-01-01 B 180.00 EUR
2026-02-01 A 75.00 EUR
Total refusé : Metric 'revenu_net' in model 'revenu_net': group by entite or pin it with eq
A Nord 215.00 EUR
B Sud 180.00 EUR
reports.revenu__finance : 215.00 / 180.00 EUR
Audience refusée : Audience 'local_a' lacks entitlement to entities: B
reports.revenu__local_a : 215.00 EUR
2026-12-01 : 3.6667 / 3
2026-12-02 : 6.3333 / 3
reports.revenu_net PROMOTED · RowsPerEntityPeriodCheck PASS · certificat du 2026-02-15
Sans filtre : WARN / INCOMPLETE_PERIOD · A/2026-02-01, B/2026-02-01
Janvier seul : ALLOW
Enforce sans filtre : DENY / INCOMPLETE_PERIOD avant compilation SQL
revenu-net 4.0.0 · niveau view · cible duckdb · ALLOW
Vue modifiée et manifeste rehaché : DENY / PROVENANCE_CHANGED avant compilation SQL
```

## D’où viennent les chiffres ?

1. [L’export](export/) contient les six fichiers produits par Atlas pour l’espace
   miroir DuckDB. Le script appelle `skifer atlas check-export export/`, puis
   exécute [la vue livrée](export/views/revenu_net.sql) telle quelle sur les
   [factures synthétiques](project/data.sql). Janvier fiscal commence le
   26 décembre. La facture du 26 janvier passe en février, les factures annulées
   ou de statut inconnu sont exclues.
2. Le projet place son [extension](project/models/revenu_net.extend.yaml), son
   catalogue et son référentiel à côté du modèle Atlas dans une copie temporaire.
   `SemanticEngine` interroge le revenu par mois et entité. La déclaration
   `union_rows` refuse le total sans entité. La jointure ajoute le segment en
   conservant A ou B dans le groupement.
3. `publish_group_output` matérialise les lignes A et B pour Finance. L’audience
   locale couvre seulement A. Sa demande A+B échoue avant la création de sa
   table. Un filtre d’égalité sur A permet ensuite de publier sa propre table.
4. [Le second pont](last_value/bridge.yaml) provient de la fixture reconstruite
   du dernier score. Skifer compile `keep_rank` et classe les quatorze cycles
   par ticker et jour, horodatage décroissant puis `cycle_id` croissant.
   La couche sémantique lit les six lignes retenues. Les moyennes quotidiennes
   valent 11/3 et 19/3 pour trois tickers distincts chaque jour.
   [Origine des données et adaptations de la fixture](../../tests/fixtures/atlas/last_value/README.md)
5. Le publisher DuckDB 49.11 publie le [pont du revenu](export/bridge.yaml)
   dans `reports.revenu_net`. Le script relit le `RowsPerEntityPeriodCheck`
   du run promu à partir du `run_id` du certificat dans le `DuckDBCertificationStore`.
   Le lecteur sémantique résout la table du modèle vers cette table publiée.
   Au 15 février, date du certificat, janvier est clos et complet pour A et B.
   Février reste ouvert pour les deux entités. Le 10 mars, la requête en `warn`
   sert les trois lignes et nomme les deux couples incomplets dans sa preuve.
   Le filtre sur janvier donne `ALLOW`. En `enforce`, la requête sans filtre
   est refusée avant la compilation et l’exécution du SQL sémantique.
6. En `enforce`, la même lecture de janvier donne `ALLOW` avec le certificat
   de `revenu-net` version `4.0.0`. La preuve indique le niveau `view` et la
   cible `duckdb`. Le manifeste exporté hors connexion déclare `unpinned`.
   La publication lie la version renvoyée par `DuckDBConnector.engine_version()`
   (ici `1.5.6`). Le script retire la déduction des avoirs dans la copie
   temporaire de la vue et recalcule son SHA-256 dans le manifeste. La même
   requête donne alors `DENY / PROVENANCE_CHANGED` avant compilation SQL.

## Rejouer un export frais et garder la publication

Deux variables facultatives servent à la recette en deux dépôts.
`ATLAS_EXPORT` désigne le dossier produit par `atlas export` à la place de
l'export figé `export/`. `RECETTE_DUCKDB` désigne le fichier DuckDB où publier,
conservé après l'exécution ; il ne doit pas exister. Atlas relit ensuite ce
fichier avec `atlas certificate check`. Sans ces variables, l'exécution est
inchangée.

## Portée de la recette

L’exécution couvre DuckDB uniquement. Databricks et Fabric ne sont pas exécutés.

Les tables Groupe et la table des scores utilisent l’écriture ordinaire.
Si le connecteur installé localement ne fournit pas le publisher 49.11,
le script signale que les étapes de complétude et de provenance sont ignorées. La CI exige ce
publisher. [Déroulé pour les deux dépôts](../../docs/integrations/atlas/recette.md)

Les [quatre KPI en pipelines stricts](../../tests/fixtures/atlas/kpi_suite/)
ont une recette DuckDB distincte. Depuis la racine, exécuter
`pytest tests/test_atlas_four_kpis.py` pour publier les quatre produits, lire les
métriques au grain déclaré et rejouer les refus de cardinalité, de version et de composante.
