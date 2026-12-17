# 29 · Liaison Atlas ↔ Skifer sur DuckDB

Depuis la racine du dépôt, avec l’environnement de développement Skifer activé
(extras `dev,schema,dialects` et connecteur `skifer-duckdb` au commit CI
`76aa8f6ed8242136abd0682604a497208261e55f`) :

```sh
python examples/29_atlas_liaison/run.py
```

Le script fonctionne hors ligne avec une base DuckDB en mémoire. Il s’arrête si
un montant, un rang, un décompte ou un refus diffère du résultat attendu.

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

## Portée de la recette

L’exécution couvre DuckDB uniquement. Databricks et Fabric ne sont pas exécutés.
Dans le manifeste de Revenu net, `provenance.components.sql_engine.version`
vaut `unpinned` car Atlas exporte hors connexion. Le certificat lié à la
provenance et à la version réellement exécutée relève de 51.15, encore à livrer.

Le connecteur CI sait écrire une table Groupe. Il ne contient pas le publisher
certifié DuckDB du pilote 49.11. Une écriture ordinaire ne produit donc ni run
promu ni contrôle `RowsPerEntityPeriodCheck` pour alimenter SQLite. L’exemple
n’injecte aucun certificat. La recette vérifie C2 dans les tests qui préparent
explicitement le dernier run dans SQLite, puis interrogent le moteur en politique
`warn` sur une période ouverte. [Déroulé pour les deux dépôts](../../docs/integrations/atlas/recette.md)
