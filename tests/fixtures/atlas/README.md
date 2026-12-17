# Contrat Atlas — export de Revenu net sur DuckDB

Les six fichiers de l’export sont copiés à l’octet depuis
`core/tests/fixtures/export/contrat-moteur.expected/` de `skifer-atlas`, au commit
`2ff1870` (plan Atlas 0049, correctif du pont). L’espace miroir `core/tests/fixtures/export/contrat-moteur/`
reprend les factures, les entités A et B et les périodes du jeu de test du moteur.
Atlas produit la référence avec `atlas export revenu-net --target duckdb --schema main`.

| Fichier livré par Atlas | Rôle |
|---|---|
| `export.yaml` | Manifeste du KPI et SHA-256 des cinq artefacts. La provenance de la référence porte `atlas_commit: 27ad8bb1c7b05a000c2d27dc3697a51c604fc956` et l’exporteur `skifer-atlas` version `0.2.11`. |
| `kpi/revenu-net.yaml` | Définition v4 de l’espace miroir, avec la clé de calendrier `fiscal_nordis` dès la source. |
| `calendars/fiscal_nordis.yaml` | Calendrier 2026.1, périodes mensuelles à bornes incluses et valeur de chaque mois. |
| `views/revenu_net.sql` | Vue DuckDB sur `main.fact_facturation`. Elle joint la CTE de calendrier `cal_fiscal_nordis_month` et filtre les entités avant la somme. |
| `models/revenu_net.yaml` | Modèle sur la vue, au grain d’une observation par mois fiscal et entité. |
| `bridge.yaml` | Produit de données `revenu-net` version `4.0.0`, projection des trois colonnes, contrat de grain et de complétude, déclaration sémantique. |

Le projet fournit le catalogue, la jointure vers ses segments et les données de
test. Ces fichiers restent donc hors du manifeste Atlas.

| Fichier du projet | Rôle |
|---|---|
| `models/revenu_net.extend.yaml` | Entité étrangère `entite` et relation `revenu_entites` de cardinalité `many_to_one`. |
| `views/entites.sql` | Vue du référentiel synthétique des segments Nord et Sud. |
| `models/entites.yaml` | Référentiel pur sur `main.atlas_entites`, une ligne par entité, sans snapshot. |
| `models/effectifs.yaml`, `views/effectifs.sql` | Snapshots synthétiques séparés, métrique d'effectif `semi_additive` par mois. |
| `models/semantic_catalog.yaml` | Catalogue reconstruit, limité aux résumés nécessaires à la découverte paresseuse. |
| [Seconde fixture](last_value/README.md) | Dernier score par ticker et par jour, issu de skifer-atlas#270. |
| `../../test_atlas_contract.py` | Données synthétiques et assertions de projection, validation et valeurs sur DuckDB brut en mémoire. |

La table de test historique `periodes_fiscales` fournit des bornes indépendantes pour
vérifier le calendrier intégré à la vue. Le référentiel contient exactement une ligne
par entité. Les deux mois de snapshots vivent dans `effectifs`.

Attendus : revenu janvier A = 140, janvier B = 180, février A = 75 ; total = 395 ;
par relation vers le segment, Nord = 215 et Sud = 180 ; effectif janvier = 26 et février = 30.
Les factures annulées et de statut nul sont exclues. Une requête d'effectif sans
mois fixé est refusée avant exécution.

Les modèles de test lisent les **vues**. Le pipeline projette leurs colonnes mais
n'est pas publié dans ce test. La validation contre la projection ne certifie
pas une relation et ne prouve pas son identité physique. Après publication réelle,
le modèle de consommation doit viser la table promue et son certificat.

```bash
skifer atlas check-export tests/fixtures/atlas
skifer semantic validate --schema tests/fixtures/atlas/models/revenu_net.yaml \
  tests/fixtures/atlas/models/revenu_net.extend.yaml \
  tests/fixtures/atlas/models/entites.yaml tests/fixtures/atlas/models/effectifs.yaml
pytest tests/test_atlas_contract.py -q
```

DuckDB est fourni par `[dev]` ; aucun import de `skifer-duckdb`, aucune session
Spark, aucun appel LLM et aucune connexion réseau ne sont nécessaires. Comme les
tests DuckDB existants du dépôt, ces tests n'ont pas de marqueur Spark et ne
demandent pas la fixture `spark`.

`semantic_catalog.yaml` est un catalogue de découverte, pas un modèle : ne pas le
passer à `--schema`. La CLI contrôle les cibles de relations entre tous les fichiers
fournis, refuse les clés dupliquées et affiche les warnings, y compris les cibles
non fournies et donc non vérifiées.

`test_kpi_output_matches_view_bridge_and_semantic_columns` compare la sortie du
nœud KPI (`group_by` et alias de mesures), les colonnes réelles via `DESCRIBE`, la
projection du pont et les dimensions/métriques de `revenu_net`.
`test_kpi_reference_copy_is_frozen_by_hash` épingle les octets du manifeste et du KPI
ainsi que la provenance écrite par Atlas. R1 vérifie les cinq empreintes du manifeste.

`test_effectifs_iso_equality_filter_compiles_and_runs` vérifie aussi l’effectif de
février (30) sur DuckDB avec un filtre d’égalité sur la date ISO.
