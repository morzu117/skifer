# Recette de la liaison Atlas ↔ Skifer

Un premier passage exporte la **définition canonique** de la démo Nordis pour
Databricks et vérifie ses fichiers hors connexion. Le second exporte l’espace
miroir DuckDB, dont la référence est embarquée dans Skifer. C’est sur cette
dernière livraison que l’on vérifie les chiffres. Prévoir deux terminaux, un
par dépôt, un shell Bash ou Zsh, Git et `uv`.

## 1. Préparer Atlas et vérifier la démo

Dans le premier terminal, partir de la racine du dépôt **skifer-atlas**. Garder
ce terminal pour les étapes 1 à 4, 7 et 8. La révision Atlas `cc1dacd` porte
tout le Plan 51 : le `data_product` du KPI recopié dans le pont (`2ff1870`),
`atlas certificate check` (plan Atlas 0050), l’export d’une déclinaison (0051),
la mesure du gabarit (0052), l’export en pipeline strict (0053) et la
comparaison des deux compilateurs (0054). Depuis 0053, un KPI du gabarit
s’exporte par défaut en pipeline : les étapes 2 à 4 rejouent le chemin `view`
historique avec `--construction view`, l’étape 8 le chemin `pipeline`. La copie locale isole l’essai sur arbre sale.
Les sorties restent en dehors de cette copie.

```sh
RECETTE=$(mktemp -d)
git clone --quiet --local . "$RECETTE/atlas"
git -C "$RECETTE/atlas" checkout --quiet --detach cc1dacd
cd "$RECETTE/atlas/core"
uv sync
source .venv/bin/activate
cd ../examples/espace-nordis
atlas check kpis/revenu-net.yaml
```

Attendu : `0 erreur(s), 0 avertissement(s), 0 info(s)`. Si la synchronisation
échoue, vérifier l’accès aux dépendances de `core/uv.lock`. Si le contrôle échoue,
reprendre le diagnostic du nœud ou du calendrier dans cet espace.

## 2. Exporter le canonique Nordis pour Databricks

```sh
atlas export revenu-net --construction view --target databricks --entities nordis-fr,nordis-de --out "$RECETTE/databricks"
skifer atlas check-export "$RECETTE/databricks" --json
cat "$RECETTE/databricks/export.yaml"
```

Attendu : export écrit, puis `"valid": true` et `"violations": []`. Le manifeste
annonce le chemin `view`, le dialecte `databricks`, le calendrier `fiscal_nordis`
et les entités **FR, DE, AT**. Les deux identifiants de la commande sélectionnent
des périmètres dans `atlas.yaml` : celui de `nordis-de` couvre DE et AT.
Un écart de périmètre se recherche dans ces déclarations et dans le filtre de
`views/revenu_net.sql`. Une violation `Rn` renvoie à la
[table des contrôles du contrat](contrat-v1.md#regles-entre-fichiers).

## 3. Obtenir trois refus distincts

Toujours dans l’espace Nordis temporaire, exécuter chaque refus séparément.
Pour les deux premiers, la ligne `code=1` et le diagnostic nommé ci-dessous
sont tous deux attendus.

```sh
atlas export revenu-net --construction view --target duckdb --entities nordis-fr,nordis-de --out "$RECETTE/mauvaise-cible"
echo "code=$?"
```

Attendu : `Plateforme différente : source n01 (gold.finance.fact_facturation) sur databricks, cible duckdb.`
En cas d’écart, vérifier la plateforme de la source canonique et le dossier actif.

```sh
touch recette-arbre-sale
atlas export revenu-net --construction view --target databricks --entities nordis-fr,nordis-de --out "$RECETTE/arbre-sale"
echo "code=$?"
rm recette-arbre-sale
git status --short
```

Attendu : `Arbre Git non propre`, puis aucune sortie de Git après retrait du
témoin. Une autre ligne de statut indique quel fichier empêche le prochain export.

```sh
cd "$RECETTE/atlas/core"
pytest -q --basetemp "$RECETTE/cas-sans-metrics" 'tests/repo/test_export.py::test_definition_refusals[metrics-revenu_net]'
ESPACE=$(find "$RECETTE/cas-sans-metrics" -type f -name atlas.yaml)
cd "$(dirname "$ESPACE")"
atlas export revenu-net --target duckdb --out "$RECETTE/sans-metrics"
echo "code=$?"
```

Attendu : `1 passed`, puis `n03 : la mesure « revenu_net » manque dans metrics.`
et `code=1`. Le test prépare l’espace en retirant uniquement `metrics` du KPI dans son dépôt
jetable propre, appelle `atlas export` et vérifie le code 1, le nom
`revenu_net` dans le diagnostic et l’absence du dossier de sortie. Si un autre
motif apparaît, vérifier que le KPI a un agrégat de sortie et que la modification
est dans le commit du jeu de test.

## 4. Exporter le miroir DuckDB et comparer les six fichiers

```sh
cd "$RECETTE/atlas/core/tests/fixtures/export/contrat-moteur"
atlas export revenu-net --construction view --target duckdb --schema main --out "$RECETTE/duckdb"
skifer atlas check-export "$RECETTE/duckdb" --json
```

Attendu : aucune violation. En cas d’écart, vérifier que l’espace est
`contrat-moteur`, que le schéma est `main` et que la cible est `duckdb`.

```sh
python - "$RECETTE/duckdb" ../contrat-moteur.expected <<'PY'
from pathlib import Path
import subprocess
import sys
import yaml

actual, reference = map(Path, sys.argv[1:])
def files(root):
    return {p.relative_to(root): p.read_bytes() for p in root.rglob("*") if p.is_file()}

got, want = files(actual), files(reference)
assert got.keys() == want.keys(), got.keys() ^ want.keys()
manifest = Path("export.yaml")
head = subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip()
assert yaml.safe_load(got[manifest])["provenance"]["atlas_commit"] == head
ref = yaml.safe_load(want[manifest])["provenance"]["atlas_commit"]
line = f"  atlas_commit: {head}\n".encode()
assert got[manifest].count(line) == 1
got[manifest] = got[manifest].replace(line, f"  atlas_commit: {ref}\n".encode())
for path in want:
    assert got[path] == want[path], path
print(f"{len(want)} fichiers identiques après vérification de provenance.atlas_commit")
PY
```

Attendu : `6 fichiers identiques après vérification de provenance.atlas_commit`.
Le SHA du nouvel export doit être celui de l’espace testé. La comparaison
normalise cette seule ligne en mémoire. Un autre écart donne le chemin à examiner :
définition source, SQL et versions de l’exporteur et du parseur sont les
premiers éléments à comparer. Conserver les sorties pour l’inspection.

## 5. Exécuter Skifer puis valider le modèle et son extension

Dans le second terminal, partir de la racine du dépôt **skifer** contenant
l’exemple 29. Préparer un environnement jetable avec les versions du verrou
Skifer et le connecteur épinglé par la CI. L’extra `spark` sert aux imports du
`conftest.py` commun aux tests de l’étape 6. L’exemple fonctionne aussi avec
les seuls extras `dev,schema,dialects` et le connecteur. Aucune session Spark
n’est démarrée dans ce parcours.

```sh
ESSAI=$(mktemp -d)
UV_PROJECT_ENVIRONMENT="$ESSAI/venv" uv sync --frozen --extra dev --extra schema --extra dialects --extra spark
source "$ESSAI/venv/bin/activate"
uv pip install --no-deps 'skifer-duckdb @ git+https://github.com/morzu117/skifer-duckdb@c86de9efc73ab17c3f3c83099c426efb6c846f5d'
python examples/29_atlas_liaison/run.py
```

Attendu : les trois revenus, les deux segments, les tables par audience, les
deux refus, les deux moyennes et les décisions de complétude et de provenance détaillés ci-dessous. Le script vérifie les
valeurs par assertions. Si un import échoue, vérifier l’environnement actif.
Si un chiffre change, retrouver la première assertion en échec avant de
comparer la vue livrée au calendrier ou le résultat du pont aux scores.

La validation de la relation doit voir ensemble le modèle livré, l’extension
**sœur** et son modèle cible. Assembler la même disposition que le script dans
un dossier temporaire.

```sh
EXEMPLE=examples/29_atlas_liaison
LIVRAISON="$ESSAI/livraison"
cp -R "$EXEMPLE/export" "$LIVRAISON"
cp "$EXEMPLE/project/models/"*.yaml "$LIVRAISON/models/"
skifer semantic validate --schema "$LIVRAISON/models/revenu_net.yaml" \
    "$LIVRAISON/models/revenu_net.extend.yaml" "$LIVRAISON/models/entites.yaml"
```

Attendu : les trois chemins sont valides (code 0). Les six avertissements
signalent des descriptions manquantes sur les dimensions et métriques des
deux modèles. Une cible non vérifiée signifie que
`entites.yaml` manque à la commande. Vérifier le nom de fichier frère et
`extends: revenu_net` si l’extension ne s’apparie pas au modèle.

### Publication certifiée du revenu et lecture en mars

L’exemple publie le pont livré pour `revenu-net` version `4.0.0` dans
`reports.revenu_net`. Le publisher 49.11 enregistre le contrôle dans le même
fichier DuckDB que la cible. Le connecteur épinglé à `c86de9e` restitue le
`run_id` du certificat, qui permet de retrouver les résultats de cette publication.
Le certificat date du 15 février. À cette date, le délai de clôture de trois
jours est écoulé pour janvier. Février se termine le 25 et reste ouvert.
La requête du 10 mars utilise cette date de certification pour les deux entités.

```text
reports.revenu_net PROMOTED · RowsPerEntityPeriodCheck PASS · certificat du 2026-02-15
Sans filtre : WARN / INCOMPLETE_PERIOD · A/2026-02-01, B/2026-02-01
Janvier seul : ALLOW
Enforce sans filtre : DENY / INCOMPLETE_PERIOD avant compilation SQL
```

### Comparer les lignes visibles au certificat

À l’étape 5, l’opérateur local lit les totaux de `reports.revenu_net`.
Le lecteur dispose du seul scope `contracts:read`. Le script regroupe les lignes
publiées par entité, soumet ces observations, puis répète la vérification avec
la seule observation de A. La réponse identifie le dataset, la date du certificat
et le verdict. Sortie attendue du script :

```text
Totaux opérateur · A = 2, B = 1
Vérification lecteur · complete
Vérification lecteur · partial
```

### Vérifier la provenance du même certificat

Toujours à l’étape 5, `run.py` relit janvier en `enforce`. La preuve retrouve
le hash du contrat certifié pour la table promue, le niveau `view` et la cible
`duckdb`. Le manifeste hors connexion déclare `unpinned`. La publication lie
la version réelle de DuckDB rapportée par le connecteur (ici `1.5.6`).

Le script retire ensuite la déduction des avoirs dans la copie temporaire de
la vue et met à jour son SHA-256 dans le manifeste. La même requête sur janvier
est refusée avant la compilation et l’exécution du SQL sémantique.

```text
revenu-net 4.0.0 · niveau view · cible duckdb · ALLOW
Vue modifiée et manifeste rehaché : DENY / PROVENANCE_CHANGED avant compilation SQL
```

## 6. Relire les décisions sur leurs preuves exécutables

```sh
pytest -q tests/test_atlas_export_contract.py::test_exported_calendar_exactly_matches_joined_calendar \
    'tests/test_atlas_export_contract.py::test_cross_file_rule_mutations_are_isolated[R8-semantic-additivity-missing]' \
    tests/test_atlas_last_value.py::test_d3_refuses_daily_query_on_original_declaration \
    tests/test_atlas_manifest.py::test_combine_guard_in_both_resolve_paths \
    'tests/test_atlas_completeness.py::test_close_uses_certificate_not_query_clock[warn-WARN]'
```

Attendu : `7 passed`. Pour diagnostiquer un écart, le nom du test indique la
décision en jeu.

| Décision | Observation attendue | Où regarder en cas d’écart |
|---|---|---|
| D1 · calendrier | La CTE de la vue reprend les bornes incluses et la `value` de chaque mois fiscal. Janvier (26 déc. – 25 janv.) donne A = 140 et B = 180. Février donne A = 75. | Calendrier 2026.1, grain `month`, fuseau `Europe/Paris` et jointure de `date_facture`. |
| D2 / D3 · additivité | Retirer `additivity` du modèle Atlas déclenche R8. Avec la déclaration initiale `non_additive`, grouper par jour perd le grain ticker et les deux métriques sont refusées. La déclaration livrée `semi_additive` fixe le jour. | Comparer les métriques du manifeste, du modèle livré et du modèle original dans la fixture `last_value`. |
| D4 · rang k | Le pont compilé garde le rang 1 par ticker et jour. Les 1er et 2 décembre donnent respectivement 3,6667 / 3 et 6,3333 / 3. | Ordre `scored_at desc`, départage `cycle_id asc`, puis moyenne des scores retenus et compte distinct. |
| D5 · multi-entités | `union_rows` refuse le total sans entité. La jointure du projet garde A/Nord = 215 et B/Sud = 180. Le test séparé `combine_results` donne 395 pour A+B et NULL pour un groupe auquel manque une entité. | Mode de chaque métrique, dimension entité du modèle racine, périmètre, calendriers, devise ou conversion déclarée. |
| D6 · sortie Groupe | Sur `single_provider`, `revenu__finance` contient les deux entités. `local_a` est refusée pour B, puis `revenu__local_a` contient 215 après filtrage sur A. | Déclaration de l’audience et filtre du modèle racine. Le moteur recontrôle à la publication. L’opérateur accorde et retire les droits de lecture sur la plateforme. |
| 51.9 C2 · complétude | Sur la table de revenu certifiée, `warn` sert les trois lignes et nomme février pour A et B. Janvier seul est autorisé. En `enforce`, la requête sans filtre est refusée avant compilation. | Retrouver le contrôle via le `run_id` du certificat DuckDB, puis vérifier les comptes, la fin de période, le fuseau, le délai et la date du certificat. |
| D9 · visibilité | L’opérateur lit A = 2 et B = 1. Le lecteur obtient `complete`, puis `partial` en omettant B. | Vérifier les scopes, les comptes C1 du dernier run promu et les entités attendues de son contrat. |

Pour vérifier aussi les changements de calendrier et de version du moteur,
exécuter la suite de provenance. Elle vérifie le refus en `enforce`, les deux
lignes servies avec avertissement en `warn` et la republication du contrat.

```sh
pytest -q tests/test_atlas_provenance.py
```

## 7. Contrôler depuis Atlas la table publiée

Ce dernier passage relie les deux dépôts sur une même publication. Skifer
publie **l’export de l’étape 4**, et non l’export figé de l’exemple. Atlas relit
ensuite la table servie et la compare à son certificat. La définition n’est
couverte que si le certificat cite le commit de l’espace relu. Il faut donc
publier l’export produit par ce clone.

Dans le second terminal, reporter la valeur de `RECETTE` affichée par
`echo "$RECETTE"` dans le premier, puis publier dans un fichier conservé :

```sh
RECETTE=<dossier de l’étape 1>
ATLAS_EXPORT="$RECETTE/duckdb" RECETTE_DUCKDB="$RECETTE/publication.duckdb" \
    python examples/29_atlas_liaison/run.py
```

Attendu : la même sortie qu’à l’étape 5. `RECETTE_DUCKDB` ne doit pas exister.
Le script refuse de réutiliser un fichier.

Dans le premier terminal, toujours dans l’espace `contrat-moteur` :

```sh
atlas certificate check revenu-net --table reports.revenu_net --schema main \
    --duckdb "$RECETTE/publication.duckdb"
```

Attendu, code de sortie `0` :

```text
Certificat : certifié — Run … promu le 2026-02-15…
Définition : couverte — Commit certifié <HEAD du clone>, revenu-net v4.
Lecture : complète — Comptes identiques pour chaque entité.
Entité | Certifié | Observé
A | 2 | 2
B | 1 | 1
```

Le contrôle reprend `--schema` et `--entities` d’`atlas export` avec les mêmes
valeurs par défaut. Il ne les déduit jamais de `--table`. Relancer la commande
avec `--schema reports` : la définition reste couverte, mais les artefacts du
réexport diffèrent de ceux du certificat. La sortie annonce `Certificat : expiré`
et rappelle `schema=reports`, avec le code `3`.

Pour la lecture partielle, retirer les lignes de B d’une copie :

```sh
cp "$RECETTE/publication.duckdb" "$RECETTE/partielle.duckdb"
python -c "import duckdb, sys; duckdb.connect(sys.argv[1]).execute(\"DELETE FROM main.fact_facturation WHERE entite = 'B'\")" \
    "$RECETTE/partielle.duckdb"
atlas certificate check revenu-net --table reports.revenu_net --schema main \
    --duckdb "$RECETTE/partielle.duckdb" --json
```

Attendu : `"reading": {"status": "partielle", …}`, B certifié à 1 et non observé,
code `3`. Atlas ouvre le fichier en lecture seule. Le registre est écrit par
Skifer avec DuckDB 1.5.6 et relu par Atlas avec sa propre version de DuckDB.
Un refus de lecture du registre rend `indisponible (droits)` sans aucun total
(code `4`). Le code d’`atlas compare` ne reflète pas ces verdicts. Une
automatisation appelle `atlas certificate check`.

## 8. Rejouer les points 51.10 à 51.14

Toujours dans le premier terminal, environnement Atlas actif. Chaque commande
écrit hors de la copie et passe le vérificateur du moteur épinglé.

**51.10 — périmètre d’une déclinaison dans la vue.** Dans l’espace Nordis :

```sh
cd "$RECETTE/atlas/examples/espace-nordis"
atlas export revenu-net --variant nordis-de --target databricks --out "$RECETTE/nordis-de"
skifer atlas check-export "$RECETTE/nordis-de" --json
grep -rl row_policy "$RECETTE/nordis-de" | wc -l
```

Attendu : `"valid": true`, puis `0`. Le manifeste ne déclare que DE et AT, et le
périmètre filtre les sources avant toute agrégation. Les totaux de deux
déclinaisons égalent ceux d’`atlas compare --variants` : c’est le test
`core/tests/repo/test_export.py::test_variant_views_match_compare`.

**51.11 — tableau des causes du gabarit.**

```sh
python "$RECETTE/atlas/scripts/mesure_gabarit.py" "$RECETTE/atlas/examples/espace-nordis"
```

Attendu : `Dans le gabarit | 8 | 0`, toutes les causes à 0 et aucun nom de page,
de nœud ni de table dans la sortie. Sur un corpus privé, le même script ne rend
que ce tableau agrégé (`docs/guides/mesure-gabarit.md` dans Atlas).

**51.12 et 51.13 — les quatre KPI en pipeline strict.**

```sh
for kpi in revenu-net:databricks marge-brute:databricks panier-moyen:databricks taux-de-service:snowflake; do
  atlas export "${kpi%%:*}" --target "${kpi##*:}" --out "$RECETTE/pipeline-${kpi%%:*}"
  skifer atlas check-export "$RECETTE/pipeline-${kpi%%:*}" --json
done
grep -A2 "build:" "$RECETTE/pipeline-panier-moyen/export.yaml"
```

Attendu : quatre `"valid": true` et `path: pipeline`, sans dossier `views/`.
`marge-brute` et `panier-moyen` lisent la table publiée de `revenu-net` avec
`depends_on` (produit et version), joignent sur `(mois_fiscal, entite)` avec
`cardinality: one_to_one` et `check: required`, et livrent leur ratio comme
métrique `type: derived`. `taux-de-service` rattache ses dates au calendrier
civil (`calendar_period` avec `calendar: civil`). Les valeurs de ces pipelines
sur DuckDB (revenu net 140, marge brute 90, panier moyen 70, taux de service
0,5) sont vérifiées côté moteur par `tests/test_atlas_four_kpis.py` et
`tests/test_atlas_export_compile.py`.

**51.14 — les deux compilateurs sur le fichier publié de l’étape 7.** Dans
l’espace `contrat-moteur` :

```sh
cd "$RECETTE/atlas/core/tests/fixtures/export/contrat-moteur"
atlas compare . revenu-net --duckdb "$RECETTE/publication.duckdb" --db "$RECETTE/atlas.duckdb"
```

Attendu, code `0` : une ligne de versions (`Skifer`, `SQLGlot`, tolérance), puis
trois cellules où le SQL du moteur et celui d’Atlas donnent 140, 180 et 75. La
comparaison exécute d’abord les pré-contrôles de jointure du moteur : un doublon
de clé l’arrête avant le SQL du KPI. Un écart est affiché avec les deux valeurs,
jamais arbitré ; sur la fixture de `taux-de-service`, une entité hors périmètre
apparaît ainsi côté Atlas seulement (`missing: skifer`). Une version différente
de Skifer ou de SQLGlot marque un résultat relu comme « à relancer ».

**Sonde réelle Fabric (hors CI, lecture seule).** Elle exécute le SQL du moteur
sur un point SQL Fabric et le compare à DuckDB, sans créer d’objet. Exporter
`ATLAS_FABRIC_HOST`, `ATLAS_FABRIC_DATABASE` et `ATLAS_FABRIC_TOKEN` (jeton
obtenu par l’outil OAuth d’Atlas, voir son `docs/guides/fabric-mode-operatoire.md`),
puis :

```sh
cd "$RECETTE/atlas/core"
pytest -q -p no:cacheprovider -m fabric tests/test_fabric_real.py::test_pipeline_revenu_net_moteur
```

Attendu : `1 passed`. Sans les variables, `1 skipped`.

## Sur Databricks (facultatif)

L’export de l’étape 2 prépare le DDL. Pour l’exécuter ultérieurement, il faut
un SQL warehouse accessible, une identité autorisée à l’utiliser et une session
dans le catalogue de test voulu. Les relations synthétiques
`gold.finance.fact_facturation` et `gold.finance.dim_date` doivent fournir les
colonnes lues par `n01` et `n06`, avec une date comptable par jour. Prévoir les
droits d’usage sur les catalogues et schémas, de lecture des sources et de
création de vue dans le schéma de destination `main` du catalogue courant.
Le nom `main.atlas_revenu_net` doit y être libre pour le `CREATE VIEW` livré.

Le fichier à soumettre au warehouse est `databricks/views/revenu_net.sql` sous
le dossier temporaire Atlas. À la relecture, vérifier le grain mois fiscal ×
entité, les valeurs FR/DE/AT selon les lignes présentes et le calcul sur la date
comptable de la démo. Les chiffres A/B appartiennent au miroir DuckDB. Cette
recette locale ne soumet aucune instruction au warehouse.

## Limites connues

- Atlas épingle Skifer à `c363005337ee6b74a9e68e3e9402576240939921` dans
  `core/pyproject.toml`, en attendant une version publiée avec le vérificateur.
  Le manifeste enregistre le commit de l’espace Atlas, l’exporteur et SQLGlot.
- La version du moteur enregistrée par la comparaison 51.14 est celle du paquet
  (`4.2.0`) : tant qu’aucune version n’est publiée, deux commits du moteur ne se
  distinguent pas par ce numéro.
- La mesure 51.11 sur un corpus réel reste à faire hors dépôt ; le dépôt ne
  contient que le tableau de la démonstration.
- Le contrôle 51.17 est exécuté sur DuckDB. Sur Databricks, il est testé contre
  un faux serveur ; la sonde réelle demande une publication existante sur le
  warehouse. L’écran de comparaison n’affiche pas encore les trois verdicts ;
  la CLI et l’API les rendent. Fabric reste hors de l’essai.
