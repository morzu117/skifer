# Intégrer Atlas à Skifer

Le contrat suit ce chemin : **graphe virtuel Atlas → vue SQL nommée → modèle
sémantique Skifer → publication certifiée**. Atlas génère ; Skifer valide et
possède le format. Une divergence de définition d'un KPI s'arbitre **dans Atlas**,
puis se repropage dans la vue et le modèle. Skifer ne propose pas d'override du sens.

## État du pont

Le plan Atlas 0049 livre `atlas export`. La fixture de Revenu net reprend à l’octet
les six fichiers produits pour DuckDB depuis l’espace miroir `contrat-moteur`
de `skifer-atlas`, au commit de référence `d3a57c3`. Le projet Skifer fournit
le catalogue, les modèles illustratifs `entites` et `effectifs` et l’extension
qui relie le revenu aux segments Nord et Sud.
[Fixture de contrat et provenance](https://github.com/morzu117/skifer/tree/main/tests/fixtures/atlas)

Le [contrat d'export Atlas v1](contrat-v1.md) décrit le manifeste strict qui lie
la définition, la vue, le modèle, le pont, le calendrier et leurs hashes.

## Vérifier chaque export dans la CI Atlas

Depuis le checkout Skifer épinglé par la CI, installer les extras `schema` et
`dialects` pour valider aussi les exports qui contiennent une vue SQL.

```bash
python -m pip install '.[schema,dialects]'
skifer atlas check-export "$EXPORT_DIR"
```

Passer le dossier contenant `export.yaml`. La commande lit le schéma fourni par
le paquet et contrôle les règles R1 à R15. Le code de sortie vaut `0` pour un
export valide, `1` pour un écart ou une erreur de lecture ou de validation, et
`2` pour une erreur d’usage. Chaque écart occupe une ligne `Rn: message`.
Avec `--json`, la sortie standard contient `valid` et la liste ordonnée
`violations` (champs `rule` et `message`). Une erreur technique est décrite sur
la sortie d’erreur. Exécuter également `skifer semantic validate --schema` sur
les modèles livrés pour contrôler leurs références sémantiques.

## Seconde fixture — dernier score par ticker et par jour

Sur les 14 cycles synthétiques de skifer-atlas#270, le pipeline de `n03` retient la
ligne au `scored_at` le plus récent pour chaque couple `(ticker, day)`.
À partir de ces lignes, `SemanticEngine` retrouve sur DuckDB les moyennes
quotidiennes de `n04` (3,6667 et 6,3333) et trois tickers distincts chaque jour.
Quatre tickers apparaissent sur la période. Additionner les comptes journaliers
en donnerait six. [Fixture et provenance](https://github.com/morzu117/skifer/tree/main/tests/fixtures/atlas/last_value)

Le modèle brut refuse la moyenne par jour sur les cycles. Sur la relation de
`n03`, D3 refuse aussi le groupement par jour avec la déclaration originale
`non_additive`, car le grain inclut `ticker`. Le modèle livré déclare les deux
métriques `semi_additive` sur `day`. Le calcul quotidien passe et chaque
agrégation sur les deux jours est refusée avant SQL.

Le pont calcule `day` depuis `demo.scores`, puis `keep_rank` sélectionne le rang 1
par ticker et jour, dans l’ordre décroissant de `scored_at` avec départage par
`cycle_id` croissant. DuckDB exécute le SELECT compilé depuis ce pipeline YAML,
sans SQL écrit à la main pour `n03`. R14 vérifie la correspondance avec le
`last_value` de chaque métrique du manifeste.

### Comptes à la publication certifiée

Les deux ponts déclarent les colonnes à compter dans leur contrat. Pour le pont
de facturation, R15 vérifie sur la fixture que ce bloc correspond au manifeste.

```yaml
contract:
  completeness:
    entity_column: entite
    period_column: mois_fiscal
    expected_entities: [A, B]
```

`RowsPerEntityPeriodCheck` compte les lignes du pont après transformation. Si
seule A a des lignes sur un mois, la certification enregistre zéro pour B sur
ce mois. Les comptes restent dans le store du run. Au-delà de 10 000 couples,
le contrôle enregistre une erreur de sévérité `warning` et la promotion peut
aboutir. À la requête, le moteur compare les comptes du dernier run promu au
seuil du manifeste, et la clôture de la période augmentée du délai à la date
du certificat. Les filtres d’entité et de temps délimitent les couples touchés.
Pour une période incomplète ou des comptes indisponibles, `warn` sert toutes
les lignes de la requête et signale `INCOMPLETE_PERIOD` dans la preuve et la
provenance. `enforce` refuse la requête et `supervised` demande une revue
humaine. En `off`, le moteur ne consulte pas le store.

Sur DuckDB et Spark, `ExpectedEntitiesCheck` exige aussi que chaque entité
attendue ait au moins une ligne dans la sortie du pont, toutes périodes
confondues. Une entité absente place la publication en quarantaine.
L’opérateur local peut lire la somme par entité avec `skifer certification totals DATASET`
(scope `control_totals:read`). Un lecteur disposant de `contracts:read` peut
soumettre ses observations et obtenir le verdict décrit dans la
[recette](recette.md#comparer-les-lignes-visibles-au-certificat).

Pour un même sujet et un même dataset, le service accepte cinq vérifications par
run promu. Chaque verdict permet encore de tester une hypothèse sur les comptes.
Un service distant qui expose `verify` doit conserver ce budget et authentifier
fortement le sujet. Le compteur réside en mémoire dans le processus du service.
Les invocations successives de la CLI ont chacune leur processus et l’opérateur
local dispose déjà de `control_totals:read`. MCP n’expose pas `verify`.

## 1. Nommer et vérifier la relation de sortie

Le document `revenu-net` décrit les factures validées, le calcul
`montant_ttc - montant_taxes - avoirs`, puis une agrégation par
`(mois_fiscal, entite)`. Exposer cette sortie dans une relation nommée :

```text
main.atlas_revenu_net(mois_fiscal, entite, revenu_net)
```

La vue doit porter les transformations du graphe, les filtres et la politique de
nulls. Le calendrier fiscal doit avoir des bornes explicites, fournies par Atlas ;
il ne se déduit pas du mot « mois ». Dans l’espace miroir, les entités A et B partagent le
calendrier `fiscal_nordis` version `2026.1`. La vue exportée joint la date de
facture aux bornes incluses de chaque période et projette sa `value` dans
`mois_fiscal`. Les variations nationales de formule restent une responsabilité Atlas.

Le test crée les vues sur **DuckDB brut en mémoire**, sans `skifer-duckdb`, sans
Spark et sans LLM. Il vérifie le revenu total (395), la répartition via une relation
entre modèles (Nord 215, Sud 180) et l'effectif de deux snapshots (janvier 26,
février 30). Le référentiel `entites` contient une ligne par entité ; les snapshots
sont dans `effectifs`, un troisième modèle indépendant. Le test
`test_exported_revenue_view_and_semantic_values` prouve que la jointure vers
le référentiel conserve le revenu malgré ces deux mois d'effectif.
`test_kpi_output_matches_view_bridge_and_semantic_columns` relie les colonnes du
nœud de sortie KPI à `DESCRIBE` de la vue, à la projection du pont et aux membres
du modèle. `test_combined_atlas_validation_rejects_mutated_remote_entity` prouve
le contrôle de cible par une mutation en mémoire.

## 2. Décrire la vue dans le format Skifer

```yaml
models:
  - name: revenu_net
    key: revenu_net
    table: main.atlas_revenu_net
    metadata: {delivered_by: atlas-export/v1, atlas_manifest: ../export.yaml}
    dimensions:
      - {name: mois_fiscal, sql: mois_fiscal, type: date}
      - {name: entite, sql: entite, type: string}
    metrics:
      - {name: revenu_net, sql: revenu_net, type: sum, additivity: additive}
```

`sql` est une expression **non agrégée** : la vue porte déjà le premier `SUM`,
la métrique lit sa colonne, et le résolveur applique l'agrégat du modèle. Ne pas
écrire `sql: SUM(revenu_net)`. Les noms et les expressions SQL sont des chaînes ;
mettre entre guillemets les noms YAML tels que `"no"`, `"on"` ou `"yes"`.
Une constante numérique SQL doit aussi être textuelle : `sql: 1` doit s'écrire `sql: "1"`.

Le [JSON Schema sémantique publié dans le dépôt](https://github.com/morzu117/skifer/blob/main/schemas/skifer-semantic-model.schema.json)
est en draft-07, avec `$id: https://skifer.io/schemas/semantic-model/v1`.
Cet identifiant versionne le contrat ; la CLI n'effectue aucune résolution HTTP.
La règle de version est : `v1` reste `v1` tant que le schéma ne fait que s'élargir ;
tout resserrement exige `v2`.
Le schéma est **nécessaire, pas suffisant** : les références entre membres,
l'unicité de leurs noms et les règles sémantiques restent vérifiées par
`SemanticValidator`. Un type de dimension non standard produit aujourd'hui un
warning et reste accepté. Les clés inconnues restent admises là où le validateur
les tolère ; `row_policy` est fermé.

## 3. Réagréger selon les garanties réelles

Le comportement est celui de
[`SemanticPlanner._check_metric_additivity`](https://github.com/morzu117/skifer/blob/main/src/skifer/semantic/planner.py)
et de [`QueryResolver`](https://github.com/morzu117/skifer/blob/main/src/skifer/semantic/resolver.py).

| Déclaration | Comportement prouvé | Test nommé |
|---|---|---|
| `additive` et `union_rows` | Le revenu reste par entité après jointure au référentiel (A/Nord 215, B/Sud 180). | `test_atlas_contract.py::test_exported_revenue_view_and_semantic_values` |
| Grain et jointure | Un parcours `one_to_many` qui multiplie le grain de la métrique est refusé. | `test_semantic_planner.py::test_one_to_many_fanout_is_refused_with_mandatory_message` |
| `semi_additive` | Le mois dans `group_by` permet la requête (26 en janvier, 30 en février) ; sans mois épinglé, refus avant SQL. | `test_atlas_contract.py::test_effectifs_two_snapshots_pinned_by_group_by`, `test_effectifs_without_pinned_month_is_refused_before_sql` |
| `non_additive` | Refus au-dessus du grain déclaré, avec ou sans jointure ; accepté au grain ou si chaque dimension du grain est épinglée par `eq` ; refusé sans grain déclaré ou si le grain ne se résout pas en dimensions. | `test_semantic_planner.py::test_non_additive_metric_is_refused_across_join`, `test_non_additive_metric_is_refused_above_grain_without_join`, `test_non_additive_metric_is_allowed_at_declared_grain`, `test_non_additive_metric_grain_is_pinned_by_equality_filter`, `test_non_additive_metric_grain_key_matches_a_dimension_by_sql`, `test_non_additive_metric_without_declared_grain_fails_closed`, `test_non_additive_metric_grain_entity_never_falls_back_to_homonym_dimension`, `test_non_additive_metric_grain_key_without_dimension_fails_closed` |

Le planner reconnaît aussi l'épinglage par `eq` :
`test_semantic_planner.py::test_semi_additive_metric_is_pinned_by_equality_filter`.
Cela ne garantit pas que toute valeur atteigne le moteur SQL : le résolveur actuel
refuse le tiret dans une valeur de filtre telle que `2026-02-01`, avant DuckDB.
`test_atlas_contract.py::test_effectifs_iso_equality_filter_currently_refused_before_sql`
épingle cette limite préexistante. La fixture exécute la sélection de février avec
`group_by=["mois_snapshot"]` et des bornes `date_from` / `date_to` explicites.

Le moteur lit le manifeste au premier chargement du modèle. Il contrôle le lien
réciproque, les métriques et leur additivité (R8), les conditions de combinaison
(R9) et la devise des montants (R10). La vue Atlas réalise la conversion déclarée.
En `union_rows`, grouper par la dimension entité du modèle ou la fixer par `eq`
(par exemple `entite = A`, revenu 215). Un filtre `in` ou un groupement par une
dimension homonyme du référentiel entraîne un refus avant SQL. Ces règles
s’appliquent aussi à `create_view`. Pour interroger ces métriques ou une métrique
`non_additive` dans Genie, utiliser une requête ou une vue sémantique gouvernée.
La publication en metric view est refusée.

En `combine_results`, chaque total entre entités porte sur le périmètre de
`scope.expected_entities`. Un seul filtre `in` sur la dimension entité du modèle
de la métrique restreint ce périmètre aux identifiants distincts demandés.
Un identifiant inconnu dans cette liste, plusieurs filtres sur cette dimension
ou un opérateur autre que `in` ou `eq` entraînent un refus avant SQL.
Grouper par cette dimension ou la fixer par `eq` conserve le calcul par entité.

Pour un total entre entités, la requête et la vue sémantique vérifient dans
chaque groupe le nombre d’entités distinctes et la présence du montant brut
sur chaque ligne, avant tout filtre interne à la métrique. Pour `COUNT(*)`,
seul le nombre d’entités est contrôlé. Dans la fixture, si le revenu est déclaré
`combine_results`, janvier donne 320 pour A et B. En février, B est absente :
le total vaut `NULL`. Un montant `NULL` produit aussi un total `NULL`.

Une somme de revenus par mois et entité peut se sommer à nouveau si ces groupes
sont disjoints et conservent la même définition métier. Une moyenne de moyennes,
un ratio ou un distinct count ne deviennent pas réagrégeables parce que la forme
YAML est valide. Atlas doit choisir une représentation correcte (par exemple les
composants somme et effectif) et arbitrer le KPI ; le cœur ne déduit pas cette
preuve à partir du nom des colonnes. Les déclarations de grain, d'entités et de
cardinalité documentent les garanties du producteur, elles ne remplacent pas les
contrôles de données. Le planner refuse les fanouts et les chemins ambigus ; la
validation du document seule n'exécute aucune jointure.

## 4. Valider, projeter, puis certifier

La version cible `skifer[schema]>=4.2` **n'est pas publiée**. Aujourd'hui, depuis
un clone Git de Skifer contenant ces commits, installer directement son `HEAD` :

```bash
python -m pip install "skifer[schema] @ git+file://$(git rev-parse --show-toplevel)"
skifer semantic validate --schema modeles/revenu_net.yaml modeles/entites.yaml modeles/effectifs.yaml
```

Cette commande utilise le dépôt Git local, sans attendre un tag ou une branche
publiés. Pour la CI Atlas, rendre le commit disponible dans son clone et épingler
ce SHA ; après publication, épingler la version résolue dans le lockfile.
Ce chantier ne publie aucune version et ne change pas celle du dépôt.

`semantic_catalog.yaml` contient des résumés de découverte : **ce n'est pas un
modèle**, ne pas le passer à `--schema` (éviter un glob qui l'inclurait).
`--schema` vérifie le JSON Schema par fichier puis effectue une validation commune
sur les modèles fournis. Une cible `to_model` fournie dans un autre fichier est
contrôlée, notamment son `to_entity`. Une clé dupliquée est une erreur attribuée
aux deux fichiers ; les autres erreurs sont attribuées au fichier déclarant le
modèle. Une cible absente de tous les fichiers reste acceptée, avec le warning
« cible non fournie, non vérifiée ». Tous les warnings du validateur sont affichés
sous la forme `<fichier>: warning: …`, sans changer le code de sortie.
Codes : `0` si tous sont valides, `1` sinon ; usage incorrect : `2` par argparse.
Le schéma vient du générateur inclus dans le package, sans pipeline, Spark, LLM ou
réseau. Les erreurs de schéma indiquent aussi le chemin JSON ; le fichier
`schemas/*.json` n'est pas nécessaire dans le wheel. L'usage historique reste disponible :

```bash
skifer semantic validate pipeline.yaml modele.yaml
```

Le pont exporté projette les trois colonnes de la vue et déclare `contract`
et `semantic`. `OutputProjector` et
`SemanticValidator.validate_against_projection` vérifient les sorties sans runtime.
Les modèles de test interrogent les vues nommées : ce test **ne certifie pas** ces
vues et ne simule pas une publication Delta.

Pour publier sous certification, déclarer le `data_product` du projet et exécuter le pipeline sur le runtime de publication supporté, avec
un monitor et un certification store : staging, checks, promotion ou quarantaine.
Faire pointer le modèle de consommation vers la **table physique promue** et
configurer sa politique de certification (`enforce` ou `supervised` selon le cas).
Une création de vue ou une validation statique ne constitue jamais un certificat.
Le fichier du pont et le manifeste doivent provenir du même export. Lors de la
promotion, Skifer lie au contrat les empreintes des artefacts, les versions et
le calendrier. La preuve nomme la cible de publication et le niveau de chaque
source. Le niveau `view` couvre la sortie de la vue fournie par Atlas. Le
niveau `pipeline` couvre la transformation déclarée dans le pont. Un changement
de provenance demande une nouvelle publication pour retrouver un verdict `ALLOW`.

Atlas peut relire le certificat avec l’adaptateur de registre de l’utilisateur.
La fonction suit la dernière promotion du dataset physique et retrouve sa
définition par hash. Elle renvoie `None` si la promotion, sa définition ou une
provenance valide manque. Les erreurs d’accès du registre remontent à l’appelant.

```python
from skifer.observability import get_certified_provenance

provenance = get_certified_provenance(store, dataset)
if provenance is not None:
    for kpi, version, sha256, path in provenance.definitions:
        print(kpi, version, provenance.atlas_commit, sha256, path)
```

Le SHA-256 permet de comparer la définition relue à la version certifiée.
Pour repérer une modification ailleurs dans l’export, comparer aussi les tuples
`(path, role, sha256)` de `provenance.artifacts` au manifeste courant.

Voir [publication et certification](../../semantic.md) pour le gate et ses refus.

## Relier un modèle livré au référentiel du projet

Si Atlas livre `models/revenu_net.yaml` avec la dimension `entite`, le projet
peut joindre son modèle `entites` en créant `models/revenu_net.extend.yaml`.
Le référentiel déclare l’entité cible `entite` et la dimension `segment`.

```yaml
extends: revenu_net
entities:
  - {name: entite, type: foreign, key: entite}
relationships:
  - name: revenu_entites
    from_entity: entite
    to_model: entites
    to_entity: entite
    cardinality: many_to_one
    join_type: left
```

Si le modèle livré déclare déjà l’entité locale, omettre le bloc `entities`
et reprendre son nom dans `from_entity`. Depuis le dossier de l’export,
vérifier le contrat livré, puis la jointure du projet.

```bash
skifer atlas check-export .
skifer semantic validate --schema models/revenu_net.yaml models/revenu_net.extend.yaml models/entites.yaml
```

Une requête sur `revenu_net` peut alors grouper par `entite` et
`entites.segment`. R1 porte sur les octets du modèle livré. Au chargement,
Skifer vérifie R8–R10 sur ce modèle, puis applique l’extension en mémoire.
Le recheck vérifie le certificat de chaque table du plan de jointure.

## Sortie Groupe

Dans le bloc de l’environnement actif de `config.yaml`, l’opérateur déclare le
montage et les entités que chaque audience a le droit de lire.

```yaml
group_output:
  montage: single_provider
  audiences:
    groupe_finance:
      entities: [A, B]
```

```python
q = SemanticQuery("revenu_net", metrics=["revenu_net"], group_by=["entite"])
fqn = semantic.publish_group_output(q, name="revenu", audience="groupe_finance")
```

Avec `single_provider`, le connecteur vérifie la présence de chaque relation du
SELECT, jointures comprises, puis écrit `revenu__groupe_finance` en mode
`overwrite` dans le schéma des vues sémantiques. Le FQN retourné inclut le
catalogue et le suffixe sandbox lorsqu’ils sont configurés. Les montages
`consolidation_copy` et `federation` sont déclarables et refusés à la publication
dans cette version.

Le modèle racine fournit le périmètre du manifeste. Un filtre `eq` ou `in` sur
sa dimension entité peut restreindre ce périmètre. Si une entité de la sortie
manque aux droits déclarés de l’audience, la publication entière est refusée.
Le refus nomme les entités non couvertes dans l’ordre du manifeste et le moteur
n’écrit aucune table, ce qui évite de publier un total Groupe partiel sous le même nom.
Les règles de certification, de jointure, de `union_rows` et de complétude
`combine_results` s’appliquent au SELECT publié. Une politique de lignes liée
au lecteur interdit sa matérialisation.

Le nom et l’audience commencent par une lettre ASCII minuscule. La suite accepte
les minuscules, les chiffres et les underscores simples internes. Le double
underscore sépare les deux composants sans ambiguïté, même si le fournisseur
ignore la casse. Une autre audience ne peut donc pas écraser cette table.
L’opérateur est responsable du schéma cible. Toute table existante nommée
`<name>__<audience>` y est écrasée (`overwrite`) sans contrôle de son origine.
L’opérateur accorde le droit de lecture de chaque table aux membres de son
audience sur le fournisseur. Le moteur n’émet aucun `GRANT`.

## Responsabilités et revue

| Atlas | Skifer |
|---|---|
| Graphes KPI, variantes, calendrier et génération du pont | Format sémantique, validateur, JSON Schema versionné |
| Arbitrage des divergences de KPI et propagation des corrections | Projection, exécution gouvernée et certification |
| CI de validation des modèles générés, fixtures et assertions métier | Non-dérive du schéma et corpus de contrats |

Une PR Atlas livre ensemble le graphe, la vue nommée, le modèle et les valeurs
attendues ; sa CI appelle `skifer semantic validate --schema`. Une modification du
format exige une PR Skifer avec tests et changelog, revue par le propriétaire du
cœur. [CODEOWNERS](https://github.com/morzu117/skifer/blob/main/.github/CODEOWNERS)
protège `src/skifer/core/`, `src/skifer/semantic/`, `schemas/`, CI et packaging.
L'espace d'intégration est `docs/integrations/atlas/` et la fixture
`tests/fixtures/atlas/` ; Julien
reste propriétaire actuel, le handle de Pierre est à renseigner lorsqu'il sera
fourni. Consommer le contrat ne donne pas un accès en écriture au cœur.

Pour une jointure contrôlée, un consommateur de SQL compilé doit exécuter les
pré-contrôles de `compile_join_checks` avant le SELECT. Voir les
[jointures à clés composées](../../yaml_spec.md#jointures-a-cles-composees-et-cardinalite).

## Compiler un export pour la comparaison Atlas (51.14 A)

Avec les extras `schema` et `dialects`, Atlas peut compiler un export épinglé
sans connexion. Le résultat immuable contient un élément par modèle, dans
l’ordre du manifeste. `bridge_sql` est le SELECT du pont. `kpi_sql` applique
dessus les métriques et les filtres de `QueryResolver`, y compris les métriques
dérivées après agrégation. Le grain du **KPI** correspond aux dimensions de
sortie du graphe vérifiées par R2. Ainsi, pour le dernier score, le pont retient
une ligne par ticker et par jour, puis le KPI agrège par jour et entité.

Exemple pour le connecteur DuckDB d’Atlas, sur une même transaction de lecture
et avec les sources amont disponibles sous leurs noms déclarés :

```python
from skifer.semantic import compile_export

compiled = compile_export(export_dir, "duckdb")
for model in compiled.models:
    for check_sql in model.join_checks:
        if connection.execute(check_sql).fetchall() != [(0,)]:
            raise ValueError(f"{model.model_key} : pré-contrôle de jointure en échec")
    rows = connection.execute(model.kpi_sql).fetchall()
    # En 51.14 B, Atlas compare toutes ces cellules au résultat de son propre SQL.
```

Atlas doit interrompre la comparaison si un contrôle échoue ou si le connecteur
tronque un résultat. Le chemin `view` exige la cible du dialecte d’entrée et
fournit aussi `model.view_sql` à l’identique. La vue doit déjà être accessible
au pont pour exécuter le KPI. Le champ `compiled.construction` indique le chemin.
La compilation ne publie ni ne certifie les dépendances amont.

Une violation de `check_export` bloque l’export entier. Le compilateur vérifie
les capacités utilisées par le pont sur la cible demandée, même quand cette
cible ne figure pas dans le manifeste. Une capacité conditionnelle autorise
le rendu. Une capacité refusée ou une métrique que le planner refuse au grain
du KPI bloque la compilation. Pour Fabric, la projection explicite des colonnes
d’une jointure composite gauche ou interne peut se rendre avec `ON` en gardant
les clés de gauche. DuckDB exécute les quatre KPI de démonstration.
Sur Fabric et Databricks, les tests de compilation vérifient le texte produit.

Atlas conserve `compiled.skifer_version` et `compiled.sqlglot_version` avec
chaque comparaison et la relance si l’une de ces versions installées change.
