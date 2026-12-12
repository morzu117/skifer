# Contrat d'export Atlas v1

Le manifeste `atlas-export/v1` relie une définition Atlas aux artefacts que Skifer
doit relire ensemble. Il est séparé de `semantic-model/v1` : ce dernier reste
compatible avec les modèles écrits à la main, tandis que le nouveau contrat est
strict dès sa v1. Sa règle d'évolution est simple : la v1 peut s'élargir, mais un
resserrement incompatible exige une v2.

Le schéma JSON draft-07 publié est
`schemas/skifer-atlas-export.schema.json`, identifié par
`https://skifer.io/schemas/atlas-export/v1`. Tous les objets sont fermés : une clé
inconnue est une erreur de schéma.

## Structure du manifeste

- `format` vaut toujours `atlas-export/v1`.
- `provenance` épingle le commit Atlas, chaque définition (`kpi`, `version`,
  `path`, `sha256`), l'exporteur et ses composants. La liste des composants est
  fermée : `sql_engine` et `sql_parser`, chacun avec un nom et une version.
- `artifacts` inventorie chaque chemin relatif au manifeste, son rôle
  (`view`, `semantic_model`, `pipeline`, `definition` ou `calendar`) et son SHA-256.
  Les chemins sont relatifs sûrs et non vides : ni chemin absolu, ni `\\`, ni
  `:`, ni caractère de contrôle, ni segment `.` ou `..`, ni `//`, ni `/` final.
- `build` choisit `view` ou `pipeline`. Le chemin `view` exige
  `input_dialect`; le chemin `pipeline` l'interdit.
- `targets` donne, par cible Skifer, les verdicts de capacités
  `supported`, `conditional` ou `refused`. Ils recopient la matrice du moteur,
  ils ne constituent pas une dérogation.
- `calendars` déclare une clé identifiant SQL, le `path` sûr d'un fichier au
  format calendrier du moteur, le grain demandé et la relation jointe. Version,
  fuseau, grains et périodes vivent uniquement dans ce fichier, qui est un
  artefact `calendar` haché.
- `scope` nomme la dimension entité, fixe l'application à
  `view_before_aggregation` et énumère les entités attendues avec leur devise et
  leur calendrier.
- `models` relie chaque modèle sémantique à sa définition par `kpi`, à sa vue éventuelle, son pont, sa
  relation, sa dimension temporelle et son unique calendrier. `date_columns`
  déclare le fuseau de chaque colonne de date qui joint ce calendrier. Chaque
  modèle listé porte `metadata.delivered_by: atlas-export/v1`. Son
  `metadata.atlas_manifest` pointe vers ce manifeste depuis le dossier du modèle.
  Ce lien suit les règles de chemin des artefacts et autorise les segments `..`.
- `completeness` porte dès v1 le dénominateur
  `expected_entities_x_periods`, le nombre de lignes attendu par couple, un seuil
  et un délai ISO restreint aux jours ou aux heures.
- Chaque entrée de `metrics` fixe l'unité, la devise si nécessaire,
  l'additivité explicite et le montage multi-entités. Une métrique
  `semi_additive` exige ses `non_additive_dimensions`. La conversion de devise
  et la règle `last_value` sont optionnelles mais entièrement structurées.

Les dates doivent rester des chaînes YAML entre guillemets. Sans guillemets,
`yaml.safe_load` produit un objet `date`, qui ne satisfait pas le schéma JSON.

## Règles entre fichiers

Le test `test_atlas_export_contract.py` contient un vérificateur pur. Il valide
d'abord le schéma, puis rend des couples `(rule_id, message)`. Les mutations
ci-dessous prouvent isolément chaque règle. La dernière colonne indique les
contrôles que le moteur effectue également en exécution.

| Règle | Ce qui est vérifié | Mutation qui la prouve (nom du test) | Appliquée par le moteur |
|---|---|---|---|
| R1 | Hash, rôle et présence de chaque artefact; `view` présent si et seulement si le chemin de construction est `view`. | `test_cross_file_rule_mutations_are_isolated[R1-artifact-hash]` et `[R1-view-missing-from-artifacts]` | non — vérifiée sur la fixture (51.3); provenance et composants seront appliqués en 51.15 |
| R2 | Le `kpi` de chaque modèle désigne une définition; identité et hash de la définition; sortie `aggregate`, mesures et dimensions identiques au manifeste et au modèle. | `[R2-kpi-version]`, `[R2-measure-name]`, `[R2-definition-hash]`, `[R2-unknown-kpi]` | non — vérifiée sur la fixture (51.3) |
| R3 | Calendrier `{key, version}` de la définition déclaré et identique à celui du modèle; clé identifiant SQL. | `[R3-calendar-version]`, `[R3-frozen-hyphenated-calendar]` | non — vérifiée sur la fixture (51.3); calendrier appliqué en 51.5 |
| R4 | Grain demandé déclaré, peuplé et identique au nœud temporel. | `[R4-requested-quarter]` | non — vérifiée sur la fixture (51.3); calendrier appliqué en 51.5 |
| R5 | Le fichier de calendrier se charge par `parse_calendar`; toute erreur de chargement est classée R5. Cela couvre notamment les bornes incluses ordonnées et contiguës ainsi que les noms et valeurs uniques par grain, indépendamment de la validité de la définition. | `[R5-gap]`, `[R5-overlap]` et `test_periods_are_checked_when_definition_is_invalid` | oui — par `parse_calendar` (51.5) |
| R6 | Dimensions entité et temps présentes dans le modèle et dans le grain du pont. | `[R6-entity-removed-from-bridge-grain]` | non — vérifiée sur la fixture (51.3) |
| R7 | Un calendrier déclaré par modèle, cohérent avec le YAML sémantique et les entités attendues. | `[R7-semantic-calendar-divergent]`, `[R7-unknown-model-calendar]` | non — vérifiée sur la fixture (51.3); calendrier appliqué en 51.5 |
| R8 | Modèle marqué Atlas, lien réciproque par clé et fichier, mêmes métriques des deux côtés, `additivity` explicite et mêmes dimensions non additives. | `[R8-delivered-marker-missing]`, `[R8-semantic-additivity-missing]`, `[R8-semantic-additivity-divergent]` et `[R8-manifest-link-wrong]` | **oui (51.8)** — R8 complète au chargement du modèle marqué |
| R9 | `combine_results` refuse une métrique `non_additive`, une non-additivité sur la dimension entité, ou des calendriers d'entités différents. Une métrique `semi_additive` uniquement sur le temps reste permise. | `[R9-combine-non-additive]`, `[R9-combine-entity-non-additive]`, `[R9-combine-different-calendars]` | **oui (51.8)** |
| R10 | Dès que les devises des entités diffèrent, une conversion est exigée, quel que soit le mode multi-entités; la devise cible doit rester cohérente. | `[R10-mixed-currencies-without-conversion]` | **oui (51.8)** |
| R11 | Dans une vue, toute colonne de date comparée à une relation calendrier, où que soit la comparaison (`ON`, `WHERE`, `HAVING` ou sous-requête; comparaison simple ou `BETWEEN`), est qualifiée, déclarée et porte le même fuseau que cette colonne dans le nœud `source` et que le calendrier. Une relation calendrier sans `JOIN … ON` est refusée. | `[R11-date-column-missing]`, `[R11-timezone-divergent]`, `[R11-calendar-timezone-divergent]`, `[R11-between-undeclared]`, `[R11-date-comparison-in-where]`, `[R11-unqualified-column]`, `[R11-implicit-calendar-join]`, `[R11-definition-timezone-missing]` | en partie — le moteur refuse une requête de période sur une dimension sans fuseau ou d'un autre fuseau (51.5); l'analyse de la vue reste vérifiée sur la fixture |
| R12 | Chaque verdict de cible est exactement celui de `capability(target, key)`; cible ou clé inconnue refusée. | `[R12-fabric-division-verdict]`, `[R12-unknown-capability]` | non — vérifiée sur la fixture (51.3) |
| R13 | Unicité des chemins d'artefacts après `casefold()`, KPI de définitions, clés de calendriers et de modèles, identifiants d'entités, et noms de métriques par modèle. L'unicité `(grain, name)` et `(grain, value)` reste contrôlée par R5. | `[R13-duplicate-artifact]`, `[R13-duplicate-artifact-casefold]`, `[R13-duplicate-definition-kpi]`, `[R13-duplicate-calendar]`, `[R13-duplicate-model-key]`, `[R13-duplicate-entity-id]`, `[R13-duplicate-metric-name]` | non — vérifiée sur la fixture (51.3) |

Les index sont construits après le signalement R13 et conservent la première
occurrence. R1 contrôle donc uniquement cette première occurrence : le hash faux
d'un second artefact de même chemin reste une violation R13, sans cascade R1.

Pour R11, l'analyse SQL passe par `sqlglot`, résout les alias de tables et parcourt
toutes les comparaisons de l'arbre SQL. Seules
les colonnes de type `date` du nœud source Atlas comptent comme colonnes de date :
la condition `f.entite = p.entite` joint bien la relation calendrier, mais ne doit
pas créer une fausse obligation de fuseau. Une référence au calendrier hors de
son `ON`, par exemple `SELECT p.mois_fiscal`, est légitime en elle-même.
R11 ne s'applique pas au chemin `pipeline`, puisqu'aucune vue SQL n'y est relue.

L'additivité est aussi protégée hors de ce contrat :
`SemanticValidator` refuse une métrique `semi_additive` sans liste non vide
`non_additive_dimensions`, et le planner exige que ces dimensions soient groupées
ou épinglées. Depuis 51.7, un modèle marqué Atlas sans `additivity` explicite est
refusé au chargement. Les champs de complétude sont présents mais ne seront
appliqués qu'en 51.9 et 51.16.

## Limites

La fixture est reconstruite : elle décrit la sortie attendue d'un exporteur qui
n'existe pas encore dans le checkout Atlas étudié. Le commit Atlas épinglé ne
contient donc pas `revenu-net-d1.yaml`; cette copie applique manuellement le
renommage D1 de `fiscal-nordis` en `fiscal_nordis`, et seulement ce renommage.
Les versions de `duckdb` et `sqlglot` sont déclaratives dans cette fixture : le
test ne tente pas d'en déduire la version des modules chargés.
R12 ne contrôle que les clés de capacité déclarées; il ne les relie pas aux
opérations de la vue, dont le chemin reste opaque. R10 exige une conversion dès
que les devises diffèrent, y compris en `union_rows`.
Le filtrage par période d'une dimension qui porte directement la `value` d'une
période demanderait une égalité sur cette valeur; il reste hors périmètre de 51.5.
