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
  (`view`, `semantic_model`, `pipeline` ou `definition`) et son SHA-256.
- `build` choisit `view` ou `pipeline`. Le chemin `view` exige
  `input_dialect`; le chemin `pipeline` l'interdit.
- `targets` donne, par cible Skifer, les verdicts de capacités
  `supported`, `conditional` ou `refused`. Ils recopient la matrice du moteur,
  ils ne constituent pas une dérogation.
- `calendars` déclare une clé identifiant SQL, une version, un fuseau, les grains
  disponibles, le grain demandé, la relation jointe et des périodes explicites.
  Les bornes `start` et `end` sont incluses; `value` est la valeur écrite dans la
  dimension temporelle.
- `scope` nomme la dimension entité, fixe l'application à
  `view_before_aggregation` et énumère les entités attendues avec leur devise et
  leur calendrier.
- `models` relie chaque modèle sémantique à sa vue éventuelle, son pont, sa
  relation, sa dimension temporelle et son unique calendrier. `date_columns`
  déclare le fuseau de chaque colonne de date qui joint ce calendrier.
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
ci-dessous prouvent isolément chaque règle; elles ne rendent pas encore ces
règles applicables aux exécutions du moteur.

| Règle | Ce qui est vérifié | Mutation qui la prouve (nom du test) | Appliquée par le moteur |
|---|---|---|---|
| R1 | Hash, rôle et présence de chaque artefact; `view` présent si et seulement si le chemin de construction est `view`. | `test_cross_file_rule_mutations_are_isolated[R1-artifact-hash]` et `[R1-view-missing-from-artifacts]` | non — vérifiée sur la fixture (51.3); provenance et composants seront appliqués en 51.15 |
| R2 | Identité et hash de la définition; sortie `aggregate`, mesures et dimensions identiques au manifeste et au modèle. | `[R2-kpi-version]`, `[R2-measure-name]` | non — vérifiée sur la fixture (51.3) |
| R3 | Calendrier `{key, version}` de la définition déclaré et identique à celui du modèle; clé identifiant SQL. | `[R3-calendar-version]`, `[R3-frozen-hyphenated-calendar]` | non — vérifiée sur la fixture (51.3); calendrier appliqué en 51.5 |
| R4 | Grain demandé déclaré, peuplé et identique au nœud temporel. | `[R4-requested-quarter]` | non — vérifiée sur la fixture (51.3); calendrier appliqué en 51.5 |
| R5 | Bornes incluses ordonnées et contiguës, noms et valeurs uniques par grain. | `[R5-gap]`, `[R5-overlap]` | non — vérifiée sur la fixture (51.3); calendrier appliqué en 51.5 |
| R6 | Dimensions entité et temps présentes dans le modèle et dans le grain du pont. | `[R6-entity-removed-from-bridge-grain]` | non — vérifiée sur la fixture (51.3) |
| R7 | Un calendrier déclaré par modèle, cohérent avec le YAML sémantique et les entités attendues. | `[R7-semantic-calendar-divergent]` | non — vérifiée sur la fixture (51.3); calendrier appliqué en 51.5 |
| R8 | Métrique présente, `additivity` explicite et identique, mêmes dimensions non additives. | `[R8-semantic-additivity-missing]`, `[R8-semantic-additivity-divergent]` | non — vérifiée sur la fixture (51.3); D2 appliquée en 51.7 |
| R9 | `combine_results` réservé aux métriques additives et sommables sur l'entité, entre calendriers identiques. | `[R9-combine-semi-additive]`, `[R9-combine-entity-non-additive]`, `[R9-combine-different-calendars]` | non — vérifiée sur la fixture (51.3); appliquée en 51.8 |
| R10 | Conversion exigée pour des devises mêlées et devise cible cohérente. | `[R10-mixed-currencies-without-conversion]` | non — vérifiée sur la fixture (51.3); appliquée en 51.8 |
| R11 | Toute colonne de date de la source comparée au calendrier dans un `ON` est déclarée avec le même fuseau que la définition. | `[R11-date-column-missing]`, `[R11-timezone-divergent]` | non — vérifiée sur la fixture (51.3); fuseaux appliqués en 51.5 |
| R12 | Chaque verdict de cible est exactement celui de `capability(target, key)`; cible ou clé inconnue refusée. | `[R12-fabric-division-verdict]`, `[R12-unknown-capability]` | non — vérifiée sur la fixture (51.3) |

Pour R11, l'analyse SQL passe par `sqlglot` et résout les alias de tables. Seules
les colonnes de type `date` du nœud source Atlas comptent comme colonnes de date :
la condition `f.entite = p.entite` joint bien la relation calendrier, mais ne doit
pas créer une fausse obligation de fuseau.

Une partie de l'additivité est déjà protégée hors de ce contrat :
`SemanticValidator` refuse une métrique `semi_additive` sans liste non vide
`non_additive_dimensions`, et le planner exige que ces dimensions soient groupées
ou épinglées. En revanche, l'obligation Atlas d'une `additivity` explicite est
bien reportée à 51.7. Les champs de complétude sont présents mais ne seront
appliqués qu'en 51.9 et 51.16.

## Limites

La fixture est reconstruite : elle décrit la sortie attendue d'un exporteur qui
n'existe pas encore dans le checkout Atlas étudié. Le commit Atlas épinglé ne
contient donc pas `revenu-net-d1.yaml`; cette copie applique manuellement le
renommage D1 de `fiscal-nordis` en `fiscal_nordis`, et seulement ce renommage.
Les versions de `duckdb` et `sqlglot` sont déclaratives dans cette fixture : le
test ne tente pas d'en déduire la version des modules chargés.
