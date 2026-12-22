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
  format calendrier du moteur et, si la définition contient un nœud `temporal`,
  le grain demandé et la relation jointe. Le schéma exige que `requested_grain`
  et `relation` soient fournis ensemble. Version,
  fuseau, grains et périodes vivent uniquement dans ce fichier, qui est un
  artefact `calendar` haché. Sur le chemin `pipeline`, une définition peut porter
  `semantics.calendar: {key: civil}`. Le modèle déclare alors `calendar: civil`.
  La clé intégrée ne porte aucune version et ne figure pas dans `calendars` :
  un export entièrement civil livre `calendars: []`. Un fichier
  `calendars/civil.yaml` à côté du pipeline est refusé. Un nœud `period` civil
  reprend la colonne, le grain et la cible du rattachement `calendar_period`.
  La vérification sémantique de complétude reste conservatrice : sans fin de
  période attestée, elle signale la période comme partielle.
- `scope` nomme la dimension entité, fixe l'application à
  `view_before_aggregation` et énumère les entités attendues avec leur calendrier.
  La devise d'une entité est facultative dans le schéma. R10 l'exige pour chaque
  entité dès qu'une métrique du manifeste a pour unité `currency`.
- `models` relie chaque modèle sémantique à sa définition par `kpi`, à sa vue éventuelle, son pont, sa
  relation, sa dimension temporelle et son unique calendrier. `date_columns`
  déclare le fuseau de chaque colonne de date comparée à une relation calendrier.
  Cette liste obligatoire peut être vide si la vue ne contient aucune comparaison de ce type. Chaque
  modèle listé porte `metadata.delivered_by: atlas-export/v1`. Son
  `metadata.atlas_manifest` pointe vers ce manifeste depuis le dossier du modèle.
  Ce lien suit les règles de chemin des artefacts et autorise les segments `..`.
- `completeness` porte dès v1 le dénominateur
  `expected_entities_x_periods`, le nombre de lignes attendu par couple, un seuil
  dans ]0, 1] et un délai ISO en jours et heures (`P3D`, `PT6H`, `P1DT12H`).
  Le pont déclare `contract.completeness` avec `entity_column`, `period_column`
  et la liste ordonnée `expected_entities`. À la publication certifiée,
  `RowsPerEntityPeriodCheck` conserve dans le store du run le nombre de lignes
  pour chaque entité attendue et chaque période observée, zéro compris.
  Le contrôle est de sévérité `warning`. Au-delà de 10 000 couples, il enregistre
  `ERROR` et la promotion reste possible. Les comptes restent privés au store.
- Chaque entrée de `metrics` fixe l'unité, la devise si nécessaire,
  l'additivité explicite et le montage multi-entités. Une métrique
  `semi_additive` exige ses `non_additive_dimensions`. La conversion de devise
  et la règle `last_value` sont optionnelles mais entièrement structurées.
  `last_value` exige la relation du modèle, la colonne `order_by` et
  `as_of: period_end`. Le rang `k` (entier ≥ 1) et le sens `direction`
  (`desc` ou `asc`) sont facultatifs. Si les deux champs sont omis, le rang 1
  en ordre décroissant sélectionne la dernière ligne de chaque partition.

Les dates doivent rester des chaînes YAML entre guillemets. Sans guillemets,
`yaml.safe_load` produit un objet `date`, qui ne satisfait pas le schéma JSON.

## Empreinte de publication

Pour certifier un pont chargé depuis un fichier, Skifer cherche `export.yaml`
dans son dossier. Le manifeste doit citer ce fichier dans `models[].pipeline`
et déclarer son rôle `pipeline` et le SHA-256 des octets chargés. Skifer
vérifie les fichiers de l’export avant le staging.

Le contrat stocké inclut une empreinte `sha256:v1:` du JSON canonique, le
niveau `build.path` et le dialecte du connecteur. Le JSON lie le format, la
version du produit de données, le commit Atlas, les définitions et l’exporteur,
les composants SQL déclarés, les artefacts triés par chemin avec leur rôle et
leur hash, les calendriers avec leur clé, version et hash, la construction et
la cible. Le connecteur fournit sa version de moteur à la publication et à
la requête. En l’absence de méthode `engine_version()`, la valeur comparée est
`unpinned`.

La provenance certifiée expose `digest`, `level` et `target`, ainsi que les
identifiants relevés lors du calcul de l’empreinte.

| Champ | Valeur certifiée |
|---|---|
| `atlas_commit` | SHA du commit Atlas (40 caractères hexadécimaux). |
| `exporter` | Nom et version de l’exporteur, accessibles par `.name` et `.version`. |
| `definitions` | Tuple trié par KPI de tuples `(kpi, version, sha256, path)`. La version conserve son type du manifeste, entier ou chaîne. |
| `artifacts` | Tuple trié par chemin de tuples `(path, role, sha256)` pour tous les artefacts de l’export. |
| `engine_version` | Version fournie par le connecteur à la publication, ou `unpinned`. |

Le gate compare l’empreinte courante au `digest` de la définition identifiée
par le hash du certificat. Une différence, une provenance mal formée ou un
ancien certificat limité à `digest`, `level` et `target` déclenche
`PROVENANCE_CHANGED`. La preuve indique le niveau et la cible enregistrés
pour chaque source certifiée. Un contrat sans provenance conserve son hash historique.

## Règles entre fichiers

La commande `skifer atlas check-export DIR` valide d'abord le schéma du manifeste,
puis applique R1 à R16 aux fichiers référencés. Les mutations du test
`test_atlas_export_contract.py` exercent le même vérificateur.
La dernière colonne précise à quel moment le moteur effectue chaque contrôle.

| Règle | Ce qui est vérifié | Mutation qui la prouve (nom du test) | Appliquée par le moteur |
|---|---|---|---|
| R1 | Hash, rôle et présence de chaque artefact; `view` présent si et seulement si le chemin de construction est `view`. | `test_cross_file_rule_mutations_are_isolated[R1-artifact-hash]` et `[R1-view-missing-from-artifacts]` | Par la commande |
| R2 | Le `kpi` désigne la définition de même identité et hash. Les mesures de la sortie `aggregate` correspondent au manifeste et au modèle. Les dimensions du modèle suivent exactement le `group_by`, dans l'ordre. Si une seule entité est attendue et que sa dimension manque au `group_by`, le modèle l'ajoute en dernière position et le pont l'expose en constante. | `[R2-kpi-version]`, `[R2-measure-name]`, `[R2-definition-hash]`, `[R2-unknown-kpi]`, `[R2-two-entities-outside-group-by]` | Par la commande |
| R3 | Calendrier `{key, version}` de la définition déclaré et identique à celui du modèle; clé identifiant SQL. Sur le chemin pipeline, la référence intégrée est exactement `{key: civil}`. | `test_unversioned_civil_export_without_calendar_artifacts`, `[R3-calendar-version]`, `[R3-frozen-hyphenated-calendar]` | Par la commande |
| R4 | Pour un calendrier nommé, le couple `requested_grain`, `relation` est présent si et seulement si la définition contient un nœud `temporal`. Le grain demandé doit être déclaré, peuplé et identique à celui du nœud. R3, R5 et R7 s'appliquent aussi aux KPI sans période. | `[R4-requested-quarter]` et `test_period_request_matches_temporal_node[missing-request]` / `[unexpected-request]` | Par la commande |
| R5 | Le fichier de calendrier se charge par `parse_calendar`; toute erreur de chargement est classée R5. Cela couvre notamment les bornes incluses ordonnées et contiguës ainsi que les noms et valeurs uniques par grain, indépendamment de la validité de la définition. | `[R5-gap]`, `[R5-overlap]` et `test_periods_are_checked_when_definition_is_invalid` | Par la commande et au chargement du calendrier par `parse_calendar` |
| R6 | Dimensions entité et temps présentes dans le modèle et dans le grain du pont. | `[R6-entity-removed-from-bridge-grain]` | Par la commande |
| R7 | Un calendrier déclaré par modèle, cohérent avec le YAML sémantique et les entités attendues. | `[R7-semantic-calendar-divergent]`, `[R7-unknown-model-calendar]` | Par la commande |
| R8 | Modèle marqué Atlas, lien réciproque par clé et fichier, mêmes métriques des deux côtés, `additivity` explicite et mêmes dimensions non additives. | `[R8-delivered-marker-missing]`, `[R8-semantic-additivity-missing]`, `[R8-semantic-additivity-divergent]` et `[R8-manifest-link-wrong]` | Par la commande et au chargement du modèle marqué Atlas, avant cache |
| R9 | `combine_results` refuse une métrique `non_additive`, une non-additivité sur la dimension entité, ou des calendriers d'entités différents. Une métrique `semi_additive` uniquement sur le temps reste permise. | `[R9-combine-non-additive]`, `[R9-combine-entity-non-additive]`, `[R9-combine-different-calendars]` | Par la commande et au chargement du modèle marqué Atlas, avant cache |
| R10 | Toute métrique d'unité `currency` exige une devise sur chaque entité attendue, même avec conversion. Quel que soit le mode multi-entités, chaque devise doit correspondre à celle de la métrique ou une conversion vers cette dernière doit être déclarée. | `[R10-mixed-currencies-without-conversion]`, `[R10-entity-currency-missing]` | Par la commande et au chargement du modèle marqué Atlas, avant cache |
| R11 | Dans une vue, toute colonne de date comparée à une relation calendrier, où que soit la comparaison (`ON`, `WHERE`, `HAVING` ou sous-requête, comparaison simple ou `BETWEEN`), est qualifiée, déclarée et porte le même fuseau que cette colonne dans le nœud `source` et que le calendrier. Une telle comparaison rend `date_columns: []` invalide. Une relation calendrier sans `JOIN … ON` est refusée. | `[R11-empty-date-columns]`, `[R11-date-column-missing]`, `[R11-timezone-divergent]`, `[R11-calendar-timezone-divergent]`, `[R11-between-undeclared]`, `[R11-date-comparison-in-where]`, `[R11-unqualified-column]`, `[R11-implicit-calendar-join]`, `[R11-definition-timezone-missing]` | Par la commande. À la requête de période, le moteur vérifie aussi le fuseau de la dimension. |
| R12 | Chaque verdict de cible est exactement celui de `capability(target, key)`; cible ou clé inconnue refusée. | `[R12-duckdb-projection-verdict]`, `[R12-unknown-capability]` | Par la commande |
| R13 | Unicité des chemins d'artefacts après `casefold()`, KPI de définitions, clés de calendriers et de modèles, identifiants d'entités, et noms de métriques par modèle. L'unicité `(grain, name)` et `(grain, value)` reste contrôlée par R5. | `[R13-duplicate-artifact]`, `[R13-duplicate-artifact-casefold]`, `[R13-duplicate-definition-kpi]`, `[R13-duplicate-calendar]`, `[R13-duplicate-model-key]`, `[R13-duplicate-entity-id]`, `[R13-duplicate-metric-name]` | Par la commande |
| R14 | Chaque métrique déclarant `last_value` exige le chemin `pipeline`. Le fichier `models[].pipeline` porte un `keep_rank` de même rang dont la première paire de `order_by` vaut `[last_value.order_by, last_value.direction]`. La relation de `last_value` est celle du modèle. | `[R14-view-path]`, `test_r14_requires_keep_rank` et `test_r14_checks_each_metric` (rang, colonne, sens, relation) | Par la commande. À l’exécution du pipeline, le moteur applique `keep_rank`. |
| R15 | Pour chaque modèle déclarant `completeness`, le bloc du pont reprend `scope.entity_dimension`, le `time_dimension` du modèle et les identifiants de `scope.expected_entities` dans le même ordre. | `[R15-absent]`, `[R15-entity]`, `[R15-period]`, `[R15-members]`, `[R15-order]` | Par la commande |
| R16 | Une métrique dérivée déclare la même expression fermée dans le manifeste, le modèle et la sortie Atlas `metric_op` en ordre `aggregate_first`. Chaque nom désigne une métrique du modèle. | `[R16-expression]` | Par la commande. Le moteur vérifie le modèle et son manifeste au chargement. |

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
refusé au chargement.

À la publication sur DuckDB ou Spark, le contrôle critique de présence utilise
les entités attendues du pont. Une entité sans ligne sur l’ensemble de la table
déclenche la quarantaine. Le total de contrôle de chaque entité additionne ses
comptes par période du dernier run promu, zéros compris. Leur lecture directe
exige `control_totals:read`. Avec `contracts:read`, le lecteur peut fournir
un objet JSON associant ses entités à des entiers positifs ou nuls. Une entité
inconnue est une erreur. La vérification rend `dataset`, `certified_at` et
`verdict`. Le verdict vaut `complete` si chaque entité attendue figure dans
l’observation avec le compte exact, et `partial` sinon. Des comptes certifiés
absents ou illisibles produisent une erreur.
Le service accepte cinq comparaisons par sujet, dataset et run promu. Ces essais
peuvent encore confirmer une hypothèse sur les totaux. Toute exposition distante de
`verify` exige le maintien du budget et une authentification forte du sujet.
Le corps JSON de l’API est limité à 64 Kio et le nombre d’entrées au nombre
d’entités attendues.

À la requête, le moteur applique `completeness` aux couples entité/période
sélectionnés. Le compte du dernier run promu doit atteindre
`ceil(threshold × rows_per_entity_period)`. Le lendemain de la fin de période à
minuit, augmenté du délai, doit être atteint à la date du certificat. Avec un
grain demandé, la correspondance utilise `value` dans le grain déclaré et
`start` sur un calendrier historique. Sans grain demandé, la date ISO désigne
la journée. Le fuseau est celui du calendrier, à défaut celui de la dimension
de temps, puis UTC.

Un couple incomplet ou des comptes indisponibles donnent `INCOMPLETE_PERIOD`.
La politique `warn` sert les lignes avec un avertissement et les couples touchés
dans la preuve. Si aucune période n’est connue, l’avertissement porte sur le
modèle entier. `enforce` refuse et `supervised` exige une revue humaine avant
exécution. `off` désactive la lecture du store.

## Limites

Le manifeste de Revenu net provient de l’export DuckDB de l’espace miroir
`contrat-moteur` (référence Atlas `d3a57c3`). Il déclare l’exporteur
`skifer-atlas` 0.2.11, le parseur `sqlglot` 30.26.0 et le moteur DuckDB
avec la version `unpinned`. La définition exportée emploie la clé `fiscal_nordis`.
R12 ne contrôle que les clés de capacité déclarées; il ne les relie pas aux
opérations de la vue, dont le chemin reste opaque. R10 exige une conversion dès
que les devises diffèrent pour une métrique monétaire, y compris en `union_rows`.
Le filtrage par période d'une dimension qui porte directement la `value` d'une
période demanderait une égalité sur cette valeur; il reste hors périmètre de 51.5.

Pour une sortie `metric_op`, R2 suit les entrées agrégées jusqu’au grain et aux
mesures de base. Un nœud `kpi_ref` renvoie à la définition versionnée incluse
dans la provenance de l’export et à la source `depends_on` du pipeline aval.
À la publication, le registre vérifie la promotion de la table physique.
