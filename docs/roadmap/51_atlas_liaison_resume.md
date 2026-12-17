# Plan 51 — reprise (11 décembre 2026, changement de machine)

Document de passation : il permet de reprendre le Plan 51 côté `skifer` sur une autre machine,
sans la session qui l'a commencé. Les pages mémoire (`aid mem`) et les briefs de dev restent
sur l'ancienne machine ; ce qui suit en reprend l'essentiel. La source de vérité reste
[`51_atlas_liaison_plan.md`](51_atlas_liaison_plan.md) ; en cas de contradiction, le plan
l'emporte.

## 0 quater. Mise à jour du 16 décembre 2026 — lire d'abord

- **17 décembre 2026** — La CI Skifer épingle le connecteur DuckDB à `8c4842506ca35f82490a96770252975e10daa681`, qui contient le publisher certifié 49.11.
- **Pile 51.3 → 51.8 fusionnée** dans `main` (#84, merge `e44a10b`).
- **51.4 livré** (#85, empilée sur #84) : la partie A (`8ea51ed`) élargit `atlas-export/v1` pour un
  KPI non monétaire, sans découpage par période et à une seule entité ; la partie B (`79a16a7`)
  livre le graphe de skifer-atlas#270, son manifeste et la fixture
  `tests/fixtures/atlas/last_value/`. Les tests DuckDB retrouvent les deux moyennes et les deux
  comptes journaliers de l'auteur, vérifient les refus de réagrégation et la différence entre le
  modèle original et le modèle livré sous D3.
- **51.9 livré** sur la branche locale. A ajoute `keep_rank`, B l’applique au pont de `n03`,
  C1 certifie les comptes par entité et période et C2 applique la politique à la requête.
  La preuve nomme les couples incomplets sans divulguer les comptes.
- **Corrections de la relecture externe** intégrées au plan (§2.2, D4 rouvert, D5, D6, D9, 51.9,
  51.11, 51.16, §12, §13). D6 et D9 arbitrés par Julien le 14 décembre.
- **skifer-atlas** : lot 0 (51.0 – 51.2) en une PR (#294) ; script de mesure de 51.11 (#297, plan
  Atlas 0048).
- **51.6 livré sur branches.** Le plan Atlas 0049 fournit l’exporteur et la référence DuckDB
  de `contrat-moteur` (`d3a57c3`). Skifer livre `atlas check-export` (A), la jointure
  via l’extension du projet (C) et les six fichiers exportés à l’octet (B).
  Les tests retrouvent le total de 395 et les montants Nord 215 et Sud 180.
- **Suite** : lancer le script de 51.11 sur le corpus réel, hors dépôt. Règle du 15 décembre : le
  moins de PR et de runs de CI possible, une PR par plan ou par pile, gate local d'abord.

## 0 ter. Mise à jour du 14 décembre 2026, après-midi (historique)

- **51.8 C clos.** Re-dev 2 `666a926` : apports de `f8b4c9b` reportés sur `d08c0ae`. La mutation
  de la config chargée (`envs[env_name] = {}`) est remplacée par une lecture non mutante d'un
  bloc d'environnement vide. Gate 6534 / 88 vert, CI GitHub verte (run 49273072659). La branche
  `feat/plan51-51.8-c-redev-alt` est absorbée et peut être supprimée.
- **PR unique 51.3 → 51.8** ouverte depuis `feat/plan51-51.8-multi-entity` (décision du 14 décembre).
- **51.4 bloqué par une décision de conception.** L'auteur de skifer-atlas#270 a donné son
  accord écrit (commentaire de l'issue). Mais le vrai graphe de #270 n'entre pas dans
  `atlas-export/v1` tel que 51.3 l'a figé : `currency` exigée par entité (score et décompte non
  monétaires), `date_columns` non vide, R4 exige un nœud `temporal` (#270 calcule `day` par un
  `compute`), et R6 (entité dans le modèle) contredit R2 (dimensions = `group_by` de la sortie)
  pour un KPI non décliné. De plus, les métriques `non_additive` de l'original sont refusées par
  D3 sur la bonne requête (par jour) ; le sens voulu est `semi_additive` sur `day`. Brief prêt
  dans la session ; Codex s'est arrêté à raison avant d'écrire.
- **Côté skifer-atlas, plan 0047 (lot 0, 51.0 – 51.2)** : point 1 (moteur `v4.2.0`) sur
  `feat/0047-skifer-4.2`, CI verte ; point 3 (garde SQL par emplacement) sur `feat/0047-garde-sql` ;
  point 2 (51.1) bloqué : les six KPI et déclinaisons de la démo Nordis tronquent au mois civil
  sur `fiscal-nordis` (trimestres). Option recommandée : Atlas adopte le format de calendrier D1.

## 0 bis. Mise à jour du 14 décembre 2026, midi (troisième changement de machine) — lire d'abord

La CI du run 49242696175 (51.8 B) est **verte**. 51.8 C est livrée sur `feat/plan51-51.8-multi-entity`,
mais deux re-devs concurrents existent : deux sessions Claude travaillaient sur le même worktree.

| Commit | Où | Contenu | Gate |
|---|---|---|---|
| `b0cc776` | branche | 51.8 C (Codex) : `publish_group_output`, `group_output` fermé, noms injectifs | vert |
| `d08c0ae` | branche (HEAD) | re-dev 1 : filtre non lié → `PublicationRefused` (plus de `KeyError`), pas de GRANT prouvé, politique de lignes sans identité, test `PROD` en majuscules + CHANGELOG **Fixed** | 6519 / 87, vert |
| `f8b4c9b` | `feat/plan51-51.8-c-redev-alt` (parent `b0cc776`) | re-dev concurrent : bloc d'environnement `None`, noms `revenu_` / `_revenu` / `\n`, D6 avec filtre (`local_a` + `in [A,B]` / `eq B`, `in [A,X]`, ordre B, A), republication | 6531 / 87, vert |

**Reprendre :** reporter sur `d08c0ae`, en un commit `fix(plan51-51.8): … (part C re-dev 2)`, les apports
de `f8b4c9b` que `d08c0ae` n'a pas. Point à revoir : `f8b4c9b` remplace un bloc d'environnement
`None` par `{}` **en mutant** la config chargée (`envs[env_name] = {}` dans `config.py`). Gate complet,
puis push, puis CI. Ensuite : **une seule PR** pour toute la pile 51.3 → 51.8 (décision de
l'utilisateur du 14 décembre), puis 51.4. Une seule session à la fois sur la branche.

Environnement WSL (`~/.aid/worktrees/skifer/reprise`) : JDK 17 dans `~/.local/jdk/jdk-17.0.21.1+2`
(`JAVA_HOME`), pas de `caffeinate`. Push par `gh.exe` comme assistant d'identification.

## 0. Mise à jour du 14 décembre 2026 (second changement de machine)

51.7 est clos (ci-dessous). **51.8 est en cours** sur `feat/plan51-51.8-multi-entity` (empilée sur
51.7, poussée, aucune PR). Arbitrages humains des 12 et 14 décembre : section 51.8 du plan
(« Précisions arbitrées ») — ils font foi.

| Partie | Commits | État |
|---|---|---|
| 51.8 A — le moteur lit le manifeste (`metadata.atlas_manifest`), R8–R10 au chargement, `union_rows` à la requête, metric views refusent les modèles Atlas et tout `non_additive` | `ec2f8eb` (Codex), re-dev `0073e78` | **Clos.** Relecture sonnet en 4 passes. Gate 6436 / 88. CI GitHub verte. |
| 51.8 B — garde `combine_results` : `CASE WHEN COUNT(DISTINCT entité) = N AND COUNT(*) = COUNT(col) THEN agg END` | `baf91e4` (Codex), re-dev `6235f25` | **Clos.** Relecture sonnet en 2 passes. Gate 6464 / 88. CI GitHub dispatchée (run 49242696175), résultat non vu avant le changement de machine : à vérifier. |
| 51.8 C — sortie Groupe (table par audience, `group_output` dans `config.yaml`, D6 par déclaration + refus) | aucun | **À lancer.** Le premier lancement de Codex s'est arrêté à raison avant d'écrire : `<name>__<audience>` n'était pas injectif. Règle tranchée (`4b4efc7`, plan §51.8) et ajoutée au brief ci-dessous (annexe A). |

**Reprendre :** `git switch feat/plan51-51.8-multi-entity` ; vérifier la CI du run ci-dessus ; lancer
l'agent de dev avec l'annexe A (`codex exec -m gpt-6.2-astra -c model_reasoning_effort="high"
--dangerously-bypass-approvals-and-sandbox "<brief>" < /dev/null`, sous `caffeinate`), puis relecture
`claude -p` sans outil (découper le diff : au-delà d'environ 13 Ko par passe, sonnet dépasse 0,50 $),
tri vérifié dans le code, re-dev, gate complet, push, CI. Ensuite : PR(s) de la pile 51.3 → 51.8
(décision utilisateur), 51.4 (accord de l'auteur de skifer-atlas#270 requis).

## 1. Où on en est

**51.8 est livrée sur `feat/plan51-51.8-multi-entity`.** La partie C complète A
et B par la publication d’une table par audience sur `single_provider`.
Le contrôle couvre le périmètre d’entités et toutes les relations du SELECT.
Le récit du changement de machine en §0 et le brief en annexe décrivent l’état
antérieur à cette livraison.

Trois branches empilées, toutes poussées, **aucune PR ouverte** :

| Branche | Point | État |
|---|---|---|
| `feat/plan51-51.3-export-schema` (depuis `main` @ `6793c9c`) | 51.3 — schéma `atlas-export/v1`, R1–R13 vérifiées par mutation | **Clos.** `4888aaa`, re-dev `94930dc`, `616e97b`. Gate 6308 passés / 87 sautés. |
| `feat/plan51-51.5-calendar` (sur 51.3) | 51.5 — un seul format de calendrier (D1) | **Clos.** `235cc21`, re-dev `41ce80e`. Gate 6341 / 87. |
| `feat/plan51-51.7-additivity` (sur 51.5) | 51.7 — `additivity` explicite (D2), `non_additive` au grain (D3) | **Clos** (repris le 11 déc. sur la nouvelle machine). `e12ee5c` (WIP amendé, plus tests grain par `sql` et sans grain), relecture `claude-sonnet-5` ACCEPT_WITH_FIXES, re-dev 1 : une entité de grain non déclarée ou une clé sans dimension est refusée au lieu de retomber sur une dimension homonyme. |

Chaque point a suivi : brief → dev (Codex) → relecture `claude -p` sans outil → tri vérifié
dans le code → re-dev. Une seule PR pour la pile est envisageable, ou une par point : décision
utilisateur.

## 2. Reprendre 51.7

1. `git switch feat/plan51-51.7-additivity`, relire le commit WIP contre la spec ci-dessous.
2. Gate complet (voir §5). S'il est vert : amender le commit WIP en
   `feat(plan51-51.7): explicit additivity for Atlas-delivered models, non_additive refused above the declared grain`
   (un point = un commit), puis relecture externe et tri.
3. Points de la spec à vérifier explicitement dans le WIP :
   - **D2** : un modèle est « livré par Atlas » s'il porte `metadata.delivered_by: atlas-export/v1`
     (`metadata` est libre : pas de resserrement de `semantic-model/v1`). Métrique sans
     `additivity` dans un tel modèle → erreur de `SemanticValidator.validate` **et** refus au
     chargement dans `SemanticEngine._get_model` (le modèle n'entre pas dans le cache, aucun SQL).
     Valeur `delivered_by` inconnue = warning. Défaut `additive` inchangé hors marqueur.
     Fixture : marqueur ajouté à `tests/fixtures/atlas/models/revenu_net.yaml`, hash rafraîchi
     dans `export.yaml`, mutation `R8-delivered-marker-missing`.
   - **D3** (tous modèles) : sans jointure, `non_additive` permis seulement au grain déclaré —
     chaque colonne de clé des entités de `grain:` correspond à une dimension (même `name`, sinon
     même `sql`) groupée ou épinglée par `eq`. Sans grain → refus (fail closed). Refus à travers
     une jointure : message et test existants inchangés. Message : métrique, modèle, dimensions
     de grain manquantes dans l'ordre, remède.
   - `test_non_additive_metric_is_allowed_without_join` modifié avec raison écrite (D3) ; tests
     positifs au grain et épinglé ; cas #270 synthétique (`daily_distinct_users`, grain
     `[day, entite]`) refusé avant SQL sur DuckDB, accepté au grain.
   - Doc : `docs/semantic.md` (anglais), `docs/integrations/atlas/README.md` §3,
     `contrat-v1.md` (R8 appliquée par le moteur), CHANGELOG (D3 en **Changed** avec migration),
     §17 du plan.

## 3. Décisions prises pendant ces points (non écrites dans le plan)

- **51.3** : la copie gelée du KPI porte `fiscal-nordis`, refusée par D1 ; la fixture positive
  est `kpi/revenu-net-d1.yaml` (seule la clé renommée). `atlas_commit` ne porte pas ce fichier :
  écrit dans les limites. Les règles R1–R13 vivent dans le test (`check_export`), pas dans
  `src/` ; la doc a une colonne « appliquée par le moteur » honnête. `models[].kpi` lie un modèle
  à sa définition ; `scope` reste global (un `scope` par modèle pourra s'ajouter en option).
  R10 exige une conversion dès que les devises diffèrent, quel que soit le mode multi-entités
  (texte du plan).
- **51.5** : « calendrier de grain déclaré » = clé `grains` présente → `timezone` requis,
  `grain` + `value` par période, contiguïté par grain au chargement (`parse_calendar`). Sans
  `grains`, comportement historique à l'identique (les clés `grain`/`value`/`timezone` y sont
  ignorées, avertissement de `validate_calendar`). Le fuseau est contrôlé sur la dimension qui
  reçoit réellement les bornes (`_planned_date_dimension`, jointures comprises) et doit être
  **égal** à celui du calendrier : aucune conversion en v1. Horodatage comparé par
  `CAST(col AS DATE)` (sqlglot rend `TRY_CAST` sur DuckDB et Fabric, sans effet ici). Le
  manifeste pointe un fichier de calendrier (`calendars[].path`) ; R5 est donc appliquée par le
  moteur.
- **51.7** : D3 s'applique à tous les modèles, pas seulement à ceux d'Atlas : aucun exemple du
  dépôt n'utilise `non_additive` (mesure du risque §14).

## 4. Points ouverts

- **Hors périmètre de 51.7, à trancher** : `publish_metric_views` traduit une métrique `non_additive`
  sans la refuser ; une metric view laisse Genie la ré-agréger au-dessus du grain, ce que D3
  refuse dans le planner. Même famille que le refus existant de `semi_additive` dans
  `metric_views._reject_unsupported`.

- **Conception (à trancher, 51.6 / 51.9)** : dans la fixture, `mois_fiscal` porte la `value`
  d'une période, pas une date de ligne. Filtrer ce modèle par période demanderait une égalité
  sur `value`, pas un intervalle ; `revenu_net` n'est donc pas abonné au calendrier.
- Les calendriers historiques gardent `col <= 'end'`, qui exclut le dernier jour d'une colonne
  horodatée (défaut préexistant, conservé pour l'octet pour octet ; documenté).
- Suite du plan côté `skifer` : 51.4 (fixture de skifer-atlas#270, accord de son auteur, après
  51.7), 51.8 (D5/D6, après 51.7). Les points `skifer-atlas` (51.0–51.2, 51.6…) passent par un
  plan Atlas (`docs/KICKOFF.md` §3 du dépôt Atlas).

## 5. Environnement

Gate complet : `pytest tests/ -x --tb=short -q && ruff check src/ && lint-imports && mkdocs build --strict`,
avec un JDK 17 (`JAVA_HOME`), ≈ 25 minutes. La venv doit contenir, comme la CI,
`skifer-duckdb` à `76aa8f6ed8242136abd0682604a497208261e55f` (installé `--no-deps`) et `pip`
(`python -m ensurepip`) : sans eux, `test_evaluate_authoring.py` et `test_guide.py` échouent
pour des raisons d'environnement, pas de code.

## Annexe A — brief de dev 51.8 C (tel que lancé, avec la précision de l'orchestrateur)

````markdown
Tu es l'agent de dev du Plan 51, point 51.8 partie C, dans le dépôt skifer (répertoire courant, branche `feat/plan51-51.8-multi-entity`, qui contient déjà les parties A et B). Un seul commit local, message :
`feat(plan51-51.8): Group output — one table per audience on a single provider, declared entitlement (part C)`
avec en dernière ligne `Co-Authored-By: Codex <noreply@openai.com>`. Tu ne pousses pas. Tu ne conçois pas : une décision de conception manquante = arrêt et rapport.

## À lire
- `docs/roadmap/51_atlas_liaison_plan.md` : D5, D6 (§5), section 51.8 et ses deux blocs de précisions arbitrées (12 et 14 décembre) — ils font foi.
- `git log --oneline main..HEAD` et les commits 51.8 A/B : `atlas_manifest.py`, `SemanticEngine._atlas_model_entry`, `SemanticPlan.entity_scopes`, le contrôle `union_rows`.
- `SemanticEngine.create_view` (modèle de flux à suivre : gate de certification, résolution par le planner, refus d'une politique de lignes, recheck, schéma des vues), `_validated_view_schema`, `_env_config`.
- `src/skifer/core/connector.py` (`CatalogContract.table_exists`, `PublicationContract.write_table`, `ConnectorCapabilities.writes`), `tests/fakes/duckdb_connector.py`, `tests/test_atlas_manifest.py` (fixtures `export`, `combined`).

## Spécification
C1 — Configuration, bloc de l'environnement actif dans `config.yaml` :
```yaml
group_output:
  montage: single_provider        # single_provider | consolidation_copy | federation
  audiences:
    groupe_finance:
      entities: [A, B]
```
Lecture fermée et fail-fast : clé inconnue, `montage` hors de la liste, audience non identifiant SQL simple, `entities` absente / vide / non liste de chaînes / avec doublons → erreur nommant la clé. Bloc absent → toute publication Groupe refusée (« declare group_output in config.yaml »). `consolidation_copy` et `federation` sont des valeurs **valides** mais refusées à la publication comme non qualifiées dans cette version (message distinct, test par valeur).

C2 — `SemanticEngine.publish_group_output(semantic_query, *, name, audience, consumer_context=None, override=None) -> str` (FQN écrit). Tous les refus ont lieu **avant toute écriture et tout DDL** :
1. `name` et `audience` identifiants sûrs ; la table cible est `<name>__<audience>` (identifiant sûr), dans le schéma des vues sémantiques résolu comme `create_view` (catalogue compris).
2. C1 lu ; montage `single_provider` ; audience déclarée.
3. Le modèle racine est livré par Atlas (`_atlas_model_entry` non `None`), sinon refus : une sortie Groupe exige un périmètre d'entités déclaré.
4. Même gate de certification, même résolution par `SemanticPlanner` (donc `union_rows` et la garde `combine_results` s'appliquent), même refus d'une politique de lignes et même recheck que `create_view`.
5. Entités de la sortie = entités attendues du `scope`, restreintes par le filtre de la requête sur la dimension entité (`eq` → une, `in` → ses valeurs ; les autres cas sont déjà refusés par le planner). L'audience doit les couvrir toutes, sinon refus nommant les entités manquantes dans l'ordre du manifeste (D6 : pas de « total Groupe » partiel sous le même libellé).
6. Entrées lisibles là où la sortie se construit : le connecteur actif implémente `CatalogContract` et `PublicationContract`, déclare `overwrite` dans `capabilities.writes`, et `table_exists` est vrai pour **chaque** relation source du plan compilé (toutes les sources, jointures comprises) ; sinon refus nommant la relation.
7. Écriture : `write_table(fqn, select_sql, "overwrite")` avec le SQL compilé (même SELECT que `query`, garde comprise). Le moteur n'émet aucun GRANT.

C3 — Tests (DuckDB réel, sur la fixture Atlas) : une sortie correcte passe sur `single_provider` — la table `<name>__<audience>` existe et contient exactement les lignes attendues, pour une métrique `combine_results` (total, et NULL du mois incomplet) et pour une métrique `union_rows` groupée par entité. Chaque refus de C1 et C2 est testé **par l'absence d'effet** (aucune table créée, aucune instruction d'écriture ou DDL émise) : bloc absent, clé inconnue, montage non qualifié (×2), audience inconnue, nom ou audience non sûrs, modèle non Atlas, audience qui ne couvre pas toutes les entités (dont le cas d'un filtre `in` qui réduit la sortie à des entités couvertes → accepté), relation source absente, connecteur sans `write_table`/`table_exists` ou sans `overwrite`, politique de lignes, refus `union_rows` du planner. Aucun test existant affaibli.

C4 — Documentation : `docs/integrations/atlas/README.md` (section « Sortie Groupe » : montages, audiences, ce que le moteur garantit et ce qu'il laisse à l'opérateur — le GRANT de la table de l'audience), `docs/semantic.md` (anglais), la référence de `config.yaml` là où les autres clés d'environnement sont documentées, `CHANGELOG.md` `[Unreleased]`, §17 du plan (51.8 livrée), et `docs/roadmap/51_atlas_liaison_resume.md` (§1 : 51.8 livrée sur `feat/plan51-51.8-multi-entity`). `mkdocs build --strict` vert.

## Contraintes
Insertion-only (justifie chaque ligne supprimée). `semantic-model/v1` inchangé. Aucun import Spark/jsonschema dans la couche sémantique ; `lint-imports` tenu. Pas de bump, ni CI, ni `pyproject.toml` racine ; `packaging/skifer/pyproject.toml` seulement si tu crées un module (préférer ne pas en créer).

## Gate (en entier, avant de commiter)
`source .venv/bin/activate && caffeinate -i pytest tests/ -x --tb=short -q -p no:cacheprovider && ruff check src/ && lint-imports && mkdocs build --strict`
Échec sur un test non touché : rejoue sur la base sans ton diff, signale, ne contourne pas.

## Rapport
Tableau point (C1…C4) | fait / écart | preuve. Puis SHA, résultat du gate, lignes supprimées et pourquoi, décisions prises hors brief.

## Précision de l'orchestrateur (suite à ton arrêt du 14 déc. : collision `<name>__<audience>`)
Ton constat est retenu : la convention n'était pas injective (casse, et `__` dans les composants). Règle arrêtée, à appliquer en C1 (noms d'audiences dans `config.yaml`) et en C2.1 (`name`, `audience`) :
- chaque composant doit correspondre à `^[a-z](?:[a-z0-9]|_(?!_))*(?<![_])$` — minuscules, chiffres, underscores simples, ni `__`, ni underscore en tête ou en fin ;
- dès lors `<name>__<audience>` est injectif et insensible à la casse des plateformes ; ajoute un test qui prouve l'injectivité sur tes deux exemples (`revenu` + `eu__finance` refusé, `revenu__eu` + `finance` refusé, `Finance` refusé) et un test de refus au chargement de la config pour une audience non conforme ;
- documente la règle et sa raison (une table par audience ne doit jamais pouvoir être écrasée par la publication d'une autre audience).
Le reste du brief est inchangé. Reprends depuis le HEAD actuel (`1c8224b`).
````
