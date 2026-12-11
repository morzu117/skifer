# Plan 51 — reprise (11 décembre 2026, changement de machine)

Document de passation : il permet de reprendre le Plan 51 côté `skifer` sur une autre machine,
sans la session qui l'a commencé. Les pages mémoire (`aid mem`) et les briefs de dev restent
sur l'ancienne machine ; ce qui suit en reprend l'essentiel. La source de vérité reste
[`51_atlas_liaison_plan.md`](51_atlas_liaison_plan.md) ; en cas de contradiction, le plan
l'emporte.

## 1. Où on en est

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
