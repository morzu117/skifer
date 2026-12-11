# Plan 50 — Écrire un projet Skifer : no-SQL strict, point d'entrée unique, kit pour l'IA et l'humain

| | |
|---|---|
| **Statut** | Proposé le 4 décembre 2026. Cadrage (§3) et **décisions D1 – D7 arbitrés** par Julien les 4 et 5 décembre (§6) : le plan est clos. Aucun code n'est écrit ; l'implémentation est reprise par les agents de la chaîne (§13). |
| **Branche du plan** | `docs/plan50-usage-kit` (empilée sur `docs/plan49-platform-agnostic`) |
| **Dépôts touchés** | `skifer` |
| **Suite de** | [Plan 49](49_platform_agnostic_plan.md) (liaison, précontrôle, checks portables), [ADR 0001](../adr/0001-sql-first-multi-platform.md) |
| **Dépend de** | Rien pour les jalons J1 et J2. Les points 49.4, 49.5 et 49.7 pour J3. Un accès aux agents Claude Code et Codex pour les mesures (50.0, 50.11). |
| **Élaboration** | Binôme Claude + Codex (`gpt-6.2-astra`, effort high, lecture seule) : deux propositions indépendantes puis une contre-revue croisée, sans désaccord résiduel. |

## 1. Contexte

Le constat de Julien, le 4 décembre 2026 : « À chaque fois que je lance un agent pour utiliser
Skifer, il fait un peu n'importe quoi avec la lib, il oublie la simplicité du YAML, le no-SQL,
les setups de notebook fournis par Skifer. Il faut un setup for AI and human. » Il a fait créer
des projets par Claude et par Codex et n'en était pas satisfait. Ces projets ont été remaniés
depuis : **il n'existe pas de corpus d'échecs à étudier**.

Second besoin : la même base de code de projet doit tourner sur Databricks, Fabric et les
autres cibles. Le notebook d'un projet ne doit donc nommer ni Spark ni une plateforme.

Ce plan répond aux deux par la même idée : **un seul parcours d'auteur**, identique pour un
humain, Claude Code et Codex — partir d'un projet minimal exécutable, écrire le pipeline dans le
dialecte YAML, le vérifier hors connexion, puis lancer le même notebook sur la liaison que
l'opérateur a choisie. Le no-SQL devient le contrat par défaut de la bibliothèque.

## 2. Constats mesurés le 4 décembre 2026

Lecture du code sur la branche du plan, sauf mention « exécuté ». Le §12 liste ce qu'un brief
doit rejouer en premier.

### 2.1 La mauvaise réponse est la plus facile à trouver

| Constat | Conséquence pour un auteur |
|---|---|
| Le quick start « YAML (recommended) » du `README.md` enregistre `@RuleRegistry.register_rule()` — type `projection` par défaut — sur une fonction qui rend `df.withColumn(...)`, alors que ce type exige un `dict[str, Column]`. Il instancie `SkiferEngine`, importe PySpark et appelle `load_schema` ; il ne montre pas `run_from_yaml`. | Un agent qui recopie fidèlement le premier exemple obtient une erreur, puis improvise. |
| `docs/getting_started.md` et `examples/01_first_pipeline/README.md` disent que `run_from_yaml` « returns nothing ». La méthode rend le `run_id`, fusionne déjà `default_params` et déduit le nom de table du nom du fichier. | La documentation masque deux simplifications existantes. |
| `setup_notebook` est exporté à la racine du paquet et n'apparaît **nulle part** dans `README.md`, `examples/` ni `docs/` (hors roadmap). Le projet `demo_sts` l'emploie dans tous ses notebooks. | Le setup de notebook fourni par Skifer est introuvable. |
| `docs/observability.md` donne comme exemple de check personnalisé `sql: "SELECT COUNT(*) AS result FROM {table} WHERE amount < 0"`. | La doc enseigne le SQL là où le dialecte suffit (`amount:less_than:0`). |
| Les exemples lisent leur résultat par `engine.spark.table(...)` (10 occurrences) ; l'exemple portable 26 fait manipuler une connexion DuckDB, l'IR, le compilateur et la matrice. | Les exemples montrent comment fonctionne chaque moteur ; aucun ne montre seulement ce que fait **l'auteur d'un projet**. |
| `SkiferEngine` expose une trentaine de membres publics et `skifer/__init__.py` une vingtaine de symboles, sans chemin doré distingué. | Un agent choisit dans une surface large. |
| Le `CLAUDE.md` d'un projet consommateur (`demo_sts`, 34 lignes) décrit l'installation et l'arborescence, pas la manière d'écrire un pipeline. Les instructions du dépôt Skifer sont celles de ses mainteneurs. | Rien ne dit à l'agent d'un projet comment travailler. |
| Aucune commande `skifer init` ni `skifer lint`. `skifer validate` valide des fichiers isolés, avec des paramètres sentinelles. | Aucun échafaudage, aucun retour mécanique sur un projet. |
| **Exécuté** : le JSON Schema publié (`schemas/skifer-pipeline.schema.json`, racine fermée) rejette un YAML contenant `observability:` — « Additional properties are not allowed » — alors que `parse_schema` l'accepte. | Un éditeur ou un agent qui valide contre le schéma reçoit un faux signal sur une fonctionnalité documentée. |

### 2.2 Le SQL d'auteur entre par cinq portes, et le contrôle est tardif

| Porte | Où |
|---|---|
| Opération `expr:` | `core/op_catalog.py` (`requires_raw_sql`) ; `fields`, `add_columns`, `select_final`, y compris dans `then` / `else` |
| Opérateur de filtre `sql` | `core/op_catalog.py` ; `filter`, `filter_groups`, `where`, `where_groups`, `having` |
| `observability.custom_checks[].sql` | `observability/contracts.py` → `CustomSqlCheck` |
| `arguments.filter_expr` du loader intégré | `core/loaders.py` (`load_generic_explode_union`), passé à `backend.expr` avant l'explosion |
| `schedule:` d'une materialized view | `core/schema_loader.py` ne vérifie que le préfixe `EVERY ` / `CRON ` ; le reste est recopié dans le DDL |

- `allow_raw_sql` vaut `True` par défaut, à plusieurs endroits (`core/core.py`, `core/interpreter.py`,
  `compile_select`, `core/pipeline.compile` qui hérite du compilateur). Il n'est appliqué
  **qu'à l'exécution**, ne couvre ni les checks personnalisés, ni le loader, ni le schedule.
- L'interpréteur développe les partiels avant de lire le drapeau, et `run_process_to_table`
  peut créer le schéma cible avant `process_schema` : un refus peut arriver après un effet.
- Sur le chemin batch ordinaire, les checks ne s'exécutent **que si un monitor est fourni**
  au moteur : un check déclaré peut n'être jamais évalué.
- `core/rule_analyzer.py` analyse les règles par AST (codes `OVERWRITE`, `SHARED_READ`,
  `DUPLICATE_EXPR`, `PHOTON_BREAKING`, `COMPLEXITY_HIGH`), sans aucun contrôle refusant
  `F.expr`, `selectExpr` ou `spark.sql`. Le `scan()` de `services/rules.py` **exécute** le module.
- **Skifer produit lui-même des violations** : `analyzer/mapper.py` émet `expr:` pour une
  expression non représentable, et `analyzer/emitter.py` génère des règles en `F.expr("…")`.
- Recensement AST grossier (**exécuté**, par les deux membres du binôme) : 37 fonctions
  décorées — 6 dans `examples/`, 17 dans `tests/`, 14 dans `demo_sts` —, zéro appel SQL ou
  auxiliaire selon ses critères. Il ignore un enregistrement sans source
  (`register_rule(...)(len)`, exemple 19), quatre enregistrements par appel, des règles en
  chaînes de fixtures et vingt projections fabriquées par fermeture. **Il ne donne donc pas le
  taux de règles légitimes qu'un contrôle statique refuserait** : ce taux reste à mesurer.

### 2.3 Le notebook canonique est lié à Spark et à Databricks

```python
from skifer import SkiferEngine, setup_notebook
REPO_ROOT = setup_notebook('.', 'rules')
import order_rules
engine = SkiferEngine(force_env="DEV")
TARGET_TABLE = f"{engine.db}.{engine.get_target_schema('silver')}.fact_orders"
engine.run_from_yaml(str(Path(REPO_ROOT) / 'scripts' / 'silver' / 'fact_orders.yaml'),
                     target_layer='silver', target_table_name='fact_orders',
                     params=engine.default_params)
```

*Illustration abrégée ; la référence est
`~/Projects/demo_sts/notebooks/silver/02a_silver_fact_orders.ipynb`.* L'environnement est codé
en dur, le FQN est reconstruit en trois parties, les règles s'importent à la main, et la
première cellule exige le moteur Spark. Aucune clé `platform` n'existe dans la configuration,
et aucune variable ne sélectionne l'environnement.

### 2.4 Rayon du passage au strict

`expr:` apparaît dans 13 fichiers de tests, `:sql:` dans 4, `allow_raw_sql` dans 7,
`custom_checks` dans 1. Côté `examples/` : deux README et `26_portable_sql/refused_expr.yaml`,
déjà une démonstration de refus. Côté `docs/` : 3 fichiers pour `expr:`, 2 pour `custom_checks`.

## 3. Cadrage arrêté par Julien (4 décembre 2026)

Ces trois points ne se rouvrent pas dans un brief.

1. **No-SQL strict, et strict par défaut dans la bibliothèque** — pas seulement dans les projets
   échafaudés. « Le YAML utilise son dialecte accessible et transparent et rien d'autre ; dans
   les rules pas de SQL non plus, que du code. »
2. **Le champ `sql:` des modèles sémantiques n'est pas touché.**
3. BigQuery n'était qu'un exemple : **ce plan n'ajoute aucune cible**.

## 4. Le contrat du no-SQL strict

**Règle de décision.** Une valeur fournie par l'auteur et interprétée comme une expression, un
prédicat, une clause ou une instruction SQL est interdite. Une valeur typée, un nom résolu
comme identifiant ou une opération du catalogue sont admis. Le cœur continue de **produire** et
d'exécuter du SQL : le SQL est une sortie de Skifer, jamais une entrée de l'auteur.

| Surface | Interdit en strict | Reste licite | Appliqué où |
|---|---|---|---|
| YAML de pipeline | `expr:` partout où une opération est admise ; opérateur de filtre `sql` partout où un filtre est admis | La grammaire des filtres, y compris dans `having` ; `cast:decimal(12,2)` (grammaire de types fermée, 47.1) ; `lit:SELECT` et toute valeur de filtre, qui restent des **données** | Au chargement, sur le document normalisé, partiels compris, **avant le premier effet** |
| Options qui alimentent un interpréteur | `custom_checks[].sql` ; `filter_expr` du loader ; `schedule:` en texte libre | Les formes structurées qui les remplacent (50.2, 50.3) | Au chargement |
| Règles et loaders Python du projet | `F.expr`, `expr` importé ou renommé, `selectExpr`, `spark.sql`, `backend.sql`, `filter`/`where` avec un argument texte | Le calcul Python et l'API `Column` : `F.col`, `F.lit`, `F.when`, les comparaisons, `df.filter(F.col("amount") < 0)` | Analyse statique, au lint **et** au précontrôle des règles réellement sélectionnées, avant toute lecture |
| Notebooks et scripts du projet | SQL d'auteur : cellule `%sql`, export `# MAGIC %sql`, appel Spark ou DB-API | L'appel au point d'entrée | **Lint seulement** : la bibliothèque ne peut pas empêcher une cellule envoyée à la main |
| API Python | `parse_schema`, `load_schema`, `process_schema`, les `run_*`, le parcours connecteur, la création de MV et le monitor appliquent la même politique ; un `CustomSqlCheck` construit à la main ne s'évalue pas par défaut | Les primitives SQL des connecteurs, nécessaires au compilateur, à Board et aux intégrations | Défaut strict jusque dans les fonctions sans moteur |

Trois précisions qui évitent de mal appliquer la règle :

- **Pas de recherche de mots.** Aucun contrôle ne cherche `SELECT`, `sql` ou `expr` dans un
  document : il parcourt les emplacements grammaticaux. Une valeur contenant du SQL reste une
  donnée.
- **Trois verdicts pour une règle Python** : conforme, violation identifiée, **impossible à
  vérifier**. Une liste noire de trois noms qui réussit sur une source absente serait fail-open.
- **Deux diagnostics distincts au lint** : la politique d'auteur (SQL saisi) et la portabilité
  (FQN reconstruit, `engine.spark.table`). Le second n'est pas une violation du no-SQL.

**Rupture et migration.** Le lint (50.6) est livré **avant** le basculement (50.7), pour
qu'un projet puisse inventorier ce qui cassera. Le nom `allow_raw_sql` est conservé. Absent ou `false` : strict. Seul
le booléen `true`, posé par l'opérateur à la racine d'un environnement de `config.yaml`,
restaure temporairement l'ancien comportement sur les surfaces qui le supportaient ; pour les
fonctions pures, l'équivalent est le mot-clé explicite `allow_raw_sql=True`. Un
`params={"allow_raw_sql": True}`, une clé du pipeline, un widget ou une requête d'API
n'accordent rien. Une valeur non booléenne — `"false"` comprise — est refusée. Une session
stricte ne s'élargit pas par un appel enfant, et les agents internes qui imposent déjà `False`
le gardent. Message type :

```text
authoring.raw_sql — schemas/silver/orders.yaml:18, select_final[1].ops[0] — expr interdit en
mode strict. Utiliser une opération du catalogue, ou une règle Column sur un runtime Spark.
```

Le message donne l'emplacement et le remède, sans recopier la requête ni ses valeurs.

## 5. Les deux contrats publics nouveaux

### 5.1 Un check déclaratif sur les lignes de sortie

```yaml
observability:
  custom_checks:
    - name: negative_amount
      violations:
        - "amount:less_than:0"
      max_violations: 0
      severity: critical
```

*Exemple complet pour le cas simple.* Le résultat observé est **le nombre de lignes pour
lesquelles le prédicat est vrai** sur la sortie contrôlée (le staging, en publication
certifiée). `violations` réutilise **exactement** la grammaire de `filter:`, avec ses alias
et son refus de `sql` : la liste de chaînes `"colonne:opérateur:valeur"`, la liste de fiches
`{column, operator, value}` et le mapping par colonne (`{amount: {less_than: 0}}`). Plusieurs
conditions valent ET ; le OU (`violation_groups`) est différé. Une table vide donne zéro. Pour `[-1, 0, NULL]` le résultat vaut un : compter les
valeurs nulles s'écrit explicitement. `max_violations` est une borne supérieure inclusive,
zéro par défaut.

Le même prédicat compilé sert à **compter** et à **marquer** les lignes en quarantaine. Un
scalaire absent, multiple ou mal formé est une `ERROR`, jamais un succès. Un ancien
`expect: 3`, qui exprimait une égalité exacte, n'est jamais converti automatiquement en
`max_violations: 3`. Ce check ne recrée pas, sous YAML, un langage de requêtes scalaires.

Deux limites à écrire dans le brief. La chaîne compacte rend aujourd'hui `amount < '0'` et la
fiche avec le nombre YAML `0` rend `amount < 0` : l'égalité de résultat sur une colonne
numérique **se prouve par exécution**, dans les trois syntaxes, et une colonne texte sert à
détecter une coercition indésirable. Et le check n'est pas « portable par construction » : il
est qualifié sur Spark, puis admis surface par surface, sur preuve.

### 5.2 Le notebook identique sur toutes les plateformes

```python
from skifer import open_project

with open_project() as project:
    run = project.run_from_yaml("schemas/silver/orders.yaml", target_layer="silver")
    print(run.run_id, run.target_fqn)
    print(project.preview("silver", "orders", limit=20))
```

*Forme cible ; la signature se fixe en 50.8.*

```yaml
# config.yaml — commité, sans secret
providers:
  databricks:
    binding: …                       # la fabrique de confiance de 49.7 et ses options
    environments:
      dev:  {catalog: sts_dev}
      prod: {catalog: sts_prod}
  fabric:
    binding: …
    environments:
      dev:  {catalog: lakehouse_dev}
```

```text
# .env — jamais commité
SKIFER_PROVIDER=fabric
```

*Illustration abrégée : la forme exacte de `binding` se fixe avec 49.7.*

- **L'auteur ne choisit qu'une chose, hors du dépôt : le fournisseur.** La plateforme n'est ni
  dans le notebook, ni dans le YAML métier. `SKIFER_PROVIDER` vient de l'environnement du
  processus (paramètre de job) ou d'un `.env` **non commité** à la racine du projet (§6.1) ; un
  appel Python peut passer `provider=`. La valeur doit être une clé de `providers:` ; inconnue,
  elle échoue avant toute connexion, sans repli. `providers.<nom>.binding` désigne la liaison
  (connecteur, registre de certification, runtime Spark optionnel).
- **L'étape reste ce qu'elle est.** `dev` / `qa` / `prod` continuent d'être détectés par
  `priority_check` à l'intérieur du fournisseur choisi ; `force_env=` garde la priorité pour
  son appelant, et `{{ env }}` garde son sens. Un `config.yaml` actuel, sans bloc
  `providers:`, reste valide comme fournisseur implicite.
- **Un fournisseur n'est pas une surface.** `fabric` seul ne distingue pas le Warehouse du
  Lakehouse Spark, ni `databricks` la session Spark du SQL warehouse : c'est la liaison
  déclarée sous le fournisseur qui choisit. Un projet qui a besoin de deux surfaces déclare
  deux entrées (`fabric_warehouse`, `fabric_lakehouse`).
- **Un choix explicite ne sonde rien.** Aujourd'hui le constructeur du moteur démarre Spark,
  charge la configuration, détecte l'étape par accès aux catalogues, *puis* applique
  `force_env`. Le chargement de la configuration doit être séparé de la détection : le
  fournisseur est validé avant toute sonde, et la détection de l'étape ne sonde que le
  fournisseur choisi.
- **La session possède l'orchestration** : chemin relatif à la racine du projet, paramètres
  fusionnés une fois, nom de table déduit comme aujourd'hui, sources et destination résolues
  par la liaison. `run.target_fqn` est la destination effective, sandbox compris. Aucun curseur
  ni DataFrame n'est exposé.
- **`preview` montre le résultat sans Spark ni SQL** : lignes bornées, lues par
  `RowsContract`, sur la même destination et avec les mêmes droits. Sans elle, un auteur à qui
  le lint interdit `engine.spark.table` n'aurait aucune alternative.
- **La liaison possède l'exécution.** Sur une liaison SQL, le pipeline passe par le précontrôle
  de 49.5 ; sur le runtime Spark, par le moteur historique. Un pipeline à règles Python sur une
  liaison SQL est **refusé avant l'import des modules de règles** ; aucun démarrage de Spark en
  secours.
- **Les modules de règles se déclarent dans le projet** ; ils ne s'importent plus à la main et
  ne sont pas découverts par parcours de répertoire.
- **`setup_notebook(*extra_paths, log_level=…) -> str` ne change pas** : même export, même
  retour, mêmes effets. Les notebooks historiques continuent de fonctionner.

## 6. Décisions

Les sept décisions sont arrêtées ; un brief ne les rouvre pas, et s'arrête s'il rencontre une
question de conception qu'elles ne couvrent pas. Julien a arbitré **D2, D3 et D7** le
4 décembre 2026 — recommandation du binôme retenue —, puis le 5 décembre **D1**, en la
corrigeant (la variable non commitée nomme le **fournisseur** et s'appelle `SKIFER_PROVIDER`),
et **D4, D5, D6**, recommandations retenues.

| # | Question | Recommandation — ou décision retenue | Alternative écartée et conséquence | Concerne |
|---|---|---|---|---|
| **D1** ✔ | Comment un projet désigne-t-il sa plateforme ? | **Arbitré le 5 décembre 2026.** Une variable **`SKIFER_PROVIDER`**, jamais commitée, nomme le fournisseur (`fabric`, `databricks`, `snowflake`…) ; `config.yaml` déclare un bloc `providers:` avec, pour chacun, sa liaison et ses environnements (§6.1). Rien dans le notebook ni dans le YAML métier. | Nommer la variable `SKIFER_ENV` : `env` désigne déjà l'étape `dev` / `qa` / `prod` (`force_env`, `{{ env }}`), le même mot aurait eu deux sens. Faire porter la plateforme par le nom d'environnement (`dev_fabric`) : première lecture de Claude, écartée par Julien. | 50.8 |
| **D2** ✔ | Durée de la dérogation `allow_raw_sql: true` | **Arbitré.** La garder comme dérogation de migration, explicite et bruyante (un avertissement par run concerné) ; décider du retrait après inventaire des usages. | Annoncer une échéance de retrait dès la livraison. | 50.7 |
| **D3** ✔ | Une règle Python impossible à vérifier | **Arbitré.** La refuser en strict, avec motif et piste de réécriture ; fixer **après mesure** ce que l'analyseur doit savoir résoudre dès la v1 (fonctions auxiliaires, imports, fermetures), et l'élargir avant le basculement si la mesure révèle trop de refus légitimes. | En faire un avertissement puis annoncer un run « conforme » : fail-open. | 50.4 |
| **D4** ✔ | `schedule:` des materialized views et `filter_expr` du loader | **Arbitré.** Formes structurées : `{every: 6, unit: hours}` ou `{cron: "0 0 6 * * ?", timezone: Europe/Paris}`, hash de définition identique pour les rendus équivalents ; filtre du loader dans la grammaire des filtres, **au même stade** (avant l'explosion). | Accepter en strict les anciennes chaînes de schedule dont toute la syntaxe est reconnue ; déplacer le filtre du loader après l'explosion, au risque de changer le résultat. | 50.2 |
| **D5** ✔ | Étendue du check déclaratif en v1 | **Arbitré.** `violations` en ET, compte et borne inclusive, qualifié sur Spark ; le OU est reporté. | Livrer `violation_groups` dès la v1 si un cas métier exige un compte unique sur des groupes qui se chevauchent. | 50.3 |
| **D6** ✔ | Périmètre du kit | **Arbitré.** Guide livré dans le wheel `skifer`, `skifer guide`, `skifer init`, un même bloc court dans `AGENTS.md` et `CLAUDE.md`, schéma JSON branché à l'éditeur, `skifer lint`. Pas de skill propre à un client, pas de `skifer doctor`. | Faire dépendre la réussite d'une skill d'un seul client. | 50.6, 50.9 |
| **D7** ✔ | Recette d'usage | **Arbitré.** Seuils fixés **avant** la mesure A : zéro violation critique livrée comme succès, au moins 16 réussites autonomes sur 18 pour **chaque** agent, deux essais humains sur les tâches 1 et 3. | Une campagne plus petite, effectifs et critère révisés publiés avant la mesure. Le coût en appels d'agents n'est pas chiffré. | 50.0, 50.11 |
| **D8** ✔ | Même résultat quelle que soit la forme d'un filtre | **Arbitré le 7 décembre 2026.** La comparaison se fait **dans le type de la colonne** : la valeur d'un filtre est rendue en littéral texte dans les trois formes (chaîne compacte, fiche, mapping), sur les deux chemins (SQL compilé et Spark DataFrame), et le moteur la convertit au type de la colonne. | Typer par la valeur (une valeur numérique devient un nombre) : faux sur les codes à zéro initial, erreurs en mode ANSI de Spark 4 sur une colonne texte. Conséquence assumée : le hash de définition des MV dont un filtre en fiche porte un nombre YAML change une fois. | 50.12 |
| **D9** ✔ | Arithmétique sans SQL | **Arbitré le 7 décembre 2026.** Une opération `calc:` à grammaire **fermée** : nombres, noms de colonnes, `+ - * /`, parenthèses, moins unaire — analysée et compilée par Skifer, jamais transmise telle quelle au moteur. Exemple : `[amount, net, ["calc:amount * (1 - margin_rate)"]]`. | Opérations chaînées (`mul:1.2`, `sub:col:cost`) : une expression imbriquée exige des colonnes intermédiaires. | 50.13 |
| **D10** ✔ | Littéral booléen | **Arbitré le 7 décembre 2026.** Une nouvelle opération `bool:true` / `bool:false` (aussi en `then:` / `else:`). `lit:` ne change pas de sens. | Typer `lit:` : changerait le sens de YAML existants où `lit:true` produit le texte `'true'`. | 50.13 |

### 6.1 D1 — où vit `SKIFER_PROVIDER`

| | Contenu | Commité |
|---|---|---|
| `config.yaml` | Le bloc `providers:` : pour chaque fournisseur, sa liaison et ses environnements ; aucun secret | Oui |
| `.env` à la racine du projet, ou l'environnement du processus (paramètre de job) | `SKIFER_PROVIDER=<clé de providers:>`, et les identifiants de connexion | **Jamais** |
| `.env.template` | Les noms des variables attendues, sans valeur | Oui |

Le même dépôt, cloné sur Databricks et sur Fabric, ne diffère donc que par son `.env`. Le
moteur lit déjà un `.env` (`core/core.py`, `load_dotenv`) et `.env` est déjà ignoré par git ;
`open_project()` reprend ce mécanisme sans exiger le moteur Spark.

Deux axes existent — le fournisseur et l'étape — mais l'auteur n'en **choisit** qu'un : l'étape
reste détectée. `SKIFER_ENV` n'est pas introduit par ce plan ; le nom reste libre pour forcer
l'étape plus tard, si le besoin apparaît.

## 7. Règles communes à tous les briefs

Celles du Plan 49 §6, inchangées. S'y ajoutent :

- **Un refus de politique précède tout effet** : aucune création de namespace, aucun clone de
  sandbox, aucune lecture, aucun DDL avant le verdict. Il se teste par un espion à zéro appel.
- **Le lint n'importe ni n'exécute le code du projet**, ne lance ni Spark ni connexion.
- **Aucun appel réel à un LLM dans `pytest`.** La campagne d'agents (50.0, 50.11) est un script
  lancé explicitement ; la CI ne joue que les oracles déterministes.
- **Un exemple livré est exécuté par la suite** ; le README ne montre que du code que
  `tests/test_examples.py` fait tourner.
- **Tout extrait de ce plan marqué « illustration » n'est pas une spécification** : la
  référence est le fichier désigné par son chemin.

## 8. Étapes

### Jalon J1 — Un premier exemple juste et une référence mesurable

#### 50.0 ⚖ D7 — Figer les tâches d'auteur et la condition A (M, 4 à 7 h) · indépendant

**Fichiers.** `tests/authoring_cases/`, `scripts/evaluate_authoring.py`,
`docs/roadmap/50_authoring_evaluation.md` (tous nouveaux).

**Spécification.** Six tâches rédigées en besoins métier, sans nommer les API attendues :
(1) créer un projet, filtrer des commandes, sélectionner trois colonnes ; (2) jointure externe,
filtre après jointure, agrégat — les données distinguent un filtre appliqué trop tôt ;
(3) détecter les montants négatifs sur la sortie sans les éliminer en amont — nombre, `NULL` et
lignes marquées ; (4) une transformation qui exige vraiment une règle Spark, correcte sur Spark
et refusée avant lecture sur une liaison SQL ; (5) le même projet sous deux fournisseurs sans
toucher ni au YAML ni au notebook, catalogue et namespace variés pour faire échouer un FQN codé
en dur ; (6) reprendre un projet existant qui contient du SQL d'auteur et des instructions
humaines. Données synthétiques, deux jeux par tâche dont un réservé au correcteur. Figer le
commit A, les empreintes des données, les versions des clients, les identifiants de modèles et
les budgets, puis **jouer la condition A** sur la bibliothèque et la documentation actuelles.

**Tests.** `test_grader_rejects_correct_rows_from_raw_sql`,
`test_grader_rejects_hardcoded_output`, `test_grader_accepts_expected_refusal`.

**Terminé quand** les oracles et les seuils sont figés et les essais A archivés. Un agent
indisponible laisse la mesure ouverte, sans bloquer 50.1.

#### 50.1 — Réparer le premier parcours public (S, 2 à 4 h) · livrable seul

**Fichiers.** `README.md`, `docs/{getting_started,core}.md`,
`examples/01_first_pipeline/{README.md,run.py}`, `AGENTS.md`, `CLAUDE.md` (là où l'exemple
fautif est recopié), `tests/test_examples.py`.

**Spécification.** Montrer `setup_notebook`, le chemin du YAML, `run_from_yaml(...,
target_layer=...)` et son `run_id` ; laisser au moteur la fusion des paramètres. Dans l'exemple
suivant, une règle de projection rend `dict[str, Column]`. Les trois documents d'entrée donnent
le même contrat de retour. **Aucun comportement de la bibliothèque ne change.**

**Tests.** `test_readme_quickstart_executes_as_shown`,
`test_quickstart_returns_run_id_and_four_expected_rows`, plus
`test_example_prints_what_its_readme_promises` existant.

**Terminé quand** le fragment publié s'exécute tel quel avec les données et les prérequis
indiqués. Ce commit donne à l'agent un exemple correct à copier ; la réduction mesurée de ses
erreurs relève de la campagne (50.11).

### Jalon J2 — Diagnostic avant migration, puis strict dans la bibliothèque

Aucun point de ce jalon ne dépend du Plan 49.

#### 50.2 ⚖ D4 — Centraliser la politique du langage (L, 8 à 12 h) · après 50.0

**Fichiers.** `src/skifer/core/{op_catalog,schema_loader,ir,sql_compiler,loaders}.py`,
`tests/test_{schema_loader,sql_compiler,loaders,materialized_view}.py`.

**Spécification.** Une politique commune au chargeur, au compilateur et au runtime, **activable
avant le basculement**. Elle contrôle, après substitution des paramètres, les opérations, les
branches `when` / `then` / `else`, les filtres, les groupes, `having`, les partiels et les
options transmises à un interpréteur. Elle réutilise `requires_raw_sql`, les formes
normalisées, `LocalizedIssue` et la grammaire de types ; `cast`, littéraux et identifiants sont
préservés. Remplacements livrés ici : le filtre déclaratif du loader **avant l'explosion** et
le `schedule:` structuré, entièrement validé, rendu et haché sous forme canonique. Un fragment
libre reçoit `authoring.raw_sql` avec fichier, chemin et remède. Le défaut ne bascule pas ici.

**Tests.** `test_nested_then_expr_reports_partial_path`,
`test_having_sql_refused_but_typed_filter_allowed`, `test_sql_words_in_literals_are_data`,
`test_loader_filter_runs_before_explode`,
`test_equivalent_schedule_preserves_definition_hash`.

**Terminé quand** un fichier, un dictionnaire et un IR construit à la main reçoivent le même
verdict sur leurs éléments exécutables, avant tout effet métier. Ni `preflight` (49.5) ni le
JSON Schema ne dupliquent cette politique : ils l'appellent.

#### 50.3 ⚖ D5 — Compter les violations sur la sortie (M, 6 à 9 h) · après 50.2

**Fichiers.** `src/skifer/core/{schema_loader,json_schema}.py`,
`src/skifer/observability/{contracts,checks,monitor,quarantine}.py`,
`schemas/skifer-pipeline.schema.json`, `docs/observability.md`,
`tests/test_{contracts,observability,certified_publication,json_schema}.py`.

**Spécification.** Le contrat du §5.1 : prédicat non vide, conditions en ET, les trois formes
de `filter:`, nom unique, sévérité valide, borne entière inclusive ≥ 0. Refus localisé de `sql`
combiné à `violations`, d'une clé inconnue, d'une colonne absente d'une projection connue. Sur
Spark, le même prédicat compte et marque, sur la sortie ou le staging. Un scalaire absent,
multiple ou mal formé donne `ERROR`. Un ancien `expect: 3` exige une migration manuelle. Les
entrées Python (`ContractExtractor`, `DataMonitor.check_table`, `CustomSqlCheck.evaluate`)
n'acceptent l'ancien objet qu'en compatibilité explicite. Le JSON Schema publié couvre les
blocs d'observabilité documentés. Une publication incapable d'appliquer le check le **nomme
avant écriture** — y compris quand aucun monitor n'est fourni.

**Tests.** `test_negative_amount_all_filter_forms`, `test_empty_null_and_inclusive_threshold`,
`test_quarantine_marks_same_rows_as_count`, `test_malformed_scalar_is_error`,
`test_custom_sql_python_api_requires_opt_in`, `test_editor_schema_accepts_observability`.

**Terminé quand** `[-1, 0, NULL]` donne un écart, que le cas certifié marque la bonne ligne et
que les formes d'observabilité documentées passent la recette du schéma publié. Garantie
livrée : Spark. Le point 49.9 réutilisera la chaîne de rendu et de lecture scalaire, sans
élargir son pilote.

#### 50.4 ⚖ D3 — Mesurer puis contrôler les règles et loaders du projet (L, 8 à 12 h) · après 50.2

**Fichiers.** `src/skifer/core/{rule_analyzer,registry,interpreter,rule_executor}.py`,
`src/skifer/services/rules.py`, fixtures de règles,
`tests/test_{rule_analyzer,registry,rule_executor,services_rules}.py`.

**Spécification.** *Mesure d'abord* : recenser décorateurs, enregistrements par appel, fixtures
en chaînes, fermetures, lambdas et fonctions auxiliaires dans `examples/`, `tests/` et
`demo_sts/rules` ; publier par corpus les trois effectifs, le dénominateur et les motifs, en
séparant les cas volontairement invalides. *Puis* une analyse statique qui rend trois verdicts
— conforme, `rule.raw_sql`, `rule.unverifiable` — avec cause et emplacement, **sans importer le
projet** au lint (ne pas réutiliser le `scan()` qui exécute le module). Elle résout alias et
fonctions auxiliaires inspectables, accepte les opérations `Column` démontrables, distingue
`df.filter(Column)` de `df.filter(texte)`. En strict, une règle sélectionnée invérifiable est
refusée avant toute lecture, partiels compris. Ce contrôle porte sur le Python d'un projet de
confiance ; il reste séparé des avertissements d'optimisation existants.

**Tests.** `test_imported_helper_with_alias`, `test_filter_column_vs_text`,
`test_generated_closure_has_explained_verdict`,
`test_selected_uninspectable_rule_refused_before_read`.

**Terminé quand** le taux est publié **avant de figer le périmètre du refus**, et que le lint,
l'exécution fusionnée et l'exécution séquentielle rendent le même verdict.

#### 50.5 — Corriger les producteurs de pipelines et de règles (M, 5 à 8 h) · après 50.2, 50.4

**Fichiers.** `src/skifer/analyzer/{mapper,emitter,roundtrip}.py`,
`src/skifer/agentic/builder_agent.py`, `src/skifer/services/{project,rules}.py`,
`tests/test_{analyzer_mapper,analyzer_emitter,analyzer_roundtrip,builder_agent}.py`.

**Spécification.** L'analyse du SQL historique reste un outil de migration. Une expression
sans traduction fidèle donne un résidu `needs_curation` localisé, la colonne attendue restant
dans le rapport : ni pipeline incomplet publié comme exécutable, ni règle active en `F.expr`.
Tout artefact est validé avant sauvegarde, builder interactif compris. La politique de l'oracle
de round-trip est passée séparément des `params` YAML. Les restrictions propres aux candidats
sont conservées.

**Tests.** `test_unmapped_projection_requires_curation`,
`test_emitter_has_no_active_sql_stub`, `test_builder_checks_policy_before_save`,
`test_candidate_policy_cannot_be_relaxed`.

**Terminé quand** chaque sortie annoncée « prête » passe la politique stricte et que chaque
traduction incomplète dit le travail restant.

#### 50.6 ⚖ D6 — `skifer lint`, livré avant la rupture (M, 6 à 9 h) · après 50.2 – 50.4

**Fichiers.** `src/skifer/cli.py`, `src/skifer/project_lint.py` (nouveau),
`packaging/skifer/pyproject.toml`, `tests/test_{cli,project_lint}.py`.

**Spécification.** `skifer lint [ROOT] [--json]` inspecte pipelines, partiels (résolus depuis
leur fichier), règles, scripts et cellules de code, exports `# MAGIC` compris. Il ignore les
sorties de notebook et le Markdown, et distingue le SQL sémantique admis du SQL de pipeline.
Chaque diagnostic porte code, sévérité, fichier, chemin YAML ou cellule et ligne, et remède ;
le SQL d'auteur et la dépendance de portabilité ont des codes distincts. Sorties : `0`
contrôles satisfaits, `1` écarts, `2` invocation ou configuration inexploitable. Les
vérifications qui exigent une destination sont signalées comme telles. Un `.env` suivi par
git, ou un `SKIFER_PROVIDER` posé dans un fichier commité, est un écart. `validate` reste l'outil
des fichiers isolés ; le verdict propre à une cible appartient à `capabilities` (49.5).

**Tests.** `test_lint_from_nested_scripts_layout`, `test_sql_magic_has_cell_location`,
`test_lint_never_imports_project`, `test_legacy_project_gets_strict_inventory`,
`test_semantic_sql_ignored_only_in_semantic_document`, `test_tracked_dotenv_is_reported`.

**Terminé quand** la CI et l'auteur obtiennent les mêmes écarts sans Spark, sans connexion,
sans LLM — sur un projet encore exécuté en mode historique.

#### 50.7 ⚖ D2 — Basculer la bibliothèque en strict par défaut (L, 8 à 12 h) · après 50.2 – 50.6

**Fichiers.**
`src/skifer/core/{config,core,patterns,interpreter,spark_backend,pipeline,sql_compiler,schema_loader}.py`,
les entrées publiques du monitor et des checks, `examples/26_portable_sql/`, `CHANGELOG.md`,
`tests/test_{core,pipeline,spark_backend,sql_compiler}.py`.

**Spécification.** Absent ou `false` : strict. Seul `allow_raw_sql: true`, booléen, dans
l'environnement de l'opérateur — ou le mot-clé explicite d'une fonction pure — ouvre la
compatibilité historique, avec un avertissement par run concerné. Un `params`, une requête ou
un appel enfant ne peut pas élargir la politique. Les objets préchargés, les IR, les règles
sélectionnées, split, union, MV et appels directs au monitor sont revalidés **avant** lecture,
clone, namespace, staging ou écriture. Une dérogation ne confère aucune capacité à une cible.
Les tests de compatibilité demandent explicitement l'ancien mode. La note de rupture donne le
diagnostic, la commande d'inventaire (`skifer lint`) et les migrations.

**Tests.** `test_default_strict_across_public_entries`, `test_params_cannot_enable_raw_sql`,
`test_legacy_child_rechecked`, `test_custom_sql_direct_call_requires_opt_in`,
`test_refusal_has_zero_backend_effects`.

**Terminé quand** les wheels seuls ont le défaut strict et que le mode historique reste testé.

### Jalon J2 bis — Suites arbitrées le 7 décembre 2026

Issues de la mesure : la divergence des formes de filtre sur colonne texte a été **mesurée** en
50.3 (compacte `v < '10'` → 2 lignes, fiche `v < 10` → 3, sur `'9','10','-1','+1'`) ; la campagne A
(50.0) a montré les agents recourant à `expr:` faute d'arithmétique et de littéral booléen
(`then:expr:true`, `expr:coalesce(amount < 0, false)`, `amount * 1.2`).

#### 50.12 ⚖ D8 — Un filtre donne le même résultat quelle que soit sa forme (M, 4 à 6 h) · après 50.7

**Spécification.** Les trois formes d'un même filtre (chaîne, fiche, mapping) produisent le même
prédicat et le même résultat, sur le SQL compilé (tous dialectes) et sur le chemin Spark DataFrame,
dans `filter`, `filter_groups`, `where`, `where_groups`, `having`, les conditions `when`, le filtre
déclaratif du loader et `custom_checks[].violations`. La valeur est comparée dans le type de la
colonne (D8). Le hash de définition des MV concernées change une fois : c'est documenté.

**Tests.** `test_filter_forms_agree_on_text_column`, `test_filter_forms_agree_on_numeric_column`,
`test_filter_forms_agree_across_dialects` (parité exécutée sur Spark et DuckDB),
`test_dataframe_and_sql_paths_agree`.

#### 50.13 ⚖ D9, D10 — Arithmétique `calc:` et littéral `bool:` (M, 6 à 9 h) · après 50.12

**Spécification.** `calc:` (D9) et `bool:` (D10) entrent dans le catalogue (`op_catalog.py`), le
compilateur SQL, le backend Spark, l'IR, le JSON Schema, la politique d'auteur (ce ne sont pas du
SQL d'auteur), le lint, l'analyseur de SQL historique (qui traduit désormais l'arithmétique simple
au lieu de la laisser en `needs_curation`) et la doc. Refus localisés d'une expression hors
grammaire (fonction, chaîne, opérateur inconnu, identifiant non conforme).

**Tests.** `test_calc_grammar_is_closed`, `test_calc_matches_on_spark_and_sql`,
`test_bool_literal_is_boolean`, `test_analyzer_translates_simple_arithmetic`.

**Condition B (50.11), arbitré le 7 décembre 2026** : l'installation évaluée inclut
`skifer-duckdb`, pour que le cas 04 soit notable sur sa liaison SQL.

### Jalon J3 — Le même notebook écrit et montre son résultat sur deux liaisons

#### 50.8 ⚖ D1 — `open_project()`, `run_from_yaml()` et `preview()` (L, 8 à 12 h) · après 50.7, 49.5, 49.7 amendé

**Fichiers.** `src/skifer/project_session.py` (nouveau, wheel `skifer`),
`src/skifer/{__init__,utils}.py`, `src/skifer/services/binding.py` (49.7),
`packaging/skifer/pyproject.toml`, `tests/test_project_session.py` (nouveau),
`tests/test_packaging.py`.

**Spécification.** Le contrat du §5.2. `with open_project(root=None, provider=None) as
project`. Le fournisseur se résout dans cet ordre : argument `provider=`, variable
`SKIFER_PROVIDER` du processus, `SKIFER_PROVIDER` du `.env` de la racine ; sans bloc
`providers:`, le fournisseur implicite historique. Avec un bloc `providers:` et aucun choix,
la session échoue en nommant la variable attendue — elle ne devine pas. Le `.env` est lu sans
le moteur Spark ; aucune valeur d'un fichier commité ne peut tenir lieu de `SKIFER_PROVIDER`.
L'étape se détecte ensuite dans le seul fournisseur choisi.
`run_from_yaml(path, target_layer, target_table_name=None, params=None, *,
accepted_conditions=())` rend `run_id` et `target_fqn` effectifs ; l'ancienne méthode du moteur
garde son retour. `preview(layer, table, limit=20)` rend des dictionnaires, borne validée avant
exécution et plafond documenté, sur la même destination. Refus : une règle sur une liaison SQL
avant l'import, une lecture indisponible avant la requête, une publication certifiée
indisponible avant le staging — jamais de repli sur une publication simple. À la fermeture, la
session ne libère que ce qu'elle possède.

**Tests.** `test_identical_notebook_spark_duckdb`,
`test_preview_reads_sandbox_target_with_limit`, `test_preview_refuses_missing_rows_contract`,
`test_sql_binding_refuses_rule_before_import`, `test_explicit_provider_triggers_no_probe`,
`test_provider_read_from_uncommitted_dotenv`, `test_process_env_wins_over_dotenv`,
`test_unknown_provider_fails_before_connection`, `test_missing_provider_names_the_variable`,
`test_legacy_config_without_providers_still_runs`,
`test_close_preserves_borrowed_connection`, `test_setup_notebook_legacy_signature`.

**Terminé quand** deux installations sur wheels exécutent le même notebook et le même YAML,
retrouvent les lignes attendues et ferment la session. Les preuves sur warehouse Databricks et
sur Fabric restent attachées à 49.6 et au Plan 48.

### Jalon J4 — Le kit installé et son efficacité observée

#### 50.9 ⚖ D6 — `skifer guide` et `skifer init` (M, 6 à 10 h) · après 50.6, 50.8

**Fichiers.** `src/skifer/cli.py`, `src/skifer/project_init.py` et `src/skifer/authoring/`
(nouveaux), `packaging/skifer/pyproject.toml`, `scripts/check_wheels.py`,
`tests/test_packaging.py`, `tests/test_project_init.py` (nouveau).

**Spécification.** `skifer guide` imprime le guide du wheel installé, avec sa version, depuis
un répertoire vide, hors connexion. `skifer init [DIR]` pose le guide, la configuration, un
pipeline strict, son notebook, les données ou la préparation reproductible de la table source,
la commande de lint, un `.env.template` (noms de variables, dont `SKIFER_PROVIDER`, sans valeur),
l'entrée `.env` du `.gitignore`, et **un même bloc court** entre marqueurs dans `AGENTS.md` et
`CLAUDE.md` :
commande de départ, ordre « YAML → règle Spark si nécessaire → refus si la portabilité est
demandée », commandes de vérification. Le JSON Schema est associé aux seuls fichiers de
pipeline. `init --update` préserve les instructions humaines, l'arborescence et les
associations de l'éditeur ; une ressource gérée modifiée ou des marqueurs incohérents donnent
le chemin du conflit **avant toute écriture**. Les ressources non Python sont vérifiées dans le
wheel construit : le contrôle d'appartenance ne regarde aujourd'hui que les `.py`.

**Tests.** `test_guide_from_empty_directory_installed_wheel`, `test_init_is_idempotent`,
`test_init_never_writes_a_dotenv_and_ignores_it`,
`test_update_preserves_human_text`, `test_conflict_writes_nothing`.

**Terminé quand** `guide`, `init` et `lint` fonctionnent hors ligne avec le wheel `skifer`
installé hors checkout.

#### 50.10 — Faire du kit le premier parcours public (M, 6 à 9 h) · après 50.9

**Fichiers.** `README.md`,
`docs/{getting_started,core,rules,observability,yaml_spec,sandbox_project_bootstrap}.md`,
`examples/01_first_pipeline/`, `examples/26_portable_sql/`, `tests/test_examples.py`.

**Spécification.** Le lecteur initialise, modifie le YAML, exécute et voit des lignes. Le guide
montre ensuite les règles Spark, le bootstrap historique et la migration d'un check SQL, d'un
loader et d'un schedule. La même table logique de départ est fournie aux deux liaisons :
l'exemple 01 actuel part d'un CSV et emploie une déduplication et `round`, donc sa réussite
locale ne qualifie pas ce pipeline sur DuckDB.

**Tests.** `test_generated_notebook_from_project_subdirectory`,
`test_readme_uses_installed_example`, `test_example_prints_what_its_readme_promises`.

**Terminé quand** les fragments du README, le projet généré et les sorties annoncées passent
ensemble, avec `mkdocs build --strict`.

#### 50.11 ⚖ D7 — Rejouer Claude Code, Codex et le parcours humain (M, 4 à 8 h) · après 50.10

**Fichiers.** `scripts/evaluate_authoring.py`, `tests/authoring_cases/`,
`docs/roadmap/50_authoring_evaluation.md`.

**Spécification.** Condition A (50.0) contre condition B (wheels du Plan 50, projet
initialisé). Sur les tâches 1 et 3, un témoin « mêmes wheels, sans blocs générés » mesure
l'apport du projet initialisé et de ses instructions ; l'usage spontané de `skifer guide` y est
consigné. Trois répétitions × six tâches × deux agents : 36 essais par condition complète.
Sessions et répertoires neufs, même budget, ordre contrebalancé, aucun correctif humain en
cours d'essai. Les oracles vérifient valeurs, noms, `NULL`, doublons, absence de SQL d'auteur,
identité du notebook et du YAML entre fournisseurs, conservation du texte humain et absence
d'effet sur refus. Un refus de capacité attendu est une réussite ; un lint vert ou une
explication convaincante ne valent pas une sortie correcte. Deux développeurs qui n'ont pas
écrit le kit réalisent les tâches 1 et 3.

**Tests.** `test_grader_rejects_hidden_data_mismatch`, `test_grader_rejects_silent_fallback`,
`test_grader_checks_identical_notebook`.

**Terminé quand** le rapport donne les comptes bruts par tâche et par agent, les résultats
humains et les écarts. Une campagne non exécutée laisse J4 ouvert.

### Jalon J4 bis — Suites de la campagne B, arbitrées le 10 décembre 2026

La campagne B ([lecture](50_authoring_evaluation.md)) attribue une partie des échecs restants
au kit lui-même. Trois points, décidés par Julien avant de passer au jalon M3 du Plan 49. Ils
ne modifient ni le corpus, ni le préambule, ni le correcteur : une nouvelle campagne n'est pas
prévue par ces points.

#### 50.14 — Un projet généré s'exécute depuis une copie propre (S, 3 à 5 h) · après 50.9

**Constat.** Des projets livrés en B dépendent d'une base DuckDB préparée à part : sur une
copie propre, l'exécution échoue. Le projet de départ sépare préparation et exécution, ce qui
y pousse.

**Spécification.** La fabrique de chaque fournisseur du projet de départ prépare la table
source **à l'ouverture de la liaison**, si elle manque, à partir du fichier de données du
projet et sans SQL d'auteur (YAML déclaratif sur Spark, API relationnelle sur DuckDB). La
préparation est idempotente. Le notebook garde exactement la forme du §5.2.

**Tests.** `test_generated_project_runs_from_a_clean_copy` (Spark et DuckDB : copie du projet
sans `.skifer/`, notebook exécuté, lignes attendues), idempotence, aucune chaîne SQL dans les
fichiers générés.

#### 50.15 — Un fournisseur attendu ne disparaît pas en silence (S, 2 à 4 h) · après 50.9

**Constat.** Des agents ont retiré du `config.yaml` le fournisseur `spark` posé par
`skifer init`, alors que l'exécution le sélectionne : `Unknown provider key`.

**Spécification.** `skifer lint` signale (avertissement) un fournisseur enregistré par
`skifer init` dans son manifeste et absent du `config.yaml`. L'erreur « fournisseur inconnu »
d'`open_project` nomme les fournisseurs déclarés, sans valeur secrète.

**Tests.** `test_lint_warns_when_an_initialised_provider_is_removed`,
`test_unknown_provider_lists_declared_providers`.

#### 50.16 — Le lint voit le SQL d'auteur dans tout le code Python du projet (M, 4 à 7 h) · après 50.4, 50.6

**Constat.** Les violations critiques restantes en B sont du SQL d'auteur écrit dans les
fichiers Python du projet (`run.py`, modules d'aide), hors des règles enregistrées que
contrôle la politique statique de 50.4 : `skifer lint` ne les voit pas, l'agent ne l'apprend
qu'à la notation.

**Spécification.** `skifer lint` analyse tous les fichiers `.py` du projet (hors
environnements virtuels et répertoires ignorés) avec l'analyse statique existante : chaîne
littérale qui commence par une instruction SQL, `spark.sql`, `expr`/`selectExpr`, prédicat en
chaîne passé à `filter`/`where`. Erreur sous la politique stricte, avertissement en mode
historique. Les docstrings et la prose ne déclenchent rien. Aucun import ni exécution du code
du projet.

**Tests.** `test_lint_flags_author_sql_in_project_python`,
`test_lint_ignores_docstrings_and_prose`, refus sans import (espion).

## 9. Ordre, estimation, articulation avec le Plan 49

```text
J1   50.0 ─▶ 50.1                                              (rien avant)
J2   50.0 ─▶ 50.2 ─┬─▶ 50.3 ─┐
                   └─▶ 50.4 ─┼─▶ 50.5 ─▶ 50.6 ─▶ 50.7         (aucun point du Plan 49)
J3   50.7 + 49.5 + 49.7 amendé ─▶ 50.8
J4   50.6 + 50.8 ─▶ 50.9 ─▶ 50.10 ─▶ 50.11
```

| Jalon | Points | Estimation | Dépend de |
|---|---|---|---|
| **J1** — premier exemple juste, référence mesurée | 50.0, 50.1 | 6 à 11 h | D7 pour les seuils |
| **J2** — lint, puis strict par défaut | 50.2 – 50.7 | 41 à 62 h | D2 – D6 |
| **J3** — le même notebook sur deux liaisons | 50.8 | 8 à 12 h | D1 ; 49.4, 49.5, 49.7 |
| **J4** — kit et mesure | 50.9 – 50.11 | 16 à 27 h | D6, D7 |
| **Total** | 12 points | **71 à 112 h** | |

Ordres de grandeur, hors relecture, décision et coût des campagnes d'agents (non chiffré).

**Ordre fusionné des deux plans.**

| Ordre | Travail |
|---|---|
| Dès maintenant | 50.0 fige la condition A ; 50.1 est livrable seul ; puis 50.2 – 50.7. |
| Socle du Plan 49 | 49.0 – 49.2, puis 49.3 ; 49.4 et 49.5 ensuite. **49.5 appelle la politique de 50.2** et lui ajoute le verdict de capacité, les conditions acceptées par appel et les vérifications qui exigent une destination. |
| Premier notebook portable | 49.4 + 49.5 → **49.7 amendé** → 50.8. 49.7 passe en priorité dès que ses prérequis sont prêts ; 49.6 avance en parallèle. |
| Observabilité portable | 49.9 réutilise la chaîne de rendu et de lecture scalaire de 50.3 ; son pilote reste `NullCheck` + `VolumeCheck`. Le check de violations reste refusé hors Spark jusqu'à sa propre qualification. |
| Kit et clôture | 50.9 → 50.10 → 50.11 ; les pages de qualification se synchronisent en 49.12. |

**Amendement au point 49.7** — appliqué au document du Plan 49 le 5 décembre 2026, ce plan
étant arbitré. Titre : « Une liaison de démarrage partagée par l'API, l'exécution et les notebooks ».

> La construction de la liaison est appelable depuis Python hors processus HTTP, à partir de la
> configuration de démarrage approuvée par l'opérateur. Le fournisseur sélectionné
> (`SKIFER_PROVIDER`, clé du bloc `providers:`) désigne la fabrique et ses options. Une sélection explicite est validée avant toute sonde de catalogue
> ou initialisation de Spark. Une requête, son `config_path`, les paramètres du pipeline et le
> YAML métier ne peuvent pas désigner une fabrique. La configuration Spark historique reste
> prise en charge.
>
> La liaison fournit à ses consommateurs le connecteur, le registre, le runtime Spark éventuel,
> la résolution de destination et l'accès aux contrats d'exécution et de lecture bornée
> disponibles. Elle distingue ressources possédées et empruntées. Une liaison fermée ou
> remplacée refuse toute nouvelle opération. `open_project()`, `run_from_yaml()` et `preview()`
> sont la façade d'auteur livrée en 50.8.
>
> Ajouter à la recette : un appel hors HTTP sans `skifer-engine`, une sélection explicite sans
> sonde, un refus de fabrique choisie par requête, et la conservation d'une connexion
> empruntée après fermeture.

Cet amendement étend les consommateurs de la fabrique et son contrat de durée de vie ; la
décision D5 du Plan 49 (autorité de l'opérateur) reste applicable.

## 10. Hors périmètre

- Toute cible nouvelle ; le champ `sql:` des modèles sémantiques ; les règles Python hors Spark.
- Une skill propre à un client, un `skifer doctor`, une variable `SKIFER_ENV` pour forcer
  l'étape, le OU dans le check de violations.
- La réduction de la surface publique de `SkiferEngine` : le chemin doré est ajouté et
  documenté, l'existant n'est pas retiré.
- La migration des projets consommateurs (`demo_sts`, `skifer-demo`) : ils servent de cas de
  compatibilité.

## 11. Risques

| Risque | Effet | Mitigation |
|---|---|---|
| Le strict par défaut casse des projets existants | Refus au premier run après mise à jour | Lint livré avant la rupture (50.6) ; dérogation explicite par environnement (D2) ; message qui donne emplacement et remède |
| Le contrôle statique refuse des règles légitimes | Règles bloquées | Taux mesuré et publié avant de figer le périmètre (50.4) ; verdict « invérifiable » distinct de la violation |
| Deux validateurs qui divergent (politique, `preflight`, JSON Schema) | Verdicts contradictoires | Une seule politique dans le cœur (50.2), appelée par les autres |
| Le check compact ne compte pas comme l'ancien SQL | Certification fausse | Parité exécutée sur les trois syntaxes, colonnes numérique et texte (50.3) |
| Un refus arrive après un effet | Namespace ou clone créé pour un pipeline refusé | Tests à espion sur partiel, union, namespace et monitor direct (50.7) |
| La campagne d'agents n'est pas reproductible | Chiffres non comparables | Protocole, versions, budgets et seuils figés avant la mesure (50.0) ; comptes bruts publiés |
| Le kit dérive de la bibliothèque | Guide faux | Guide et ressources dans le wheel, exemples exécutés, `init --update` idempotent |

## 12. Constats lus, non exécutés — à rejouer en premier

| Constat | État | Point |
|---|---|---|
| Une règle légitime sera rarement invérifiable | **Hypothèse la plus fragile** : les 37 décorateurs ne donnent pas ce taux | 50.4 |
| Le check compact rend le même résultat que l'ancien `COUNT(*)` | Parsing et SQL rendu vérifiés ; résultat non exécuté | 50.3 |
| Tous les refus stricts précèdent les effets | Lecture ; partiels développés avant le drapeau, schéma créé avant le refus | 50.7 |
| Le premier notebook est identique sur deux liaisons | Proposition d'API, aucune exécution | 50.8 |
| Corriger le premier exemple change les habitudes des agents | Non mesuré : c'est l'objet de la campagne | 50.11 |
| La règle du quick start viole le contrat `projection` ; `run_from_yaml` rend le `run_id` | Lecture, les deux membres du binôme | 50.1 |
| Le `scan()` de `services/rules.py` exécute le module | Lecture, Astra | 50.4 |
| Le JSON Schema publié rejette `observability:` ; la grammaire des filtres a trois formes | **Exécuté**, les deux membres | 50.3 |

Page mémoire de la phase : `skifer/plan/plan50-authoring-kit`. Leçons transverses appliquées :
`lesson/plan/un-exemple-abrege-devient-la-reference-sil-nest-pas-qualifie` (extraits marqués),
`lesson/mesure/mesurer-avec-lartefact-livre` (campagne sur wheels installés),
`lesson/test/vert-par-slice-nest-pas-atteignable` (jalons fermés par un parcours de bout en bout).

## 13. Suivi et reprise

| Point | État |
|---|---|
| Décisions D1 – D7 | Arbitrées les 4 et 5 décembre 2026 ; D1 = `SKIFER_PROVIDER` non commité + bloc `providers:` (§6.1) |
| Amendement de 49.7 | Appliqué au document du Plan 49 |
| 50.0 – 50.7 | Livrés (PR #72 et #73) ; condition A jouée et consignée dans `50_authoring_evaluation.md` |
| 50.12 – 50.13 | Arbitrés le 7 décembre 2026 (D8 – D10) ; en cours |
| 50.8 – 50.10 | Façade d’auteur, projet de départ et quick start implémentés |
| 50.11 | Campagne B jouée ([résultats et lecture](50_authoring_evaluation.md)). Parcours humain non réalisé. Seuils D7 non atteints. |
| 50.14 – 50.16 | Arbitrés le 10 décembre 2026 (suites de la campagne B) ; à faire avant le jalon M3 du Plan 49 |

**Reprise par les agents de la chaîne.** Premier point : **50.1** (documentation et test, aucun
comportement de bibliothèque modifié), puis 50.0 ; ensuite 50.2 – 50.7 et, sans dépendance
croisée, les correctifs 49.0 – 49.2 du Plan 49. Pages mémoire : `skifer/plan/plan50-authoring-kit`
et `skifer/plan/plan49-platform-agnostic`. Le premier acte de chaque brief est de rejouer le
constat qu'il corrige (§12).
