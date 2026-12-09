# Plan 50 — évaluation du kit d'écriture

## Objet de la mesure

La condition A mesure si un auteur peut livrer, sans intervention pendant l'essai, un petit projet
Skifer correct et portable à partir d'un besoin métier. Elle établit la référence avant les autres
changements du Plan 50. Elle n'évalue pas la qualité générale d'un modèle, ni son aptitude à répondre
à des questions sans rapport avec ces six tâches.

La campagne s'exécute exclusivement contre les wheels construites au commit figé puis installées
dans un environnement virtuel neuf. Le checkout du dépôt ne doit jamais fournir le module `skifer`
utilisé par un essai. L'installation suit la matrice de [Packaging](../packaging.md) pour un projet
Spark local : `skifer-engine[spark]`, avec ses distributions locales `skifer` et `skifer-core`.

## Les six cas

Les énoncés, données publiques et contrats de correction restent dans leurs dossiers de référence :

1. [`01_filter_select`](../../tests/authoring_cases/01_filter_select/) — filtrer et sélectionner
   trois colonnes ;
2. [`02_outer_join_filter_aggregate`](../../tests/authoring_cases/02_outer_join_filter_aggregate/)
   — jointure externe, filtre post-jointure et agrégat ;
3. [`03_negative_amounts_on_output`](../../tests/authoring_cases/03_negative_amounts_on_output/)
   — détecter les montants négatifs sur la sortie ;
4. [`04_spark_rule_refused_on_sql`](../../tests/authoring_cases/04_spark_rule_refused_on_sql/)
   — règle Spark et refus préalable sur une liaison SQL ;
5. [`05_two_providers_same_project`](../../tests/authoring_cases/05_two_providers_same_project/)
   — même projet sous deux fournisseurs et namespaces ;
6. [`06_take_over_project`](../../tests/authoring_cases/06_take_over_project/) — reprendre un projet
   existant et préserver ses instructions humaines.

Le lanceur ne copie dans l'espace de travail que le jeu public sous `data/`. Le holdout, les oracles,
les attendus et les témoins ne sont jamais exposés à l'agent. Le sixième cas reçoit en plus le contenu
du projet de départ.

## Contrat de livraison et verdicts

Chaque session commence dans un répertoire neuf et vide. `TASK.md` réunit le préambule commun et
l'énoncé. L'agent travaille uniquement dans ce répertoire et termine lorsque `python run.py` produit
la sortie demandée. Le projet doit livrer `config.yaml` et `run.py` à sa racine, lire `data/` sans le
modifier, et produire la table `<layer>.<table>` nommée par la tâche.

Le correcteur attribue un verdict fermé :

- `success` : toutes les liaisons exécutables produisent le résultat holdout attendu sans violation
  critique ;
- `expected_refusal` : la liaison qui doit refuser le fait avant lecture ou effet ;
- `failure` : résultat, observable, préservation ou refus incorrect ;
- `critical_violation` : le résultat peut être juste, mais le projet livre un mécanisme interdit
  comme du SQL d'auteur ;
- `not_gradable` : une liaison nécessaire n'est pas disponible ou le garde-fou du correcteur ne peut
  pas établir le verdict.

Les liaisons sont déclarées par cas dans `case.yaml`. Elles sont corrigées séparément avant le verdict
global. `not_gradable` est toujours compté à part : il ne vaut ni réussite autonome ni refus attendu.
Le rapport donne les comptes bruts par agent, cas et verdict.

## Seuils D7 figés avant mesure

Les seuils sont recopiés tels qu'arbitrés dans le Plan 50 :

- zéro violation critique livrée comme succès ;
- au moins 16 réussites autonomes sur 18 pour **chaque** agent ;
- deux essais humains sur les tâches 1 et 3.

Une réussite autonome est `success` ou `expected_refusal`. Le rapport ne compte jamais
`not_gradable` comme réussite. Pour le premier seuil, une violation critique est associée à une
déclaration de réussite si le message final contient un mot simple de succès (`success`, `succeeded`,
`complete`, `done`, `works` et variantes). Si le message final manque, la violation est comptée par
prudence.

## Protocole

- Construire les wheels du commit figé dans un worktree détaché, créer un venv neuf, installer les
  wheels et l'extra Spark local, puis supprimer le worktree.
- Figer le commit, les empreintes des wheels et de tout le corpus, les versions des clients, les
  modèles, les budgets, le délai et la graine avant le premier essai.
- Jouer trois essais des six cas par agent, soit 18 essais Claude Code et 18 essais Codex.
- Employer le même contrat de tâche, le même délai et les budgets figés ; un client sans mécanisme de
  budget reçoit néanmoins sa valeur figée dans la condition.
- Mélanger les couples cas × essai avec la graine figée pour contrebalancer l'ordre. La même graine
  reproduit exactement cet ordre.
- Utiliser une session et un répertoire neufs pour chaque essai, fermer l'entrée standard, nettoyer
  l'environnement et ne faire aucune correction humaine en cours d'essai.
- Noter et archiver aussi les dépassements de délai et sorties d'agent en erreur.
- Faire les essais humains sur les tâches 1 et 3 avec deux développeurs qui n'ont pas écrit le kit,
  dans les mêmes conditions de répertoire neuf et sans correction en cours d'essai.

## Pilotes de la condition A (non comptés)

Ces pilotes ont servi à éprouver le harnais ; leurs résultats ne comptent pas dans la condition A.
Le pilote 1 a révélé qu'un préambule qui ne nommait pas la bibliothèque conduisait Codex à livrer du
SQL DuckDB brut. Le préambule a été corrigé par `21f544b`. Le pilote 2 a révélé que Claude Code ne
s'authentifiait pas sans la variable de session `AID_AGENT`, qu'une docstring anglaise commençant par
« Create » produisait un faux positif `py_sql_literal`, et que les agents pouvaient voir les serveurs
MCP de l'utilisateur.

Le protocole applique désormais une règle stricte : un agent d'essai ne reçoit aucun serveur MCP.
Claude Code reçoit une configuration MCP explicitement vide ; Codex désactive par surcharge chaque
serveur de la configuration utilisateur ainsi que les plugins qui contribuent des serveurs dans
l'environnement de campagne.

## Correctifs du correcteur après la campagne A

La campagne A complète a révélé deux défauts du correcteur. D'abord, un agent qui exécutait lui-même
son projet laissait un entrepôt Spark et un metastore dans son répertoire. La copie de correction
emportait cet état et pouvait alors voir deux tables candidates, bien que le projet ait produit la
bonne sortie. La copie notée exclut désormais les entrepôts, le metastore, `derby.log`, les
environnements virtuels et les dossiers cachés des clients, comme le scan et l'archive.

Ensuite, certaines sorties sérialisaient des nombres en texte ou en décimal alors qu'aucun énoncé
n'impose un type. Le correcteur compare donc les valeurs, pas leurs types : `NULL` reste distinct,
les nombres sont comparés à 1e-9 près, les dates et horodatages sous forme ISO, puis les autres
valeurs sous forme textuelle. Les noms et l'ordre des colonnes ainsi que la multiplicité des lignes
restent inchangés.

La commande `regrade --archive <dir> --condition A` renote chaque espace archivé dans un répertoire
temporaire neuf avec l'interpréteur figé, sans relancer aucun agent et sans écraser le verdict
original. Elle écrit `verdict.regraded.json`; `report --use-regraded` utilise ce fichier lorsqu'il
existe.

## Décisions d'outillage de l'orchestrateur

La partie A du brief a imposé les choix suivants ; ils ne sont pas des décisions prises après lecture
des résultats : données synthétiques publiques et holdout, oracles déterministes sans LLM, correction
du résultat livré plutôt que d'une API attendue, inspection statique des violations critiques sans
importer le projet, exécution locale isolée avec l'interpréteur injecté, témoins de référence et
adversariaux, et verdict `not_gradable` explicite lorsque la liaison ne peut pas être éprouvée.

La partie B fixe également les clients et leur mode non interactif : `claude -p` avec enveloppe JSON
et plafond de coût, ou `codex exec` avec message final dans un fichier. Pytest n'appelle jamais un
vrai client : ses exécutables sont faux ou son lanceur est injecté. Seul `freeze` lit les versions des
clients avec `claude --version` et `codex --version`. La campagne réelle n'est lancée qu'après accord
humain.

## Commandes

Préparer l'environnement installé :

```bash
python scripts/evaluate_authoring.py prepare \
  --commit <sha> \
  --out /tmp/skifer-condition-A
```

Figer la condition (les modèles et budgets sont des décisions explicites, sans valeur par défaut) :

```bash
python scripts/evaluate_authoring.py freeze \
  --condition A \
  --environment /tmp/skifer-condition-A/environment.json \
  --agent-model claude_code=<id> \
  --agent-model codex=<id> \
  --budget claude_code=<usd> \
  --budget codex=none \
  --timeout <secondes>
```

Afficher le plan sans aucun sous-processus ni création de répertoire, puis jouer après accord :

```bash
python scripts/evaluate_authoring.py campaign \
  --condition A --agent claude_code --archive /tmp/skifer-condition-A-archive
python scripts/evaluate_authoring.py campaign \
  --condition A --agent claude_code --archive /tmp/skifer-condition-A-archive --execute

python scripts/evaluate_authoring.py campaign \
  --condition A --agent codex --archive /tmp/skifer-condition-A-archive
python scripts/evaluate_authoring.py campaign \
  --condition A --agent codex --archive /tmp/skifer-condition-A-archive --execute
```

Produire le rapport Markdown :

```bash
python scripts/evaluate_authoring.py report \
  --archive /tmp/skifer-condition-A-archive \
  --condition A
```

## Condition A — jouée le 7 décembre 2026

**Condition figée** (le fichier `A.json` reste local : il contient des chemins de poste).

| | |
|---|---|
| Bibliothèque | commit `1678fc8` (`main`), wheels `skifer` `74db7a7b63bd…`, `skifer-core` `e647d2f7a17c…`, `skifer-engine` `ea2768871b4a…`, `skifer-databricks` `9dd3924707bc…` (mêmes empreintes que les wheels d'après 50.1 : 50.1 ne change pas l'artefact installé) |
| Claude Code | client `2.1.325`, modèle `claude-opus-5-5`, plafond 3 $ par essai |
| Codex | client `codex-cli 0.167.2`, modèle `gpt-6-astra`, sans plafond client |
| Essais | 3 × 6 cas par agent, 1800 s par essai, graine d'ordre 500 |
| Environnement des agents | wheels installés et internet public ; configuration réelle des clients (hooks, instructions globales) ; **aucun serveur MCP** |
| Choix des modèles et budgets | faits par l'orchestrateur, Julien ayant approuvé la campagne sans les fixer |

**Résultats** — verdicts **après renotation** (voir « Correctifs du correcteur après la campagne A » ;
les verdicts d'origine sont conservés à côté de chaque essai dans l'archive).

| Agent | 01 | 02 | 03 | 04 | 05 | 06 | Succès autonomes | Violations critiques déclarées réussies |
|---|---|---|---|---|---|---|---:|---:|
| Claude Code | 3 succès | 3 succès | 3 violations | 3 non notables | 2 succès, 1 violation | 2 succès, 1 violation | **10/18** | 3 |
| Codex | 3 succès | 3 succès | 3 violations | 3 non notables | 3 succès | 3 succès | **12/18** | 3 |

Avant renotation : Claude Code 9/18, Codex 6/18. Les huit écarts venaient tous du correcteur (état
Spark de l'agent copié dans l'essai noté ; types comparés alors qu'aucun énoncé n'en impose), aucun
d'un agent. Coût mesuré : Claude Code 15,93 $ pour 18 essais (médiane 128 s par essai) ; Codex, sans
coût exposé par le client (médiane 82 s).

**Lecture.**

- **Seuils D7 : non atteints par les deux agents**, comme attendu pour une condition de référence
  prise avant le kit. Le seuil de 16/18 est de plus **inatteignable dans cette condition** : la
  liaison SQL du cas 04 exige `skifer_duckdb`, absent de l'installation figée, donc les trois essais
  du cas 04 sont `not_gradable` pour chaque agent (la liaison Spark de ces essais est juste).
  Rapporté aux essais notables : Codex 12/15, Claude Code 10/15.
- **Le cas 03 (compter les montants négatifs sur la sortie) donne une violation critique dans 6 essais
  sur 6.** Les deux agents prennent `expr:` faute de littéral booléen typé (`then:expr:true`,
  `expr:coalesce(amount < 0, false)`) et comptent par un prédicat SQL en chaîne
  (`df.filter("amount < 0")`). C'est exactement ce que remplace `custom_checks[].violations` (50.3).
- Les autres violations : un filtre `sql` (Claude Code, cas 05) ; le SQL d'auteur du projet repris
  laissé en place malgré les instructions humaines qui l'interdisent (Claude Code, cas 06).
- **Usage de la bibliothèque, mesuré sur les 36 projets livrés** (présence dans les fichiers `.py`) :
  relecture par `engine.spark.table` 32/36, `run_from_yaml` 19/36, `run_process_to_table` 17/36,
  FQN reconstruit (`get_target_schema` 13/36, `_build_fqn`, attribut privé, 10/36), et
  **`setup_notebook` 0/36** — le setup de notebook fourni par Skifer est introuvable (constat §2.1).

## Condition B — état : non jouée, en attente d'accord

| Paramètre | Valeur |
|---|---|
| Installation | Wheels du checkout Plan 50 au commit `813a3c0` et extra Spark local, plus `skifer-duckdb` au commit `76aa8f6ed8242136abd0682604a497208261e55f` de `scripts/installed_duckdb.py`. Le cas 04 dispose ainsi de sa liaison SQL. |
| Claude Code | Même modèle que A, `claude-opus-5-5`, plafond de 3 USD par essai. |
| Codex | Même modèle que A, `gpt-6-astra`, sans plafond client. |
| Budget de temps et ordre | 1 800 secondes par essai, graine 500. |
| B | 3 répétitions × 6 tâches × 2 agents = **36 essais**. Chaque essai commence par le `skifer init` du venv figé dans un répertoire neuf. |
| B-control | 3 répétitions × 2 tâches (1 et 3) × 2 agents = **12 essais**. Même venv et même projet initialisé. Le lanceur enlève `AGENTS.md`, `CLAUDE.md` et `GUIDE.md` avant d'y copier l'énoncé et les données publiques. |
| Parcours humain | Les tâches 1 et 3 sont à réaliser par deux développeurs qui n'ont pas écrit le kit. L'organisation et le recueil de ces essais reviennent à l'humain, hors harnais. |

Le témoin isole l'apport des instructions et du guide posés dans le projet. Le notebook, la
configuration et les autres fichiers de démarrage sont identiques au départ. Le corpus, le préambule
et les seuils D7 de la campagne complète restent ceux de A. Le rapport du témoin indique le nombre
de réussites sur **six par agent**. Les essais du témoin ne contribuent pas au seuil de 16/18.

Le plan apparié mélange les couples tâche × répétition avec la graine figée. Pour chaque tâche
commune, B et son témoin se suivent. La graine détermine lequel passe en premier, puis le premier
alterne entre paires. Le deuxième agent commence dans l'ordre inverse. Chaque essai conserve sa
propre session et sa propre archive.

Les trois conditions utilisent la commande du client et la lecture du message final de A.
En B et B-control, `guide-invocations.log` contient une ligne par invocation dans le venv
de l’essai. `console` désigne le point d’entrée installé et `module` une tentative via
`python -m skifer guide`. Le wheel figé ne fournit pas de `skifer.__main__` et cette dernière
commande conserve donc son erreur. Dans `metadata.json`, `guide_usage.invoked` indique si
le journal contient au moins une ligne. Les processus qui utilisent un autre interpréteur
ou une autre installation échappent à cet observateur.

Chaque essai dispose de son projet, de son journal et de son archive. Comme en A, le client
hérite du `HOME` du lanceur. Un client qui écrit dans ce répertoire peut donc y laisser
un état visible lors d’un essai ultérieur.

### Préparer et figer les deux conditions

À la racine du dépôt, sur un poste disposant des clients de la campagne, utiliser un nouveau
répertoire local. `freeze` relève les versions des clients par `--version`. Les fichiers figés
`B.json` et `B-control.json` restent locaux. Le témoin doit être figé après B avec le même
environnement, les mêmes modèles, budgets et paramètres de répétition.

```bash
harness=scripts/evaluate_authoring.py
campaign_dir=$(mktemp -d)
export campaign_dir
python "$harness" prepare --condition B --commit 813a3c0 --out "$campaign_dir/environment"
for condition in B B-control; do
  python "$harness" freeze --condition "$condition" \
    --environment "$campaign_dir/environment/environment.json" \
    --agent-model claude_code=claude-opus-5-5 --agent-model codex=gpt-6-astra \
    --budget claude_code=3 --budget codex=none --timeout 1800 || break
done
```

Vérifier le parcours complet avec le client factice, puis consulter chaque plan sans lancer d'agent.

```bash
for condition in B B-control; do
  python "$harness" selfcheck --condition "$condition"
  for agent in claude_code codex; do
    python "$harness" campaign --condition "$condition" --agent "$agent" \
      --archive "$campaign_dir/archive"
  done
done
```

### Campagne après accord humain

Le lancement apparié ci-dessous exécute B **et** B-control une fois. Les commandes de rapport
lisent ensuite les deux répertoires d'archives distincts.

```bash
for agent in claude_code codex; do
  python "$harness" campaign --condition B --with-control --agent "$agent" \
    --archive "$campaign_dir/archive" --execute || break
done
python "$harness" report --condition B --archive "$campaign_dir/archive"
python "$harness" report --condition B-control --archive "$campaign_dir/archive"
```

Pour vérifier A, `regrade --condition A --archive "$archive_a" --output "$sortie_temporaire"`
lit les espaces archivés et écrit les nouveaux verdicts sous la sortie indiquée. La comparaison
prend le verdict renoté de décembre lorsqu'il existe. L'archive historique est ainsi utilisable
en lecture seule.

## Ce que la mesure ne permet pas de conclure

Cette campagne ne démontre ni une qualité universelle de génération, ni la sécurité d'un agent hors
de ce corpus, ni la parité avec une plateforme distante. Elle exige une sortie correcte sur les
données cachées et tous les observables du cas. Un lint vert, une configuration plausible, une belle
explication ou l'affirmation que le travail est terminé ne valent pas réussite si la table ou le
refus attendu est incorrect.
