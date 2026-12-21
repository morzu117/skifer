# Plan 51 — Liaison Atlas ↔ Skifer : contrat d'export, sens protégé par le moteur, certification liée à la définition

| | |
|---|---|
| **Statut** | Proposé le 9 décembre 2026 ; **relu par le lab (PASS avec trois changements, intégrés)**. **Décisions D1 – D9 arbitrées par Julien le 9 décembre 2026 : recommandations retenues (§5).** Aucun code n'est écrit ; l'implémentation est reprise par une chaîne de développement séparée. |
| **Branche du plan** | `docs/plan51-atlas-liaison` (depuis `main` @ `1678fc8`) |
| **Dépôts touchés** | `skifer` (contrat, couche sémantique, certification), `skifer-atlas` (exporteur, mode construction, contrôle) |
| **Suite de** | [Plan 46](46_multi_platform_plan.md) (46.5 : recette Atlas et fixture reconstruite), [Plan 47](47_wheel_boundaries_plan.md), [ADR 0001](../adr/0001-sql-first-multi-platform.md), [intégration Atlas](../integrations/atlas/README.md). S'articule avec les Plans 49 et 50, encore sur leurs branches (`docs/plan49-platform-agnostic`, `docs/plan50-usage-kit`). |
| **Dépend de** | Plan 49 M3 (publication certifiée hors Spark) pour 51.15 hors Spark ; Plan 50 J2 (no-SQL strict) pour 51.13. Un corpus réel de KPI Atlas, fourni sur demande hors dépôt, pour 51.11. |
| **Élaboration** | Confrontation Claude × Codex en trois tours (propositions indépendantes, contre-revue vérifiée dans le code, arbitrages du propriétaire entre les tours), puis contre-relecture critique et retours d'expérience anonymisés (§2.2). |

## 1. Contexte

**Skifer** compile un pipeline YAML en SQL une seule fois, puis le rend dans le dialecte de la
cible ; il porte la couche sémantique et la certification. **Skifer Atlas** est une application de
bureau qui définit les KPI d'un groupe : un graphe à vocabulaire fermé, versionné dans Git,
relu par des validateurs, décliné par entité, et comparé en structure puis en chiffres.

Le chemin d'intégration est écrit depuis 46.5 : **graphe Atlas → vue SQL nommée → modèle
sémantique → publication certifiée**. Côté Atlas, rien ne produit encore ces fichiers. Ce plan
dit comment fermer ce chemin sans que le sens d'un KPI se perde en route, et sans doubler la
maintenance d'un propriétaire qui travaille seul avec des agents.

Le principe qui structure tout le plan : **un fichier valide ne doit pas pouvoir produire un
total faux en silence.** La confrontation a montré quatre façons d'y arriver aujourd'hui : un
périmètre traduit en droit de lecture, une somme prise pour une mesure sommable, un même
calendrier lu à deux grains, une certification qui ne voit pas ce qu'une vue cache.

## 2. Constats au 9 décembre 2026

### 2.1 Ce qui existe

| Constat | Source |
|---|---|
| Atlas épingle Skifer sur `v4.0.0` ; la fixture de skifer-atlas#270 tourne déjà sur `4.2.0`. | `skifer-atlas/core/pyproject.toml:67` |
| Atlas n'importe que `skifer.core.op_catalog` et `skifer.analyzer.frontends`. | Lu par un pair sur `skifer-atlas@c94f576`, non rejoué |
| Atlas a son propre compilateur multi-dialecte : Databricks, Snowflake, DuckDB, BigQuery ; pas Fabric. Skifer rend Databricks, DuckDB, Snowflake, Fabric ; pas BigQuery. | Plans 0037 (Atlas) et 48 (Skifer) |
| Le format sémantique `semantic-model/v1` est publié ; il ne fait que s'élargir, tout resserrement exige `v2`. | `schemas/skifer-semantic-model.schema.json`, [intégration Atlas](../integrations/atlas/README.md) §2 |
| `additivity` existe : `additive`, `semi_additive` avec `non_additive_dimensions`, `non_additive`. | `src/skifer/semantic/planner.py` |
| **Une métrique sans `additivity` est supposée `additive`.** | `planner.py:376` |
| **`non_additive` n'est refusé qu'à travers une jointure** : sur un seul modèle, rien n'empêche d'additionner des comptes distincts journaliers. | `planner.py:382`, confirmé par skifer-atlas#270 |
| `semi_additive` est appliqué à la requête : sans épinglage de la dimension, refus avant SQL. | `tests/test_atlas_contract.py` |
| Un calendrier versionné existe dans la couche sémantique : `key` (identifiant SQL), `version`, `periods: [{name, start, end}]`, fin incluse. Il résout des périodes nommées en bornes de filtre ; **rien ne convertit une date de ligne en période**. | `src/skifer/semantic/calendar.py` |
| La clé de calendrier d'Atlas (`fiscal-nordis`) n'est pas un identifiant SQL : le format du moteur la refuse. | `tests/fixtures/atlas/kpi/revenu-net.yaml`, `calendar.py` |
| La preuve d'exécution porte un `sql_hash`, pas la provenance de la définition Atlas. | `docs/semantic.md` |
| La fixture Atlas de 46.5 est **reconstruite** : elle attend un vrai graphe. | `tests/fixtures/atlas/README.md` |
| Une fixture de bout en bout réelle (vrai graphe, données synthétiques) a été fournie : moyenne de dernières valeurs par entité, compte distinct, valeurs justes et naïves, script qui échoue sur une valeur fausse. | skifer-atlas#270 |

### 2.2 Ce que des utilisateurs d'Atlas, et un système voisin, ont appris

Ces retours d'expérience sont anonymisés ; le détail n'est pas dans ce dépôt public. Ils ont deux
origines, distinguées ci-dessous : des utilisateurs d'Atlas, et un système voisin qui n'utilise
**pas** Atlas. Corrigé le 14 décembre 2026 après relecture externe.

**Chez un utilisateur d'Atlas**

- **Un corpus réel existe** : des définitions Atlas de KPI de production, tenues à parité avec le
  code qui les calcule ; Atlas n'y est pas le moteur d'exécution. Ce corpus, de grande taille et
  validé en CI, est le banc d'essai du gabarit du moteur (51.11), bien plus probant que les 4 KPI
  de démonstration. Il se mesure hors dépôt (§6). Deux biais à garder en lisant le tableau des
  causes de 51.11 : il surreprésente fenêtres, rangs et `CASE`, et ses étapes procédurales y
  arrivent comme tables sources.
- **« Dernière valeur par entité » est le cas difficile**, et plus largement **la ligne de rang k
  par entité dans un ordre déclaré** (première, dernière, avant-dernière…). Skifer ne sait pas la
  calculer ; `semi_additive` bloque le piège sans donner la bonne valeur. Une telle ligne exige
  aussi une **condition de complétude** (les données récentes peuvent rester partielles quelques
  jours) et une **règle « à date »** : sans elle, la valeur peut dépendre de l'heure à laquelle
  on la lit.
- **La version du moteur fait partie du sens.** Un résultat peut changer avec la version d'une
  bibliothèque d'exécution : tout changement de version relance la parité.
- **Des motifs spécifiés et testés sur fixture synthétique** (il n'en existe pas de catalogue en
  production), à reprendre plutôt qu'à réinventer :
  - un épinglage de chaque nœud sur le code qu'il reflète, qui échoue si ce code bouge ;
  - des harnais de parité ligne à ligne entre la définition et la production, avec des mutants
    qui doivent rendre la suite rouge ;
  - des fixtures témoins qui doivent échouer avec le code et le nœud exacts.
- **Un prototype d'intégration** a confirmé, sans être la source d'aucun chiffre de ce plan :
  - **D3.** Sans jointure, le planner sommait un compte distinct journalier sur le mois : une
    commande sur deux jours compte double. Le défaut est faible pour des commandes, qui
    s'étalent rarement sur plusieurs jours, mais il pèse beaucoup plus sur des comptes ou des
    utilisateurs distincts : ce n'est pas un cas rare (51.7).
  - **Le fuseau (51.5).** Sur une colonne de type date, le fuseau n'est qu'une étiquette. Sur un
    horodatage, Atlas refuse la conversion implicite sans nœud `to_date` ou `convert_timezone`,
    ce qui est le bon comportement. Le fuseau est donc une **exigence** sur chaque colonne de date
    qui joint un calendrier, et le moteur refuse au chargement.
  - Atlas n'a aucune cible Postgres : il peut y définir un KPI, pas l'exécuter.
  - Le périmètre (`scope`) ne change pas le grain de temps (§13).

**Dans un système voisin qui n'utilise pas Atlas**

- des versions immuables (identifiant, schéma, unités, couverture, digest), épinglées par le
  consommateur, jamais « latest » ;
- un grain et une clé déclarés par actif publié, clés en double refusées ;
- des montants groupés par devise : aucune conversion n'existe, un ratio indéfini n'est pas zéro,
  un mois manquant n'est pas zéro. Ce précédent soutient le **refus** de D5 (`combine_results`
  entre devises), pas une conversion déclarée ;
- une exécution à droits restreints : une lecture seule dont les lignes sont filtrées par une
  autorisation explicite, par demande, de courte durée et révocable, plutôt qu'une politique de
  lignes par lecteur. Elle ne couvre aujourd'hui aucune cible du périmètre de ce plan.

### 2.3 Ce qui reste à rejouer (lu, non exécuté)

Voir §16. Les affirmations de la confrontation qui n'ont pas été rejouées par le présent plan y
sont listées ; chaque brief commence par rejouer celle qu'il corrige.

## 3. Décisions du propriétaire (ne se rouvrent pas dans un brief)

1. **Atlas définit, il ne crée rien.** Aucune vue, aucune table, aucune écriture sur une
   plateforme ne part d'Atlas. Exécuter un SELECT pour comparer n'est pas créer.
2. **Le sens d'un KPI s'arbitre dans Atlas.** Le moteur valide et refuse ; il ne surcharge
   jamais le sens.
3. **Le calendrier fiscal se définit dans Atlas**, selon le marché local. Le moteur l'interprète
   (date civile → période fiscale) sans le définir.
4. **Le moteur est agnostique.** Mêmes YAML, rules et notebooks partout ; seul le provider change.
5. **Périmètre cible figé pour les deux projets : Databricks, Fabric, puis GCP.** GCP vient
   après les deux premiers.
6. **Un seul dépôt de projet Skifer** par client, déployé tel quel sur n'importe quel provider.
7. **L'emplacement de construction d'une sortie Groupe est propre à chaque client.**
8. **La certification garantit l'intégrité** : un certificat ne vaut que pour ce qu'il a vérifié,
   et expire dès que ce qu'il couvre change.

## 4. Architecture cible

```text
Dépôt Atlas (Git)                        Projet Skifer (un dépôt)                 Plateforme
─────────────────                        ────────────────────────                 ──────────
graphe KPI ──▶ atlas export ──▶ fichiers ──(épinglage d'un commit, PR relue)──▶ valider ──▶ fabriquer
               (déterministe)  + manifeste                                       │           │
                                atlas-export/v1                                  refuser     certifier
                                                                                             │
Atlas compare ◀────────── totaux de contrôle, certificat lié à la provenance ◀───────────────┘
```

- **Le manifeste `atlas-export/v1`** accompagne chaque export. C'est un document **séparé** de
  `semantic-model/v1` : rendre `additivity` obligatoire dans le modèle sémantique serait un
  resserrement, donc une `v2` qui casserait les projets écrits à la main. Le manifeste est
  nouveau : il peut être strict dès sa v1, et ses obligations ne valent que pour les modèles
  livrés par Atlas.
- **Ce que porte le manifeste :**
  - la provenance : commit Atlas, chemin et hash de la définition, nom et version de
    l'exporteur, hash de chaque artefact, et la version de chaque composant d'une **liste
    fermée de composants qui changent le sens**, déclarée par le contrat et non par
    l'exporteur. Au départ : le moteur d'exécution SQL et le parseur SQL (2.2) ;
  - le chemin de construction : `view` (SQL d'Atlas, opaque en amont) ou `pipeline` (YAML
    strict), et le dialecte d'entrée du SQL sur le chemin `view` ;
  - les cibles, avec le verdict lu dans la matrice de capacités du moteur ;
  - le calendrier : clé, version, fuseau, grains définis, grain demandé, table explicite des
    périodes ; chaque colonne de date qui joint le calendrier déclare son fuseau ;
  - le périmètre : dimension entité, application dans la vue avant agrégation, entités
    attendues avec leur devise et leur calendrier ;
  - par métrique : unité et devise, `additivity` explicite, `non_additive_dimensions`, mode de
    construction multi-entités (`combine_results` ou `union_rows`), conversion de devise
    déclarée, règle de dernière valeur (D4) ;
  - la complétude : son **dénominateur** (les lignes attendues par entité et par période,
    rattachées aux entités attendues du périmètre), son seuil et son délai.

Les champs de provenance et de complétude entrent dans le schéma dès 51.3 : le contrat ne fait
ensuite que s'élargir.
- **Le passage de relais** : le projet Skifer épingle un commit du dépôt Atlas ; changer de
  version des définitions passe par une PR relue. Aucun service central.
- **Un seul compilateur par cible, à terme : celui du moteur.** Atlas garde le sien pour les
  graphes hors gabarit et comme référence pendant les transitions (D7).

## 5. Décisions (arbitrées le 9 décembre 2026)

Julien a retenu les neuf recommandations : la colonne « Recommandation » vaut décision. Elles ne se
rouvrent pas dans un brief ; D4 se réexamine seulement sur le chiffre mesuré en 51.11.

| # | Question | Recommandation | Alternative écartée | Point |
|---|---|---|---|---|
| **D1** | Format du calendrier | Adopter le format du moteur (`calendar.py`) et l'élargir de deux champs par période, `grain` et `value` (valeur écrite dans la dimension de temps). Imposer des clés de calendrier identifiants SQL côté Atlas. Le calendrier part comme table explicite, sans trou ni chevauchement par grain. | Un second format propre au contrat Atlas : deux interprétations à maintenir. | 51.5 |
| **D2** | Métrique sans `additivity` | Refus pour tout modèle livré par Atlas (règle du manifeste). Le défaut `additive` reste pour les projets écrits à la main tant qu'une `v2` n'est pas décidée. | Inverser le défaut globalement : resserrement de `semantic-model/v1`. | 51.7 |
| **D3** | `non_additive` sur un seul modèle | Refuser toute ré-agrégation au-dessus du grain déclaré, avec ou sans jointure. | Garder le refus à travers une jointure seulement : laisse passer la somme de distincts journaliers (#270). | 51.7 |
| **D4** | Dernière valeur par entité (#270, question 1) | En v1 : la sortie du nœud de dédoublonnage devient une relation nommée du pont, et le contrat déclare la règle « à date » et la condition de complétude. Une agrégation native `last_value` seulement si un second cas réel la demande ; ce critère se mesure en 51.11 (nombre de KPI réels qui dépendent d'un nœud de dédoublonnage ou de dernière valeur) : à partir de deux, la décision se rouvre sur ce chiffre. **Révisé le 14 décembre 2026 :** le seuil est atteint sur un corpus réel (aucun chiffre dans ce dépôt) ; D4 se rouvre et se réarbitre avant le brief de 51.9. Le besoin est la **ligne de rang k par entité dans un ordre déclaré** (première, dernière, avant-dernière…), la dernière valeur n'en étant qu'un cas ; 51.11 en compte les trois mécanismes. **Réarbitré le 15 décembre 2026 (Julien, option B) :** la ligne de rang k se calcule par une **opération déclarative fermée du pipeline du moteur**, compilée sur toutes les cibles ; la relation devient une sortie de pipeline (chemin `pipeline`, D8) que la couche sémantique lit à son grain. Un ordre qui ne départage pas les lignes est refusé (départage déclaré obligatoire) ; la règle « à date » est un partitionnement par entité et période ; `preprocess.qualify` reste valide sur Spark. Écartées : la vue fournie par Atlas (règle de sens hors du compilateur du moteur, certificat `view`) et une agrégation sémantique à la requête (nouveau sens dans le planner, trop de complexité). | Agrégation native dès la v1 : nouveau sens à prouver sur chaque cible avant d'avoir un second cas. | 51.9 |
| **D5** | Sortie multi-entités | Le mode (`combine_results` ou `union_rows`) se déclare par métrique dans Atlas. `combine_results` est refusé pour une métrique `non_additive` ou non sommable sur la dimension entité, et entre entités de calendriers différents. Des devises mêlées exigent une conversion déclarée. L'emplacement se choisit par client dans une liste fermée de montages testés (un fournisseur ; copie vers un fournisseur de consolidation ; fédération). **Précisé le 14 décembre 2026 :** le montage « copie vers un fournisseur de consolidation » déclare ce qu'il copie, des lignes ou des agrégats ; une copie de lignes exige l'accord explicite du client, puisque l'exécution reste chez lui. | Du code propre à chaque client. | 51.8 |
| **D6** | Qui lit une sortie Groupe | Une table par audience, lisible seulement par ceux qui ont droit à toutes les lignes ; refus pour les autres. **Précisé le 14 décembre 2026 (lecteur qui perd ses droits après publication) :** l'opérateur retire le droit de lecture sur la plateforme, puisque c'est lui qui l'a accordé (le moteur n'émet aucun `GRANT`, 51.8 C) ; le moteur revérifie les droits déclarés à chaque republication ; une révocation se déclare en retirant l'entité ou l'audience de `group_output` dans `config.yaml`, ce qui bloque toute publication suivante pour cette audience. Une revérification à la lecture est hors périmètre (§13). | Une politique de lignes par lecteur : un « total Groupe » partiel sous le même libellé. | 51.8 |
| **D7** | Deux compilateurs | Geler le compilateur d'Atlas à ses cibles actuelles. Toute nouvelle cible d'Atlas (Fabric d'abord) passe par la compilation du moteur. Pour les graphes dans le gabarit, Atlas exécute le SQL compilé par le moteur et compare en continu avec le sien. Le compilateur BigQuery d'Atlas sert de référence quand le moteur ajoute GCP, puis s'efface. | Un jeu de parité figé : il n'attrape que les cas prévus. | 51.14 |
| **D8** | Certificat sur le chemin `view` | Deux niveaux de certificat : `view` (le moteur ne voit pas l'amont de la vue) et `pipeline`. Le niveau est affiché au consommateur. | Même certificat pour les deux chemins : le chemin opaque gagnerait parce qu'il marche toujours. | 51.15 |
| **D9** | Contrôle des chiffres d'Atlas sous politique de lignes | Le moteur publie avec le certificat un total de contrôle par entité ; Atlas compare ses propres lectures et marque « partiel » un résultat qui ne voit pas toutes les lignes. Le total révèle le volume de chaque entité : il n'est lisible que par ceux qui ont droit à la liste des entités. **Corrigé le 14 décembre 2026 (sécurité) :** les autres lecteurs ne reçoivent **ni le total ni un hash du total** — un compte est un petit entier, son hash simple se retrouve en essayant 0, 1, 2… Le moteur compare pour le lecteur ses propres lectures aux totaux et ne rend que « complet » ou « partiel », sans aucun secret à gérer. Jamais un hash simple d'un compte. Cinq comparaisons par sujet, dataset et run promu permettent encore de tester quelques hypothèses sur les totaux. Tout service distant qui expose `verify` doit conserver ce budget et authentifier fortement le sujet. | Laisser Atlas afficher un chiffre calculé sous les droits du lecteur sans le dire ; ou publier les totaux à tous. | 51.16, 51.17 |

## 6. Règles communes à tous les briefs

Celles des Plans 47 §4, 48 §4 et 49 §6, inchangées : un point = un brief = un commit ; aucun bump
de version ; aucun push, PR ou merge sans accord explicite ; gate complet après chaque point ;
un échec pré-existant se prouve sur la base ; le premier acte d'un brief est de rejouer le
constat qu'il corrige (§16). S'y ajoutent :

- **Un point `skifer-atlas` devient un plan Atlas** au gabarit `docs/KICKOFF.md` §3 du
  dépôt `skifer-atlas`, avec ses ADR, avant tout code. Ce plan-ci fixe le but et l'ordre, pas le détail Atlas.
- **Aucune donnée d'un utilisateur dans ce dépôt public.** Les fixtures restent synthétiques ;
  un corpus réel sert à mesurer hors dépôt, et seuls des effectifs agrégés en sortent.
- **Un refus se teste par l'absence d'effet**, et par une mutation qui doit faire échouer le test.
- **Une règle du contrat n'est « appliquée » que par le moteur**, pas par un test de fixture :
  le compte rendu distingue « vérifiée sur la fixture » et « appliquée par le moteur ».

## 7. Lot 0 — Remise d'aplomb

### 51.0 — Monter Atlas sur Skifer 4.2 (S, 2 à 4 h) · `skifer-atlas` · indépendant

**But.** Sortir Atlas de son épinglage `v4.0.0`. La fixture de skifer-atlas#270 tourne déjà sur `4.2.0`.
**Terminé quand** la CI d'Atlas passe sur `4.2.x`, les deux imports Skifer d'Atlas sont
identifiés par un test, et la fixture de #270 rejoue ses valeurs sur la nouvelle version.

### 51.1 — Refuser la troncature au calendrier civil (S, 2 à 4 h) · `skifer-atlas` · indépendant

**But.** Quand un KPI demande un grain que son calendrier fiscal ne définit pas (un mois sur un
calendrier à trimestres), Atlas refuse au lieu de tronquer au mois civil. C'est une dégradation
silencieuse côté Atlas.
**Terminé quand** le cas est refusé à `check`, avec le nœud et le grain manquant, et qu'aucun
document existant valide ne change de verdict sans que ce soit listé.

### 51.2 — Étendre le garde SQL aux métriques et au `having` (S, 2 à 4 h) · `skifer-atlas` · indépendant

**But.** Répondre à la question restée ouverte après skifer-atlas#226 : le garde qui refuse une
expression qui n'est pas du SQL couvre les conditions ; couvre-t-il `metrics` et `having` ?
**Terminé quand** le constat est rejoué, et que chaque emplacement non couvert est soit couvert,
soit refusé par construction, avec un test par emplacement.

## 8. Lot A — Le contrat v1

### 51.3 — Schéma `atlas-export/v1` et règles vérifiées par mutation (M, 5 à 8 h) · `skifer` · indépendant

**Fichiers.** `schemas/skifer-atlas-export.schema.json` (nouveau, `$id …/atlas-export/v1`,
draft-07), `tests/fixtures/atlas/export.yaml`, `tests/test_atlas_export_contract.py`,
`docs/integrations/atlas/contrat-v1.md`, `CHANGELOG.md`.

**Spécification.** Le schéma porte la structure (§4). Les règles entre fichiers sont écrites
dans la doc et vérifiées sur la fixture : hash de chaque artefact, définition et KPI cohérents,
calendrier nommé par la définition, grain demandé présent, périodes sans trou ni chevauchement,
dimension entité et dimension de temps dans chaque modèle et dans le grain du pont, un seul
calendrier par modèle, `additivity` explicite et identique entre manifeste et modèle,
`combine_results` interdit selon D5, devise déclarée par entité et conversion exigée si les
devises diffèrent, fuseau déclaré sur chaque colonne de date qui joint le calendrier. Le schéma
porte dès cette version la liste fermée des composants qui changent le sens (§4) et les champs
de complétude (dénominateur, seuil, délai), même si le moteur ne les applique qu'en 51.9, 51.15
et 51.16. La doc a une colonne « appliqué par le moteur » honnête.

**Tests.** Une mutation refusée par règle, chacune pour la bonne raison ; la fixture existante
passe ; le calendrier exporté est exactement celui que la vue joint.

**Terminé quand** chaque règle a sa mutation, et que `semantic-model/v1` n'a pas changé.

### 51.4 — Seconde fixture de contrat : la dernière valeur par entité (M, 4 à 6 h) · `skifer` · après 51.3

**But.** Intégrer la fixture de skifer-atlas#270 à `tests/fixtures/atlas/` (avec l'accord de son
auteur : elle est publique), avec son manifeste. Elle débloque deux attentes de 46.5 : un vrai
graphe, et le refus d'une mauvaise ré-agrégation d'une moyenne et d'un distinct.
**Terminé quand** les valeurs justes sont retrouvées, l'AVG naïf et la somme de distincts
journaliers sont **refusés** (après 51.7 pour le second), et les modèles passent le JSON Schema
`semantic-model/v1`.

**Précisions arbitrées le 14 décembre 2026** (Julien, recommandations retenues). L'auteur de
skifer-atlas#270 a donné son accord écrit en commentaire de l'issue. Au premier lancement, l'agent
de dev s'est arrêté à raison : le vrai graphe de #270 (score non monétaire, KPI non décliné par
entité, jour calculé par un `compute`, aucune jointure de calendrier) n'entre pas dans
`atlas-export/v1` tel que 51.3 l'a figé. Aucun export réel n'existe encore : le contrat
**s'élargit** maintenant, sans retirer aucune obligation aux KPI qui la remplissent. Deux parties,
deux commits :

- *51.4 A — élargissement du contrat* (schéma, vérificateur `check_export`, chargeur du moteur
  `atlas_manifest.py`, `contrat-v1.md`) :
  1. `scope.expected_entities[].currency` devient facultative. R10 l'exige de **chaque** entité
     dès qu'une métrique du manifeste a `unit: currency` ; le moteur l'applique au chargement,
     comme le reste de R10.
  2. `models[].date_columns` peut être vide. R11 ne change pas : toute colonne de date comparée à
     une relation calendrier dans la vue reste à déclarer.
  3. `calendars[].requested_grain` et `calendars[].relation` deviennent facultatifs, **ensemble** :
     présents si et seulement si la définition contient un nœud `temporal` (R4 inchangée dans ce
     cas), absents sinon (KPI sans découpage par période ; R3, R5 et R7 restent appliquées).
  4. R2 pour un KPI non décliné : quand le périmètre attend **une seule** entité et que la
     dimension entité ne figure pas dans le `group_by` de la sortie, les dimensions du modèle sont
     ce `group_by` **plus** la dimension entité ; la vue l'expose en constante. R6 est inchangée :
     tout modèle livré par Atlas a une dimension entité, ce dont dépendent les contrôles
     multi-entités du moteur. Avec plusieurs entités attendues, R2 est inchangée.
  Chaque élargissement a son test positif et sa mutation (la condition qui le borne refusée).
- *51.4 B — la fixture* `tests/fixtures/atlas/last_value/` : copie gelée du graphe, copie D1,
  manifeste, vue de la règle de `n03` écrite à la main (état D4 v1, 51.9 la fera calculer),
  modèles. Écarts à l'original, listés dans son README : `avg_last_score` et `tickers_scored`
  passent de `non_additive` à `semi_additive` sur `day` (sous D3, l'original refuse la bonne
  requête, par jour ; un test le prouve) ; `ticker` n'est plus une dimension du modèle livré
  (R2) ; l'entité unique `demo` (déclarée par `atlas.yaml` de l'issue) est une colonne constante ;
  les métriques sont en `combine_results` (une seule entité, garde de 51.8 B appliquée).

### 51.5 ⚖ D1 — Un seul format de calendrier (M, 5 à 8 h) · `skifer` · après 51.3

**Fichiers.** `src/skifer/semantic/calendar.py`, ses tests, le schéma 51.3, la fixture.

**Spécification.** Élargir le format existant de `grain` et `value` par période (élargissement,
donc compatible). Le manifeste pointe un fichier dans ce format. Les règles de 51.3 (trous,
chevauchements, grain demandé) s'appliquent au chargement d'un calendrier de grain déclaré.
Le fuseau est une **exigence** : une colonne de date qui joint un calendrier sans déclarer son
fuseau est refusée au chargement, comme `validate` d'Atlas le fait déjà. La comparaison se fait
sur la partie date, dans le fuseau du calendrier, pour les colonnes horodatées.

**Terminé quand** le calendrier de la fixture se charge par `parse_calendar`, que les calendriers
existants sans `grain` restent valides, qu'un calendrier à trou est refusé, et qu'une colonne de
date sans fuseau qui joint un calendrier est refusée.

### 51.6 — Premier export réel (L, 8 à 14 h) · `skifer-atlas` · après 51.0, 51.3, 51.5

**But.** `atlas export` écrit, pour un KPI, la vue nommée, le modèle sémantique, le pont, le
calendrier et le manifeste, de façon déterministe (même définition et même exporteur → mêmes
octets). Un projet Skifer vide lit ces fichiers, crée lui-même la vue et retrouve les valeurs
attendues.
**Terminé quand** la fixture reconstruite de 46.5 est **remplacée** par une sortie réelle de
l'exporteur, sans changer ses assertions de valeurs, et que la CI d'Atlas appelle
`skifer semantic validate --schema` et la validation du manifeste.

**Jalon A1 — un KPI réel exporté, validé et recalculé par Skifer sans intervention à la main.**

**Précisions arbitrées les 15 et 16 décembre 2026** (Julien, recommandations retenues). 51.6 se
livre en trois parties côté `skifer` et un plan côté `skifer-atlas` (plan Atlas 0049,
`atlas export`) :
- *51.6 A* — le vérificateur R1–R15 passe dans le moteur, commande `skifer atlas check-export`
  (appelée par la CI d'Atlas).
- *51.6 C* — **extension de modèle appartenant au projet.** Une jointure vers un référentiel du
  projet (par exemple `revenu_net` → `entites`) relève du projet, pas d'Atlas, et le modèle livré
  par Atlas doit rester identique à l'octet (R1). Un fichier `<modèle>.extend.yaml`, à côté du
  fichier du modèle, ne peut porter que des `entities` de type `foreign` et des `relationships` ;
  le moteur le fusionne au chargement. Il ne peut ni redéfinir une entité, une dimension, une
  métrique ou le grain, ni contourner une règle (R8–R10, D3, fanout). Écartées : relations
  déclarées dans le KPI Atlas (Atlas devrait connaître les modèles du projet) ; modèle
  reconstruit à côté de l'export (le modèle chargé ne serait plus la sortie d'Atlas).
  Identité (précisé après l'arrêt de l'agent de dev) : le certificat atteste la **table** publiée
  (le contrat du pipeline), pas le modèle sémantique ; une extension ne change pas les données de
  la table et ne l'invalide pas. Chaque source jointe par une extension reste contrôlée par son
  propre certificat au recheck. Seules les identités du côté requête couvrent l'extension (cache du
  modèle, graphe de domaine, hashes calculés à partir du modèle sémantique) ; les preuves et
  l'adaptatif, qui recopient le hash du certificat, sont inchangés.
- *51.6 B* — la fixture reconstruite est remplacée par la sortie réelle de l'exporteur ; la
  jointure vers `entites` passe par une extension du projet ; aucune assertion de valeur ne change.

## 9. Lot B — Le sens protégé par le moteur

### 51.7 ⚖ D2, D3 — Sommabilité explicite et `non_additive` sur un seul modèle (M, 5 à 8 h) · `skifer` · après 51.3

**Fichiers.** `src/skifer/semantic/planner.py`, validation du manifeste, tests.

**Spécification.** Pour un modèle livré par un manifeste Atlas, une métrique sans `additivity`
est refusée au chargement. `non_additive` refuse toute ré-agrégation au-dessus du grain déclaré,
avec ou sans jointure (D3). Message : métrique, dimension, remède.
**Terminé quand** la somme de distincts journaliers de 51.4 est refusée avant SQL, et que les
tests existants de `test_semantic_planner.py` restent verts ou sont modifiés avec raison écrite.

### 51.8 ⚖ D5, D6 — Sortie multi-entités et devises (L, 8 à 12 h) · `skifer` · après 51.7

**Spécification.** Le moteur applique `across_entities` : `combine_results` interdit selon D5, à
la requête et à la publication. Il applique la règle des devises : pas de somme entre devises
sans conversion déclarée ; un montant manquant n'est pas zéro. Les montages d'une sortie Groupe
sont une liste fermée, chacun avec son test ; une sortie dont le montage n'est pas déclaré, ou
dont les entrées ne sont pas lisibles là où elle se construit, est refusée. Le modèle d'accès
(D6) est porté par le montage.
**Terminé quand** chaque refus est testé par l'absence d'effet, et qu'une sortie Groupe correcte
passe sur un montage à un fournisseur.

**Précisions arbitrées le 12 décembre 2026** (Julien, recommandations retenues) :
- *Source* : le moteur lit le manifeste. Un modèle marqué `delivered_by: atlas-export/v1` porte
  `metadata.atlas_manifest` (chemin relatif au fichier du modèle) ; le manifeste doit lister ce
  modèle. Chargement paresseux, sans Spark ; R8, R9 et R10 sont appliquées au chargement du
  modèle, qui est refusé avant cache et avant SQL. `semantic-model/v1` ne change pas.
- *Sens à la requête* : `union_rows` exige que la dimension entité soit groupée ou épinglée par
  `eq`, sinon refus avant SQL. `combine_results` permet la somme entre entités ; une entité
  attendue absente, ou un montant NULL, rend le total NULL, jamais une somme partielle. Le moteur
  ne convertit pas les devises : la conversion déclarée est appliquée dans la vue d'Atlas.
- *Montages* : déclarés par l'opérateur dans `config.yaml` (bloc `group_output` de
  l'environnement), liste fermée `single_provider` | `consolidation_copy` | `federation` ; seul
  `single_provider` est exécuté et testé de bout en bout, les deux autres sont refusés comme non
  qualifiés.
- *Découpage* : 51.8 A (manifeste et refus), 51.8 B (garde « manquant n'est pas zéro » dans le
  SQL compilé), 51.8 C (sortie Groupe, montages et D6).
- *Sortie Groupe (51.8 C, arbitré le 14 décembre)* : une **table par audience**, écrite par
  `write_table(overwrite)` sous le nom `<name>__<audience>` après passage par le planner ; chaque
  relation source est vérifiée par `table_exists` sur le même connecteur avant toute écriture.
  D6 : `group_output.audiences.<nom>.entities` déclare les entités autorisées ; la publication est
  refusée si l'audience ne couvre pas toutes les entités de la sortie. Le moteur n'émet aucun
  GRANT : l'opérateur accorde la lecture de la table de l'audience.
  Pour que `<name>__<audience>` soit injectif, `name` et chaque audience sont en minuscules,
  chiffres et underscores simples (ni `__`, ni underscore en tête ou en fin) : deux audiences ne
  peuvent jamais désigner la même table (constat de l'agent de dev, tranché par l'orchestrateur).

### 51.9 ⚖ D4 — Ligne de rang k par entité, règle « à date » et complétude (M, 6 à 9 h) · `skifer` + `skifer-atlas` · après 51.4, 51.6

**Révisé le 14 décembre 2026.** D4 se rouvre (seuil atteint, §5) : le besoin est la ligne de rang
k par entité dans un ordre déclaré, pas seulement la dernière valeur. Le brief de 51.9 attend le
réarbitrage de D4 ; le champ `last_value` du manifeste, qu'aucun moteur ne lit aujourd'hui,
s'élargira alors (rang k, sens de l'ordre) sans retirer sa forme actuelle. La complétude a deux
faces distinctes : le **comptage de lignes** attrape une ligne absente, pas une ligne présente
dont la période n'est pas close ; le **délai** de 51.9 part donc de la **clôture de la période**
(règle « à date »), et 51.16 ne traite que la complétude de lignes.

**Arbitré le 15 décembre 2026** (D4 réarbitré, option B, recommandations retenues). Constat
rejoué avant l'arbitrage : la seule forme existante, `preprocess.qualify` (et
`drop_duplicates_on`), ne vaut que pour k = 1 et **uniquement sur Spark** ; le compilateur SQL la
refuse (`sql_compiler.py`), si bien qu'aucune cible SQL ne sait calculer cette ligne. Trois
parties, trois commits :

- *51.9 A — l'opération du moteur.* Un bloc de premier niveau du pipeline :
  ```yaml
  keep_rank:
    partition_by: [ticker, day]          # non vide ; colonnes disponibles à ce stade
    order_by: [[scored_at, desc]]        # non vide ; asc | desc
    tiebreak: [[cycle_id, asc]]          # obligatoire, non vide : départage déclaré
    k: 1                                 # entier ≥ 1, défaut 1 (avant-dernière = desc, k: 2)
  ```
  Placé après `where:` et `add_columns:`, avant `aggregate:` / `select_final:`. Compilé en
  `ROW_NUMBER() OVER (PARTITION BY … ORDER BY …, <tiebreak>)` dans une sous-requête filtrée sur
  `= k` — jamais `QUALIFY`, absent de Fabric — et exécuté à l'identique sur Spark DataFrame.
  Refus au chargement : `tiebreak` absent ou vide, colonne inconnue ou en double entre
  `partition_by` et l'ordre, `k` non entier ou < 1, combinaison avec `keep_all_columns` (la
  colonne technique de rang ne doit jamais sortir ; une projection explicite est exigée),
  `streaming: true`. Une capacité `window:row_number` entre dans la matrice : `supported` sur Databricks, DuckDB et Snowflake, `Conditional` sur Fabric, où T-SQL range dans la même partition deux clés texte qui ne diffèrent que par des espaces finales (précédent : `filter:equals` et `agg:count_distinct` ; constat de l'agent de dev, tranché le 15 décembre). Le moteur suit l'égalité native de chaque cible et ne normalise pas les clés : un `TRIM` imposé changerait le sens. Le départage est une
  **déclaration** de l'auteur : son unicité réelle se vérifie par un contrôle de données, pas par
  le compilateur. La période de la règle « à date » est une colonne déjà présente (une période de
  calendrier fiscal calculée dans le pipeline relève de 51.13).
- *51.9 B — le contrat.* La forme `last_value` du manifeste s'élargit, sans retirer sa forme
  actuelle, de `k` (défaut 1) et du sens de l'ordre ; une règle entre fichiers vérifie qu'elle
  décrit exactement le bloc `keep_rank` du pipeline du modèle. La fixture 51.4 passe au chemin
  `pipeline` : la relation de `n03` est calculée par `keep_rank`, sans SQL écrit à la main, et
  rend les mêmes valeurs.
- *51.9 C — la complétude.* **Arbitré le 15 décembre 2026** (Julien, recommandation retenue) :
  calcul à la publication, enregistré avec le certificat, appliqué à la requête par la politique de
  certification ; pas de colonne ajoutée à la table publiée (les modèles Atlas ne se lisent qu'à
  travers le moteur, 51.8 A) ; jamais de retrait silencieux des lignes d'une période incomplète.
  Découpage retenu par l'orchestrateur, deux commits :
  - *C1 — le fait, à la publication.* Le pipeline du pont déclare dans son `contract:` un bloc
    `completeness: {entity_column, period_column, expected_entities}`. La publication certifiée en
    dérive un contrôle **non bloquant** (sévérité `warning` : une période encore ouverte est
    normale) qui enregistre le nombre de lignes par (entité attendue, période observée), zéro
    compris, avec le résultat du run. Le bloc participe au hash du contrat ; tout changement du bloc
    compte comme cassant dans `diff_contracts`. Règle R15 : le bloc du pont décrit exactement la
    dimension entité, la dimension de temps et les entités attendues du manifeste.
  - *C2 — la décision, à la requête.* Pour un modèle livré par Atlas qui déclare `completeness`,
    le moteur lit les comptes du dernier run promu et le certificat. Une (entité, période) est
    complète si la période est **close** — sa fin (période du calendrier du modèle au grain
    demandé, sinon le jour même), plus le délai déclaré, est antérieure à la date du certificat —
    (précisé le 15 décembre après l'arrêt de l'agent de dev : la valeur de période se rapproche du
    calendrier par `value` seule sur un calendrier à grains déclarés, D1 faisant de `value` ce
    qu'écrit la dimension de temps, et par `start` sur un calendrier historique ; sans
    correspondance, la paire est incomplète — aucune double lecture possible) —
    **et** si son compte atteint `seuil × lignes attendues`. Les (entité, période) touchées par la
    requête (après filtres d'entité et de temps ; toutes, sans filtre de temps) décident selon
    `semantic_certification_policy` : `off` rien ; `warn` servi, `WARN` et motif
    `INCOMPLETE_PERIOD` ; `enforce` `DENY` ; `supervised` `REQUIRE_HUMAN`. Comptes absents : refus
    fermé (aucune période présumée complète). La preuve nomme les périodes et les entités
    incomplètes, jamais un compte.

**Spécification d'origine.** Selon D4 : la sortie du nœud qui choisit la ligne (dédoublonnage, rang
fenêtré ou séquence fournie par la source) devient une relation nommée du pont, avec son grain. Le contrat déclare la règle « à date » et la condition de complétude :
son dénominateur (les lignes attendues par entité et par période, rattachées aux entités
attendues du manifeste, comme en 51.16), son seuil et son délai. Une période qui ne la remplit
pas n'est pas publiée comme complète.
**Terminé quand** la fixture 51.4 calcule la bonne valeur sans SQL écrit à la main, et qu'une
période incomplète est marquée comme telle au lieu d'être servie.

### 51.10 — Périmètre appliqué dans la vue, avant l'agrégation (M, 5 à 8 h) · `skifer-atlas` · après 51.6

**But.** Le périmètre de lignes d'une entité, déjà appliqué en comparaison par le plan Atlas
0044, est appliqué dans la vue exportée, avant l'agrégation. Un périmètre n'est pas un droit :
il ne se traduit jamais en `row_policy`.
**Terminé quand** deux déclinaisons d'entités exportent deux vues dont les totaux sont ceux de la
comparaison Atlas, et qu'aucun export ne produit de `row_policy`.

## 10. Lot C — Gabarit et mode construction

### 51.11 — Mesurer le gabarit sur un corpus réel (M, 4 à 7 h) · `skifer` · après 51.6

**But.** Savoir combien de KPI réels entrent dans le gabarit du moteur, et pourquoi les autres
n'y entrent pas. Corpus : les 4 KPI de démonstration et un corpus réel, mesuré hors
dépôt (§6). Publier par cause les effectifs, le dénominateur et les motifs, sur le modèle de
`50_rule_policy_measurement.md`. Compter aussi les KPI réels qui dépendent d'une ligne de rang k
par entité, par **trois** mécanismes : un dédoublonnage explicite, un rang fenêtré par entité, une
séquence fournie par la source. Ce chiffre tranche la suite de D4. Lire le tableau avec les deux
biais du corpus (§2.2). **Précisé le 14 décembre 2026 :** le script de mesure vit dans
`skifer-atlas` (plan Atlas 0048, `scripts/mesure_rang_k.py`), qui lit nativement les pages : il
tourne seul sur les fichiers YAML, hors réseau, sans chemin codé en dur, et sa sortie par défaut
est agrégée, sans nom de page. Un tiers peut le lancer sur ses pages privées et ne renvoyer que le
tableau.
**Terminé quand** le tableau des causes existe, rejouable par un script, sans aucune donnée ni
nom de l'utilisateur dans le dépôt.

### 51.12 — Élargir le gabarit aux causes mesurées (L, 8 à 14 h) · `skifer` · après 51.11

**But.** Couvrir, dans l'ordre que donne 51.11, les causes de la confrontation : contrôle de
cardinalité sur une jointure, référence à un autre KPI (dépendance entre pipelines), ratio
entre métriques (métrique dérivée de la couche sémantique). Chaque capacité ne devient
`Supported` sur une cible que par un cas exécuté sur cette cible.
**Terminé quand** chacun des 4 KPI de démonstration entre dans le gabarit, ou que son refus est
nommé et voulu.

**Précisé le 21 décembre 2026 (orchestration, sur les causes rejouées).** `atlas export` refuse
`marge-brute`, `panier-moyen` et `taux-de-service` (« le contrat exige un agrégat de sortie ») ;
leurs graphes portent quatre constructions hors gabarit, traitées en quatre sous-points, un commit
chacun :

- **A — Jointure à clés composées, cardinalité déclarée et contrôlée.** Un `join:` accepte une
  liste de paires de clés (`keys: [[gauche, droite], …]`, forme existante à une clé inchangée)
  et `cardinality: one_to_one | many_to_one | one_to_many | many_to_many` avec
  `check: required | none` (défaut `none`, comportement historique). Avec `required`, le moteur
  vérifie l'unicité des clés de chaque côté que la cardinalité déclare « one », **avant toute
  écriture de la sortie** (staging, cible, DDL ; le provisionnement sandbox des sources en mode
  interactif, existant, reste inchangé et le contrôle porte sur la source résolue), et refuse avec le côté, la jointure et le nombre de clés en double (jamais une
  valeur). Même sémantique sur Spark DataFrame et sur le SQL compilé (`compile_select`), donc
  sur DuckDB, Databricks et Fabric ; clés `join:composite_keys` et `join:cardinality_check` dans
  la matrice, `Supported` seulement là où un cas a tourné.
  `compile_select` reste un compilateur pur d'un `SELECT` (contrat inchangé) ; la fonction
  publique voisine `compile_join_checks` rend les requêtes de pré-contrôle. Les chemins pilotés par
  Skifer les exécutent obligatoirement avant toute écriture ; un appelant qui ne prend que le SQL
  (Atlas en 51.14) les exécute lui-même. `check: required` est refusé en streaming.
- **B — Référence à un autre KPI : dépendance certifiée entre pipelines.** Une table source peut
  déclarer `depends_on: {data_product: <id>, version: <X.Y.Z>}`. Avant toute lecture, le moteur
  exige dans le registre de certification que le dernier run promu de cette table soit ce
  `data_product` à une version de même majeure, au moins égale ; sinon refus nommé, fail-closed
  sans registre. La provenance du certificat du pipeline aval cite la dépendance (produit,
  version, hash de définition), de sorte que republier l'amont sous une autre définition se
  voit en aval.
- **C — Métrique dérivée dans la couche sémantique.** Une métrique `type: derived` porte
  `expr`, une expression fermée sur les **autres métriques du même modèle** : noms de métriques,
  littéraux numériques, `+ - * /`, parenthèses, `NULLIF(x, 0)` et `COALESCE(x, littéral)` ;
  rien d'autre (pas de colonne, pas de SQL libre, pas de référence à un autre modèle). Elle se
  calcule après l'agrégation de ses composantes (`order: aggregate_first` d'Atlas) ; elle n'est
  servie que là où chacune de ses composantes l'est (additivité, grain, `union_rows`, complétude)
  et n'a pas d'`additivity` propre. Cycle, composante inconnue ou dérivée de dérivée au-delà
  d'une profondeur de 4 refusés au chargement. Le contrat `atlas-export/v1` s'élargit d'autant
  (champ facultatif, `v1` ne fait que s'élargir) avec une règle R qui vérifie l'expression.
- **D — Les quatre KPI de démonstration dans le gabarit.** Fixtures synthétiques de pipelines
  stricts (Plan 50) et de modèles pour `revenu-net`, `marge-brute`, `panier-moyen` et
  `taux-de-service`, exécutées sur DuckDB avec leurs valeurs attendues et une mutation qui doit
  échouer par capacité. La jointure et le ratio se font dans le pipeline ou dans le modèle,
  jamais par une vue SQL. Un KPI qui reste hors gabarit l'est par un refus nommé et testé.

### 51.13 — Mode construction : Atlas émet un pipeline YAML strict (L, 8 à 14 h) · `skifer-atlas` · après 51.12 et Plan 50 J2

**But.** Pour un graphe dans le gabarit, Atlas émet un pipeline YAML strict au sens du Plan 50
(aucun SQL d'auteur, aucun Python), à la place de la vue. Le chemin `view` reste pour les
graphes hors gabarit.
**Terminé quand** un KPI exporté par les deux chemins donne les mêmes valeurs, et que le
manifeste porte `construction: pipeline`.

**Précisé le 21 décembre 2026 (orchestration).** Le contrat v1 porte déjà le chemin `pipeline`
(R14, 51.9 B) : le pont devient le pipeline complet et le manifeste ne livre pas de vue. Le seul
manque est le rattachement d'une date à une période d'un calendrier déclaré, qu'Atlas fait dans sa
vue par une CTE SQL. Deux sous-points, un commit chacun :

- **A (`skifer`) — opération fermée `calendar_period`.** Dans un pipeline,
  `calendar_period: [{column, calendar, grain, target}]` rattache la colonne de date `column` à la
  `value` de la période de grain `grain` du calendrier `calendar` (format 51.5, fichier
  `calendars/<calendar>.yaml` résolu depuis le dossier du YAML, comme `partials:`), dans la colonne
  `target`. Appliquée après les jointures, avant `where`, `add_columns` et `aggregate`. Les lignes
  hors de toute période sont écartées, comme la jointure interne de la vue d'Atlas. Une colonne
  horodatée est refusée (le fuseau est exigé, 51.5) ; grain absent du calendrier, chevauchement ou
  trou refusés au chargement. Compilée en une expression fermée bornée (une branche par période,
  bornes ISO validées) sur le chemin DataFrame et sur `compile_select`, mêmes valeurs ; le contenu
  du calendrier entre dans le hash de définition. Clé `op:calendar_period` dans la matrice,
  `Supported` là où un cas a tourné. Aucun SQL d'auteur : la stricte politique du Plan 50 s'applique.
- **A′ (`skifer`) — calendrier civil intégré.** `calendar_period` accepte `calendar: civil`, le
  calendrier intégré d'Atlas (ADR Atlas 0045 : `{key: civil}`, sans fichier ni version). Aucun
  fichier n'est lu, aucune ligne n'est écartée : la `value` est le premier jour de la période civile
  du grain (`day`, `week` ISO commençant le lundi, `month`, `quarter`, `year`), rendue par une
  troncature de date propre à chaque dialecte, mêmes valeurs Spark et `compile_select`. Le
  contrat accepte `{key: civil}` sans version sur le chemin `pipeline` (R3) ; le hash de
  définition porte le marqueur `civil` et le grain.
- **B (`skifer-atlas`) — l'export émet le pipeline.** Pour un graphe dans le gabarit (mesure de
  51.11), `atlas export` émet un pipeline YAML strict à la place de la vue (`construction:
  pipeline`) : sources, `calendar_period`, jointures à clés composées et cardinalité contrôlée,
  `kpi_ref` → `depends_on` vers le produit et la version référencés, agrégat, `keep_rank` pour la
  ligne de rang k, métriques dérivées dans le modèle. `--construction view` force l'ancien chemin
  (transition, comparaison) ; un graphe hors gabarit garde le chemin `view` avec la cause de 51.11.
  Terminé quand les quatre KPI de démonstration s'exportent en `pipeline`, passent
  `skifer atlas check-export`, et que `revenu-net` exporté par les deux chemins donne les mêmes
  valeurs sur DuckDB.

### 51.14 ⚖ D7 — Un seul compilateur par cible (L, 8 à 12 h) · `skifer-atlas` · après 51.13

**Spécification.** Pour un graphe exportable en YAML, Atlas fait compiler le SQL par le moteur et
l'exécute avec ses propres connecteurs (authentification interactive, refus des résultats
tronqués). Il exécute aussi son propre SQL et compare les agrégats à chaque comparaison : chaque
comparaison réelle devient un cas de parité. Le compilateur d'Atlas est gelé à ses cibles ;
Fabric arrive dans Atlas par ce chemin, avec le seul connecteur. Un changement de version d'un
composant de la liste fermée (§4) relance la comparaison.
**Terminé quand** une comparaison sur Fabric aboutit sans nouveau dialecte dans Atlas, qu'un
écart entre les deux compilateurs est signalé au lieu d'être choisi, et que la comparaison
tourne sur deux cibles **dont DuckDB**. DuckDB n'est pas une cible de publication (décision 5),
mais c'est là que des KPI réels sont aujourd'hui validés et exécutés.

**Précisé le 21 décembre 2026 (orchestration).** Deux sous-points, un commit chacun :

- **A (`skifer`) — compiler un export.** Une fonction publique, pure et sans connexion, prend un
  dossier `atlas-export/v1` vérifié (`check_export` valide) et une cible, et rend le **pré-contrôle
  et le SQL du KPI à son grain** : le `SELECT` du pont (`compile_select`), les requêtes de
  `compile_join_checks`, et, par-dessus, les métriques du modèle livré (dérivées comprises)
  agrégées au grain déclaré, telles que `QueryResolver` les servirait. Même rendu que les chemins
  d'exécution du moteur (une seule source) ; refus nommé pour ce qui n'est pas compilable sur la
  cible (matrice). Le résultat porte les versions de la liste fermée des composants qui changent le
  sens (moteur, SQLGlot) pour qu'Atlas sache quand relancer.
- **B (`skifer-atlas`) — la comparaison exécute les deux SQL.** Pour un KPI exporté en `pipeline`,
  la comparaison d'Atlas exécute avec ses propres connecteurs (droits du lecteur, résultats
  tronqués refusés) le pré-contrôle puis le SQL du moteur, et son propre SQL, sur la même cible ;
  elle compare les agrégats cellule par cellule et **signale** un écart (cellules, valeurs des
  deux côtés) sans jamais choisir. Le compilateur d'Atlas est gelé : sur Fabric, seul le SQL du
  moteur est exécuté pour un graphe dans le gabarit (aucun nouveau dialecte dans Atlas). Une
  version différente d'un composant de la liste fermée marque la comparaison à relancer. Run réel
  hors CI sur Fabric (jeton du propriétaire, lecture seule) et sur DuckDB en CI.

**Jalon C1 — un KPI réel construit en YAML strict, comparé par Atlas avec le SQL du moteur.**

## 11. Lot D — Publication, certification et contrôle

### 51.15 ⚖ D8 — Certificat lié à la provenance (M, 6 à 9 h) · `skifer` · après 51.6 ; hors Spark après Plan 49 M3

**Spécification.** Le certificat se lie au manifeste : version du contrat, commit Atlas, hashes
des artefacts, version de l'exporteur, versions des composants de la liste fermée déclarée
par le contrat (§4), calendrier (clé, version, hash), cible, chemin de construction. Tout changement de l'un
d'eux expire le certificat. Le niveau `view` ou `pipeline` est affiché au consommateur. Un
certificat nomme sa cible.
**Terminé quand** modifier la vue, le calendrier ou la version du moteur, à métrique inchangée,
expire le certificat, et qu'une requête gouvernée sur une table expirée est refusée en `enforce`.

**Proposé le 17 décembre 2026, appliqué à la demande de Julien (« avance »), à confirmer à la
recette :**
- *F1 — trouver le manifeste.* Un pipeline publié depuis un fichier dont le dossier contient un
  `export.yaml` qui le cite comme artefact `pipeline` d'un modèle, avec le bon hash, est un pont
  Atlas ; sinon, aucun changement de comportement. Aucune modification de l'exporteur Atlas.
- *F2 — ce que lie le certificat.* Une empreinte de provenance (`sha256:v1:`) sur les champs de la
  spécification : version du produit de données, commit Atlas, hashes et rôles des artefacts,
  exporteur, composants, calendriers, cible (dialecte du connecteur de publication), chemin de
  construction. Elle entre dans l'identité certifiée de la table (définition du contrat stockée).
- *F3 — expiration.* À la requête, pour un modèle livré par Atlas, le moteur recalcule l'empreinte
  depuis le manifeste courant et le connecteur courant ; différente ou absente du certificat →
  motif `PROVENANCE_CHANGED`, appliqué par `semantic_certification_policy` (`warn`, `enforce` sans
  SQL, `supervised`). Refus fermé.
- *F4 — version du moteur.* L'export écrit `unpinned` ; la publication relève la version réelle du
  moteur d'exécution par le connecteur (méthode facultative ; absente → `unpinned`, comparé tel
  quel) et l'inscrit dans l'empreinte. Changer de version de moteur expire le certificat.
- *F5 — affichage.* Le niveau `view` / `pipeline` (D8) et la cible figurent dans la preuve et dans la
  ligne de provenance.

### 51.16 ⚖ D9 — Complétude et totaux de contrôle par entité (M, 5 à 8 h) · `skifer` · après 51.15

**Spécification.** À la certification, chaque entité attendue par le manifeste est présente
dans la sortie ; sinon refus. Le moteur publie avec le certificat un total de contrôle par
entité (nombre de lignes) : c'est une complétude **de lignes**, la clôture de période relevant de
51.9. Selon D9 (corrigé le 14 décembre 2026), le total n'est lisible que par ceux qui ont droit à
la liste des entités ; pour les autres, le moteur compare et ne rend que « complet » ou
« partiel », jamais le total ni un hash du total. Le format est fixé par ce point.
**Terminé quand** une entité absente bloque la certification, qu'un lecteur autorisé lit les
totaux sans droit sur les lignes, et qu'un lecteur non autorisé ne reçoit que « complet » ou
« partiel », sans aucune valeur dont le total se déduise.

**Précisé le 17 décembre 2026 (« avance », Julien ; à confirmer à la recette).**
- *Présence* : `contract.completeness.expected_entities` (51.9 C1) dérive un contrôle **critique**
  de présence : une entité attendue sans aucune ligne dans la sortie fait échouer la certification
  (quarantaine, aucune promotion).
- *Totaux* : le total de contrôle d'une entité est la somme de ses comptes par période déjà
  enregistrés par `RowsPerEntityPeriodCheck` au run promu — aucun stockage nouveau.
- *Lecture des totaux* : un scope nommé nouveau, `control_totals:read`, distinct de
  `contracts:read` ; sans lui, aucun total ni dérivé.
- *Vérification* : le moteur compare des comptes observés par entité, fournis par le lecteur, aux
  totaux certifiés et ne rend que `complete` ou `partial` (scope `contracts:read`) — jamais un
  total, un écart chiffré ni un hash. Le compteur réside en mémoire dans le processus du service.
  Une nouvelle promotion ouvre un nouveau budget. Les appels CLI successifs ont des processus
  distincts et l’opérateur local dispose de `control_totals:read`. MCP n’expose pas `verify`.

### 51.17 — Atlas compare la définition à la table servie (M, 6 à 9 h) · `skifer-atlas` · après 51.15, 51.16

**But.** Atlas lit la table certifiée et son certificat, vérifie que le certificat couvre bien
la définition au commit relu, et compare ses propres lectures aux totaux de contrôle. Un
résultat calculé sous des droits partiels est marqué « partiel » ; une proposition ne se valide
pas sur des chiffres partiels sans que ce soit écrit.
**Terminé quand** un certificat expiré, une définition différente et une lecture partielle sont
chacun signalés dans l'écran de comparaison.

**Jalon D1 — un KPI défini dans Atlas, publié et certifié par Skifer, contrôlé par Atlas.**

## 12. Ordre, estimation, jalons

```text
51.0 ─┐
51.1 ─┤ (indépendants)
51.2 ─┘
51.3 ─┬─▶ 51.4 ─────────────┐
      ├─▶ 51.5 ─┐           │
      └─▶ 51.7 ─┼─▶ 51.8    │
51.0 ───────────┴─▶ 51.6 ──▶ A1 ─┬─▶ 51.9 ─▶ 51.10
                                 ├─▶ 51.11 ─▶ 51.12 ─▶ 51.13 ─▶ 51.14 ─▶ C1
                                 └─▶ 51.15 ─▶ 51.16 ─▶ 51.17 ─▶ D1
```

| Jalon | Points | Estimation | Décisions requises |
|---|---|---|---|
| Lot 0 — remise d'aplomb | 51.0 – 51.2 | 6 à 12 h | — |
| **A1** — un KPI réel exporté et recalculé | 51.3 – 51.6 | 22 à 36 h | D1 |
| Lot B — sens protégé | 51.7 – 51.10 | 24 à 37 h | D2 – D6 |
| **C1** — YAML strict et un seul compilateur | 51.11 – 51.14 | 28 à 47 h | D7 |
| **D1** — publié, certifié, contrôlé | 51.15 – 51.17 | 17 à 26 h | D8, D9 |
| **Total** | 18 points | **97 à 158 h** | |

Les estimations sont des ordres de grandeur d'exécution, hors relecture et décision. Le lot 0
part seul. Le lot B et le lot D peuvent avancer en parallèle après A1.

**La pile des Plans 49 et 50.** Ces deux plans sont sur des branches empilées, avec des PR
ouvertes depuis le 7 et le 8 décembre 2026, sans relecture. Ce qu'en attend le Plan 51 :

- le lot C (51.13) ne dépend que de #72 (Plan 50 J1) et de #73 (Plan 50 J2) ;
- 51.15 hors Spark dépend de toute la pile — #72, #73, #74, #75 (qui fusionne #71) et #76 — puis
  du jalon M3 du Plan 49, pas encore ouvert. Sur Spark, 51.15 ne dépend que de A1.

Relire et fusionner #72 et #73 en premier débloque donc le lot C sans attendre le reste.

**La pile du Plan 51 (au 14 décembre 2026).** La pile des Plans 49 et 50 est fusionnée (#79).
Côté `skifer`, les points 51.3, 51.5, 51.7 et 51.8 forment une seule PR (#84, décision du
14 décembre) ; 51.4 et les corrections de la relecture externe s'empilent dessus, sur
`feat/plan51-51.4-last-value`. Côté `skifer-atlas`, chaque point est une PR sur `main` : plan
0047 (lot 0 : 51.0, 51.1, 51.2) et plan 0048 (script de 51.11).

**Pourquoi cet ordre.** Les champs dont dépend l'exactitude (provenance, sommabilité, grain,
calendrier, périmètre, devises) entrent dans le contrat dès la v1, même si le moteur ne les
applique qu'ensuite : ajouter un champ obligatoire après des exports réels casserait tout ce qui
a été exporté. Le gabarit est mesuré (51.11) avant d'être élargi, et élargi avant le mode
construction, qui n'a de valeur que sur des KPI réels.

## 13. Hors périmètre, nommé pour ne pas être redécouvert

- **Règles Python hors Spark.** Le Plan 50 ajoute `calc:` et `bool:` et rend le no-SQL strict ;
  le Plan 49 §13 garde les règles Python sur Spark. Atlas n'émet jamais de Python (vocabulaire
  fermé) : ce n'est pas sur le chemin de la liaison. Le point « rules portables » de la
  confrontation est donc renvoyé à la feuille de route du moteur.
- **La cible GCP dans le moteur** : après Databricks et Fabric (décision 5). D7 prévoit le rôle
  du compilateur BigQuery d'Atlas à ce moment-là.
- **Une exécution à droits restreints** (2.2) : à étudier pour D9 si un client l'exige.
- **Les points d'accès REST d'Atlas** (plan Atlas 0036) : livrés ; leur essai sur des sources
  réelles est une affaire d'Atlas.
- **Plusieurs calendriers dans un modèle** : refusé par construction (un modèle, un calendrier) ;
  une sortie Groupe multi-marchés se construit sur le calendrier du groupe par `union_rows`.
- **Une agrégation native `last_value`** tant que D4 n'a pas un second cas réel. *(14 décembre
  2026 : le second cas existe, D4 se rouvre — voir §5 et 51.9.)*
- **Une revérification des droits à la lecture d'une table Groupe** (D6) : elle supposerait que
  la table soit servie à travers le moteur. Le moteur revérifie à chaque republication ; le
  retrait d'un droit de lecture sur la plateforme reste à l'opérateur.
- **Le périmètre ne change pas le grain de temps.** `granularity` remplace le `group_by`, mais ne
  fait pas passer un nœud de période du jour au mois. Contournement connu : une compilation par
  mois civil, exacte pour les distincts et les ratios, au prix d'une compilation par mois. Ce
  n'est pas une règle de refus.
- **Un export « dictionnaire »** généré à partir des définitions, que les consommateurs liraient
  à la place du YAML : par composant, le nœud, le hash d'expression, les bornes et le sens.
  Utile, éprouvé ailleurs, mais pas nécessaire à la v1 ; candidat d'un plan suivant.

## 14. Risques

| Risque | Effet | Mitigation |
|---|---|---|
| Le chemin `view` reste le seul utilisé | Des certificats faibles partout | D8 : niveau affiché ; 51.11 – 51.13 réduisent la part hors gabarit |
| Deux compilateurs dérivent | Atlas compare autre chose que ce que Skifer fabrique | D7 : gel, compilation par le moteur, comparaison continue |
| Un champ obligatoire ajouté après des exports réels | Exports existants invalides | Contrat v1 complet avant A1 ; `atlas-export/v1` ne fait que s'élargir ensuite |
| Le sens dépend d'une version de bibliothèque | Même définition, autre résultat | Versions dans la provenance et le certificat (51.15) ; comparaison relancée (51.14) |
| Une fixture réelle entre dans un dépôt public | Fuite de données d'un utilisateur | §6 : fixtures synthétiques, mesures hors dépôt, seuls des effectifs sortent |
| Des montages Groupe propres à chaque client | Maintenance qui explose | D5 : liste fermée, un test par montage |
| Le refus de `non_additive` sans jointure casse des modèles existants | Requêtes refusées après mise à jour | D3 limité d'abord aux modèles livrés par Atlas si la mesure le demande ; liste des modèles touchés dans le compte rendu |

## 15. Vérification

- Gate complet à chaque commit, dans chaque dépôt touché.
- A1 : la fixture reconstruite de 46.5 remplacée par une sortie réelle, mêmes assertions.
- C1 : un KPI réel comparé par Atlas avec le SQL compilé par le moteur, sur deux cibles dont
  DuckDB.
- D1 : un certificat expiré par une modification de la vue à métrique inchangée.

## 16. Constats lus, non exécutés — à rejouer en premier

| Constat | Vérifié par | Point |
|---|---|---|
| Aucun des 4 KPI de démonstration n'entre dans un pipeline (cardinalité, deux références à un KPI, ratio) | Lecture, confrontation | 51.11 |
| Atlas tronque au mois civil quand le calendrier ne définit que des trimestres | Lecture, confrontation | 51.1 |
| Une division est acceptée sous condition sur une cible et refusée sur une autre | Lecture, confrontation | 51.3 (verdicts), 51.12 |
| Les rules réelles d'un projet de démonstration sont des calculs de colonnes | Lecture ; mesurées par `50_rule_policy_measurement.md` | Hors périmètre |
| Atlas n'importe que deux modules de Skifer | Lecture par un pair, `skifer-atlas@c94f576` | 51.0 |
| Le garde SQL d'Atlas couvre les conditions, pas forcément `metrics` ni `having` | Question ouverte après skifer-atlas#226 | 51.2 |
| `additivity` absente traitée comme `additive` ; `non_additive` refusé seulement à travers une jointure | Lecture de `planner.py` ; confirmé par #270 | 51.7 |

## 17. Suivi

| Élément | État |
|---|---|
| Décisions D1 – D9 | Arbitrées le 9 décembre 2026 : recommandations retenues |
| Relecture du lab | **PASS avec trois changements** le 9 décembre 2026, intégrés : dénominateur de la complétude (§4, 51.3, 51.9), liste fermée des composants qui changent le sens (§4, 51.3, 51.14, 51.15), DuckDB parmi les cibles du jalon C1 (51.14, §15). Nuances retenues sur D4 (mesure en 51.11) et D9 (totaux visibles selon le droit à la liste des entités). Ajouts : fuseau exigé (51.5), pile des Plans 49 et 50 (§12), export dictionnaire (§13). Relecture élargie aux autres utilisateurs demandée |
| Actions 1 à 5 de la note de découpe de Skifer du 7 novembre | Largement livrées par le Plan 46 (ADR 0001, CODEOWNERS, frontières d'import, JSON Schema sémantique, recette Atlas). Correspondance : action 2 → 51.4 et 51.7 ; action 3 → JSON Schema du Plan 46 et 51.3 ; action 5 → 46.5 et 51.6 ; l'entrée attendue pour l'action 2 est livrée par skifer-atlas#270. Restes connus : protection de branche, règle des deux décisions en cas de divergence de KPI et seuils de passage de l'option A à l'option B, à vérifier dans l'ADR 0001 ; tests d'import en processus neuf ; déplacement de `agentic/resolver.py` sous `semantic/` avec ré-export de compatibilité |
| skifer-atlas#270 | Question 1 → D4 et 51.9 ; question 2 → 51.6 et 51.9 ; question 3 → 51.4, et dès maintenant par la lecture du run de l'issue sur skifer 4.2.0 |
| 51.3 | Livré : schéma atlas-export/v1, fixture, R1–R13 vérifiées par mutation, non appliquées par le moteur |
| 51.4 A et B | Livré. Le contrat élargi accepte le KPI mono-entité non monétaire de skifer-atlas#270. La seconde fixture vérifie les moyennes et les distincts quotidiens sur DuckDB, les refus avant SQL et l’effet de D3 sur le modèle original. Le pipeline de 51.9 B calcule désormais la relation de `n03`. |
| 51.5 | Livré : format calendrier unique à grains déclarés, fuseau exigé et manifeste pointant le fichier moteur |
| 51.7 | Livré : additivité explicite des modèles marqués Atlas et refus de `non_additive` au-dessus du grain déclaré, avec ou sans jointure |
| 51.8 A | Livrée : manifeste chargé à la demande, R8–R10 avant cache, `union_rows` par entité et refus de publication en metric view des métriques Atlas ou `non_additive` |
| 51.8 B | Livrée : en requête et en vue, un total `combine_results` vaut NULL si une entité attendue manque au groupe ou si un montant brut est NULL. Un filtre `in` restreint le périmètre aux entités demandées. |
| 51.8 C | Livrée. Une table par audience sur `single_provider`, avec contrôle du périmètre déclaré et des relations sources avant écriture. Les trois parties de 51.8 sont livrées. |
| Relecture externe du 9 décembre (deuxième passe) | Intégrée le 14 décembre 2026 : §2.2 scindé (utilisateur d'Atlas / système voisin), D4 rouvert (ligne de rang k), D5, D6 et D9 précisés ou corrigés, 51.9, 51.11 et 51.16 révisés, §12 et §13 complétés. D6 et D9 arbitrés par Julien le même jour. |
| 51.0 – 51.2 (`skifer-atlas`, plan Atlas 0047) | Fusionnés (skifer-atlas#294) : moteur `v4.2.0` et imports du moteur testés (51.0) ; calendrier fiscal à grains déclarés, plus de troncature au calendrier civil, ADR 0098 (51.1) ; garde SQL prouvé par emplacement (51.2). |
| 51.11 (script) | Script de mesure livré dans `skifer-atlas` (plan Atlas 0048), fusionné. La mesure du corpus réel reste à faire hors dépôt ; aucun chiffre n'entre ici. |
| 51.9 A et B | Livrés. A fournit l’opération fermée `keep_rank`. B relie le `last_value` du manifeste au pipeline par R14. La fixture de #270 calcule les six lignes de `n03` et retrouve les valeurs quotidiennes sur DuckDB sans vue SQL manuelle. |
| 51.9 C | Livré. C1 enregistre les comptes du run promu. C2 applique la clôture et le seuil à la requête selon la politique de certification. La preuve signale les couples incomplets. Les quatre parties A, B, C1 et C2 de 51.9 sont livrées. |
| 51.6 | Fusionné dans les deux dépôts. Skifer fournit le vérificateur R1–R15 (A), l’extension du projet pour la jointure vers `entites` (C) et la fixture issue de l’export réel avec ses assertions de valeurs (B). Côté Atlas, le plan 0049 livre `atlas export` et la référence DuckDB de l’espace miroir `contrat-moteur` (`d3a57c3`). |
| 51.15 A et B | Livrés. Le hash du contrat lie l’export, le niveau, la cible et la version du moteur. La recette publie le pont livré pour `revenu-net` `4.0.0` avec la version réelle de DuckDB. Janvier est autorisé en `enforce`, puis refusé avant SQL (`PROVENANCE_CHANGED`) après modification de la vue et mise à jour de son hash. Les tests couvrent aussi le calendrier et la version du moteur. La preuve affiche le niveau et la cible par source. |
| 51.16 | Implémenté dans Skifer. DuckDB et Spark mettent en quarantaine une sortie à laquelle manque une entité attendue. L’API locale et la CLI lisent les totaux du dernier run promu avec `control_totals:read`. La comparaison sous `contracts:read` rend `complete` ou `partial`. L’exemple 29 exerce les deux verdicts. |
| 51.17 | Livré dans Atlas (plan 0050, variante A — local, v1). `atlas certificate check` rend trois verdicts : certificat, définition et lecture. Le contrôle lit le registre du moteur en lecture seule et réexporte avec les mêmes `--schema` et `--entities` qu'`atlas export`. Il compte la sortie du KPI sous les droits du lecteur. La recette publie l'export frais d'un clone Atlas. Elle obtient « certifié, couverte, complète », puis « expiré » avec un autre schéma et « partielle » sans B. Databricks est testé contre un faux serveur. |
| 51.10 | Livré dans Atlas (plan 0051). `atlas export --variant` applique le périmètre de la déclinaison sur les sources, avant toute agrégation. Deux déclinaisons donnent les totaux de la comparaison Atlas (DE 43 415 990, ES 16 335 000) ; aucun export ne contient de `row_policy`. |
| 51.11 | Script des causes du gabarit livré dans Atlas (plan 0052) en plus du script du rang k (0048). Sur la démo : 8 documents sur 8 dans le gabarit, aucune cause. La mesure du corpus réel reste hors dépôt, au propriétaire. |
| 51.12 | Livré (A–D + correctifs de revue) : jointures à clés composées et cardinalité contrôlée avant écriture (`compile_join_checks`), dépendance certifiée `depends_on`, métrique `type: derived` (division non entière sur toute cible), les quatre KPI de démonstration exécutés sur DuckDB (140 / 90 / 70 / 0,5). |
| 51.13 | Livré : `calendar_period` (calendrier déclaré, et civil intégré sans fichier) dans le moteur, cast DATE identitaire vérifié ; Atlas (plan 0053) exporte par défaut les KPI du gabarit en pipeline strict, `--construction view` garde l'ancien chemin à l'octet. Parité vue / pipeline sur DuckDB. |
| 51.14 | Livré : `compile_export` dans le moteur ; la comparaison d'Atlas (plan 0054) exécute pré-contrôles et SQL du moteur et son propre SQL, signale les écarts sans choisir, n'exécute que le SQL du moteur sur Fabric et marque « à relancer » sur changement de version. Fabric : faux serveur en CI ; la sonde réelle demande le jeton du propriétaire. |
