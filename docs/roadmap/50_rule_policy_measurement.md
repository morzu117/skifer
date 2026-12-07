# Plan 50.4 — mesure de la politique statique des règles (partie A)

Mesure exécutée le 7 décembre 2026, avant tout branchement de la politique sur le lint ou
un chemin d'exécution. La commande utilisée est :

```bash
.venv/bin/python scripts/measure_rule_policy.py \
  examples tests ~/Projects/demo_sts/rules \
  --label examples --label tests --label demo_sts
```

## Méthode

`skifer.core.rule_policy` lit les fichiers Python en UTF-8 et parse leur AST. Il n'importe et
n'exécute aucun module du projet. Il recense les décorateurs `register_rule` et
`register_loader`, les enregistrements par appel, les lambdas et les fermetures directement
retournées par une fabrique inspectable. Les chaînes littérales qui contiennent une fixture
Python sont dédentées et reparsées récursivement. Les chaînes construites dynamiquement
(f-string ou concaténation avec une valeur calculée) ne sont pas comptées : leur source
complète n'existe pas dans l'AST du fichier mesuré.

La résolution suit les alias, les liaisons simples affectées une seule fois, les helpers du
même fichier et les fonctions importées depuis un fichier situé sous la racine du projet. Elle
s'arrête à huit appels et refuse un cycle. Les modules de la bibliothèque standard et
`pyspark` sont admis sans être importés. Une dépendance tierce sans source sous la racine rend
la règle invérifiable.

Les causes sont normalisées dans les agrégats en remplaçant les symboles entre apostrophes par
`<symbol>`. Aucune expression SQL ni donnée n'est recopiée.

## Séparation des cas volontairement invalides

Un résultat est classé « volontairement invalide » si, sans tenir compte de la casse :

1. le nom du fichier, le nom de la fonction enregistrée ou celui d'une fonction englobante
   contient `invalid`, `refused`, `bad` ou `raw_sql` ; ou
2. le fichier se trouve sous un composant de répertoire contenant `fixture`, puis sous un
   composant descendant contenant `invalid`, `refused`, `refuses`, `refusal`, `reject`,
   `rejection`, `bad` ou `raw_sql`.

Tout autre résultat est classé « légitime ». Cette règle est mécanique : elle place par
exemple une fonction conforme nommée `invalidate_rejected_order` dans les cas volontairement
invalides, et laisse l'exemple `source_unavailable` dans les cas légitimes parce que ni son
fichier ni sa fonction enregistrée (`len`) ne portent un des marqueurs retenus.

## Résultats

Les fermetures et les sources absentes sont des sous-comptes du dénominateur, pas des modes
d'enregistrement supplémentaires.

| Corpus | Dénominateur | Règles décorées | Règles par appel | Loaders décorés / par appel | Fermetures résolues | Sans source | Légitimes C / SQL / U | Invalides C / SQL / U |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| `examples/` | 8 | 6 | 1 | 1 / 0 | 0 | 1 | 6 / 0 / 1 | 1 / 0 / 0 |
| `tests/` | 58 | 47 | 8 | 3 / 0 | 1 | 2 | 36 / 9 / 1 | 4 / 3 / 5 |
| `demo_sts/rules` | 15 | 14 | 0 | 1 / 0 | 0 | 0 | 14 / 0 / 0 | 1 / 0 / 0 |
| **Total** | **81** | **67** | **9** | **5 / 0** | **1** | **3** | **56 / 9 / 2** | **6 / 3 / 5** |

`C` signifie `compliant`, `SQL` signifie `rule.raw_sql` et `U` signifie
`rule.unverifiable`.

Re-mesure après durcissement de l'analyseur : `examples/` et `demo_sts/rules` sont
inchangés ; dans `tests/`, le dénominateur passe de 45 à 58 avec la copie des dix sondes et
trois fixtures littérales supplémentaires, et les verdicts légitimes passent de `34 / 0 / 0`
à `36 / 9 / 1` tandis que les cas invalides passent de `4 / 2 / 5` à `4 / 3 / 5`. Les neuf
nouveaux verdicts SQL légitimes ferment les chemins `getattr` littéral, référence à `expr`,
constante texte et méthode en milieu de chaîne ; le nouveau cas invérifiable est le sondage
explicite de `getattr` dynamique.

### Motifs agrégés

| Groupe | Verdict | Cause normalisée | Nombre |
|---|---|---|---:|
| Légitime, examples | `compliant` | corps inspectable | 6 |
| Légitime, examples | `rule.unverifiable` | source non inspectable pour le callable enregistré | 1 |
| Invalide, examples | `compliant` | corps inspectable | 1 |
| Légitime, tests | `compliant` | corps inspectable | 35 |
| Légitime, tests | `compliant` | fermeture produite et inspectable | 1 |
| Invalide, tests | `compliant` | corps inspectable | 4 |
| Légitime, tests | `rule.raw_sql` | référence à l'appelable SQL `expr` | 5 |
| Légitime, tests | `rule.raw_sql` | référence à un appelable `selectExpr` ou `sql` | 2 |
| Invalide, tests | `rule.raw_sql` | prédicat texte passé à `filter` ou `where` | 2 |
| Légitime, tests | `rule.raw_sql` | prédicat texte passé à `filter` ou `where` | 2 |
| Invalide, tests | `rule.raw_sql` | référence à l'appelable SQL `expr` | 1 |
| Invalide, tests | `rule.unverifiable` | source non inspectable pour le callable enregistré | 2 |
| Invalide, tests | `rule.unverifiable` | appel tiers sans source inspectable | 2 |
| Invalide, tests | `rule.unverifiable` | cycle en suivant une chaîne de helpers du projet | 1 |
| Légitime, tests | `rule.unverifiable` | accès dynamique à un attribut | 1 |
| Légitime, demo_sts | `compliant` | corps inspectable | 14 |
| Invalide, demo_sts | `compliant` | corps inspectable | 1 |

## Règles légitimes jugées invérifiables

| Corpus | Fichier relatif | Règle | Motif |
|---|---|---|---|
| `examples/` | `19_rule_optimizer/run.py` | `source_unavailable` | callable enregistré `len`, sans source inspectable dans le projet |
| `tests/` | `test_rule_policy.py` | `dynamic` | accès dynamique à un attribut par `getattr` |
| `demo_sts/rules` | — | — | aucune |

Pour `demo_sts`, seuls le chemin relatif et le motif auraient été publiés si un cas avait été
trouvé ; aucun code du projet externe n'a été recopié.

## Confrontation au recensement grossier du §2.2

Le recensement grossier annonçait 37 fonctions décorées : 6 dans `examples/`, 17 dans
`tests/` et 14 dans `demo_sts`. La mesure statique retrouve exactement les 6 et 14 règles
décorées des deux corpus stables. Elle trouve 47 règles décorées dans le corpus de tests
actuel. Ce corpus a évolué depuis le recensement : il contient notamment quatre fixtures du
Plan 50.0 et les tests du présent analyseur. La nouvelle mesure inclut aussi les fonctions
imbriquées et les fixtures en chaînes littérales que le recensement grossier déclarait hors de
son champ.

Au-delà des décorateurs, l'analyseur trouve 9 enregistrements de règles par appel : 1 dans les
exemples et 8 dans les tests. Parmi eux, une fermeture enregistrée est résolue et trois
callables sont sans source inspectable. Avant les tests ajoutés ici, les corpus du dépôt
retrouvent les quatre enregistrements par appel et l'enregistrement de `len` cités au §2.2.
Les vingt projections fabriquées par fermeture mentionnées dans ce paragraphe ne sont pas des
enregistrements `RuleRegistry` selon le périmètre fixé pour cette mesure ; elles ne sont donc
pas ajoutées au dénominateur. Une fermeture directement passée à un appel d'enregistrement est
en revanche comptée, comme le montre le sous-compte ci-dessus.

## Limites de résolution de la v1 observée

- Les sources Python construites à l'exécution, notamment les f-strings de fixtures, ne sont
  pas reconstituées ni multipliées selon leurs paramètres.
- Une fabrique n'est résolue que si son corps inspectable retourne directement une fonction
  interne ou une lambda ; les retours conditionnels et les chaînes de fabriques restent hors
  de cette résolution.
- La résolution de modules cherche des fichiers `.py` ou `__init__.py` sous la racine du
  projet et son répertoire `src/`. Elle ne reproduit pas `sys.path`, les namespace packages,
  les imports étoilés ou les réexports dynamiques.
- L'inférence de `Column` couvre les constructeurs PySpark, les comparaisons, l'arithmétique,
  les accès par indice et les méthodes enchaînées sur une expression déjà reconnue. Elle ne
  constitue pas un moteur général d'inférence de types Python.
- Les appels de la bibliothèque standard et de PySpark sont admis comme frontières connues ;
  leur implémentation n'est pas ouverte. Les autres dépendances externes appelées sont
  invérifiables.
- Un cycle de helpers ou une profondeur de résolution supérieure à huit produit explicitement
  `rule.unverifiable`.

Cette page publie uniquement la mesure et les limites observées. Elle ne fixe pas le périmètre
du refus strict de la partie B.
