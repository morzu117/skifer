# 27 — Fabric T-SQL hors ligne

**Ce que montre l'exemple :** un pipeline d'agrégation réaliste est compilé vers la cible
unique `fabric`, avec les identifiants T-SQL entre crochets. Le rapport expose les conditions
non prouvées sur un Warehouse, puis la matrice refuse `op:split` et la garde de rendu refuse un
motif `contains:[x]` dont les crochets changent de sens en T-SQL. Aucun pilote, connecteur,
compte ou accès réseau n'est utilisé.

## Run it

Installer le rendu de dialectes si nécessaire, puis lancer :

```bash
pip install 'skifer-core[dialects]'
python examples/27_fabric_tsql/run.py
```

## What you should see

```text
Fabric T-SQL (compiled offline, not executed):
WITH [ord] AS (SELECT * FROM [Sales].[Orders]
Fabric capabilities:
  agg:count: conditional — parity not executed against a Fabric Warehouse
  agg:sum: conditional — T-SQL SUM over an INT expression returns INT and raises on overflow; Spark returns BIGINT
  op:round: conditional — Spark rounds a DOUBLE half-up on its decimal representation; T-SQL ROUND over FLOAT operates on the binary floating-point value
  Totals: supported=0, conditional=6, refused=0
Matrix refusal (op:split): Capabilities refused for 'fabric': 'op:split': T-SQL has no indexable SPLIT scalar function
Render-guard refusal (contains:[x]): Construction 'LIKE pattern' is not allowed for target 'fabric'.
No Fabric Warehouse connection was opened.
```

Les lignes abrégées ci-dessus sont vérifiées comme fragments de la sortie par
`tests/test_examples.py`. `run.py` ajoute des assertions sur le rendu entre crochets, les motifs
de la matrice et les deux erreurs nommées.

## Limite de la preuve

Compiler le T-SQL et le reparcourir avec la garde prouve seulement sa forme hors ligne. Cela ne
prouve ni son acceptation par Microsoft Fabric Warehouse, ni la parité des valeurs. Aucune
capacité `fabric` ne devient `Supported` avant le run réel du Plan 48.9.

La cible, le connecteur non publié et leurs limites sont documentés dans
[l'intégration Fabric](../../docs/integrations/fabric.md).

## Next

La page [Microsoft Fabric — cible T-SQL et connecteur hors ligne](../../docs/integrations/fabric.md)
détaille la garde, la matrice, le connecteur non publié et les hypothèses que le run réel devra
lever.
