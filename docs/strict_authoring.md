# Strict authoring and migration

Skifer is strict by default. When `allow_raw_sql` is absent or `false`, author-authored
executable SQL is rejected before the engine creates a namespace, resolves or clones a sandbox
table, reads a source, stages certified data, writes a table, or issues DDL. This applies to every
engine entry, including split and union patterns, materialized and streaming tables, preloaded
DataFrames, selected Python rules and loaders, and direct monitor calls.

## Diagnose and inventory

A refusal identifies the policy code, file, grammar path, reason, and migration. For example:

```text
authoring.raw_sql — schemas/silver/orders.yaml, select_final[1].ops[0] — expr is not allowed in strict mode. Use a catalogue operation, or a Column rule on a Spark runtime.
```

Inventory a project before changing it:

```bash
skifer lint
skifer lint --json
```

`skifer lint [ROOT]` does not import project code, start Spark, or connect to a platform. Exit code
`0` means the inventory is clean, `1` reports findings, and `2` means the invocation or project
configuration could not be used.

In project Python files, including helper modules and Python notebook cells, `script.raw_sql`
reports statement-shaped strings such as `query = "SELECT id FROM orders"` at their definition.
It skips leading SQL comments and ignores docstrings. It also reports string arguments to
`.sql()`, `.execute()`, `expr()` and `selectExpr()`, and a string or bytes literal, f-string, or string concatenation used as the
first argument to `.filter()` or `.where()`. Registered rule bodies have their own rule checks.
Move the query into a pipeline YAML. For example, replace `df.filter("amount > 0")` with
the typed filter `amount:greater_than:0` or use a Column predicate in a registered rule.

These script findings are errors by default. They become warnings only if the project declares
at least one environment and every declared environment explicitly sets the boolean
`allow_raw_sql: true`, regardless of `default_env`.

For projects created by `skifer init`, the lint compares the provider keys recorded in
`.skifer/init.json` with the `providers` mapping in `config.yaml`. A missing key produces
a `config.provider_removed` warning and, on its own, exit code `0`. Restore the named provider
or run `skifer init --update` to identify a conflict in an edited `config.yaml`. You can add
your own providers freely. Older manifests gain the provider list on the next successful update.

## Migrate each author-SQL gate

| Legacy gate | Strict migration |
|---|---|
| `expr:` in `select_final`, `fields`, or an operation branch | Use the equivalent operation from the closed catalogue. If the transformation genuinely needs Spark, use a statically verifiable Python rule that returns `Column` expressions. |
| Filter operator `sql` | Use a typed filter operator such as `equals`, `less_than`, `between`, `in`, or `is_null`. The same rule applies to `filter_groups`, post-join `where`, and `having`. |
| `observability.custom_checks[].sql` | Declare the violating rows with `violations` and an inclusive `max_violations`. Review the migration manually: an old `expect: 3` means exact scalar equality and must never be converted automatically to `max_violations: 3`. |
| `filter_expr` passed to `load_generic_explode_union` | Use the loader's declarative `filter` argument. It uses the normal filter grammar and still runs before array explosion. |
| Free-text materialized-view `schedule` | Use `{every: 6, unit: hours}` or `{cron: "0 0 6 * * ?", timezone: Europe/Paris}`. |

For arithmetic, rewrite `[amount, net, ["expr:amount * (1 - margin_rate)"]]` as
`[amount, net, ["calc:amount * (1 - margin_rate)"]]`. Use bare column identifiers,
decimal numbers, `+`, `-`, `*`, `/`, parentheses and unary minus (512 characters and
32 levels maximum). Functions, aggregates, casts, `CASE`, modulo, integer division,
concatenation and nonnumeric literals are outside this grammar. Rename colliding column
names before combining them in a calculation.

A filter compares in the column's type, whatever its form: compact string, entry, or mapping.
Skifer renders filter values as text literals on compiled SQL and the Spark DataFrame path,
then the engine converts them to the column's type. The one exception is a YAML number with a
decimal point in an entry or a mapping (`value: 9.5`): it stays numeric, because converting it to
an integer column's type would round the bound. Write such a bound in one of these two forms. A
compact string (`amount:greater_than:9.5`) or a quoted value carries no type and stays text: on an
integer column Spark raises and DuckDB rounds. On a text column, quote the value. The definition hash of a materialized view whose
entry-form filter carries a YAML number changes once after this rule is adopted, so that view is
recreated once. See [Data observability](observability.md#configurable-checks-via-observability-section).
Python booleans render as `'true'` or `'false'` because Spark, DuckDB, Snowflake, and T-SQL all convert these text literals to booleans.

## Temporary operator waiver

The migration escape hatch is the boolean `allow_raw_sql: true` at the root of the active
operator-controlled environment in `config.yaml`:

```yaml
environments:
  dev:
    allow_raw_sql: true
```

The key must be a boolean. Pipeline YAML, `params`, widgets, and API requests cannot grant the
waiver. Every affected run emits one `FutureWarning` with the number of author-SQL gates it used.
Pure functions expose their own explicit `allow_raw_sql=True` keyword where documented.

The waiver restores only legacy authoring syntax. It never grants a target capability: for
example, DuckDB still refuses a pipeline requiring `'op:expr'` before resolving a source or
publishing a table.
