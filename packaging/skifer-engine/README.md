# skifer-engine

`skifer-engine` is the pipeline runtime of Skifer: it owns `SkiferEngine`, execution context, pipeline patterns, rule planning and sandbox resolution, with built-in loaders, streaming tables and materialized-view writes. Databricks Runtime provides PySpark and Delta, so install bare `skifer-engine` there; for a local PySpark and Delta runtime, install `skifer-engine[spark]`.

## Install by platform

| Platform | Command |
|---|---|
| Databricks Runtime notebook or job | `pip install skifer-engine` |
| Local Spark + Delta | `pip install 'skifer[spark]'` |
| Databricks Model Serving (Genie supervisor, serving endpoint) | `pip install 'skifer[serving]'` |
| DuckDB | `pip install skifer-duckdb` |
| Snowflake | `pip install skifer-snowflake` |
| Governed layer without the execution engine (semantic layer, agents, observability) | `pip install skifer` |
| MCP server | `pip install 'skifer[mcp]'` |
| Local API | `pip install 'skifer[api]'` |
| SQL compiler and dialect rendering only | `pip install 'skifer-core[dialects]'` |

Local Spark needs a Java runtime (JDK 8–17); Databricks and Databricks Connect do not.

## Learn more

- Documentation: https://morzu117.github.io/skifer
- Source, examples and changelog: https://github.com/morzu117/skifer
