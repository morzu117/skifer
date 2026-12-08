# skifer-databricks

`skifer-databricks` is the Databricks platform wheel for Skifer. Its base installation provides the Databricks SQL DB-API driver and the Skifer language core with SQL dialect support.

## Install by platform

| Use case | Install |
|---|---|
| Databricks (notebook, job, Databricks Connect) or local Spark + Delta | `pip install 'skifer[spark]'` |
| Workspace services, query history, Unity Catalog mirroring and metric views | `pip install 'skifer-databricks[services]'` or `pip install 'skifer[databricks]'` |
| Databricks Model Serving and Genie supervisor | `pip install 'skifer-databricks[serving]'` or `pip install 'skifer[serving]'` |
| DuckDB | `pip install skifer-duckdb` |
| Snowflake | `pip install skifer-snowflake` |
| Governed layer without the execution engine (semantic layer, MCP server, local API) | `pip install skifer` |
| SQL compiler and dialect rendering only | `pip install 'skifer-core[dialects]'` |

Local Spark needs a Java runtime (JDK 8–17).

The `services` extra adds the governed Skifer layer and the Databricks SDK. The `serving` extra includes those dependencies and adds MLflow, OpenAI, Databricks Connect and the bare Skifer engine. Databricks Connect supplies the Spark runtime.

**Migration.** If you previously installed the bare wheel for workspace or Unity Catalog helpers, change your requirement to `skifer-databricks[services]`. For Model Serving, use `skifer-databricks[serving]`.

## Learn more

- Documentation: https://morzu117.github.io/skifer
- Source, examples and changelog: https://github.com/morzu117/skifer
