# skifer-databricks

`skifer-databricks` is the Databricks platform wheel for Skifer. The bare package provides Unity Catalog mirroring, metric-view translation and query-history access, but it no longer installs MLflow, OpenAI, Databricks Connect or the pipeline execution engine. Install Model Serving with `skifer-databricks[serving]` or `skifer[serving]`. Installing `skifer-databricks` alone for serving is therefore no longer supported.

## Install by platform

| Platform | Command |
|---|---|
| Databricks (notebook, job, Databricks Connect) or local Spark + Delta | `pip install 'skifer[spark]'` |
| Databricks Model Serving (Genie supervisor, serving endpoint) | `pip install 'skifer-databricks[serving]'` or `pip install 'skifer[serving]'` |
| DuckDB | `pip install skifer-duckdb` |
| Snowflake | `pip install skifer-snowflake` |
| Governed layer without the execution engine (semantic layer, MCP server, local API) | `pip install skifer` |
| SQL compiler and dialect rendering only | `pip install 'skifer-core[dialects]'` |

Local Spark needs a Java runtime (JDK 8–17); Databricks and Databricks Connect do not.

## Learn more

- Documentation: https://morzu117.github.io/skifer
- Source, examples and changelog: https://github.com/morzu117/skifer
