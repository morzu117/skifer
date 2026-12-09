# The authoring kit on DuckDB and local Spark

From a development checkout with the DuckDB connector, Spark runtime and Java
installed, run `python examples/28_authoring_kit/run.py`. The example generates
a project in a temporary directory, prepares its two orders with the supplied
script, and copies that table into a local Spark warehouse. Both connectors
check and execute the generated pipeline with its original ACTIVE filter. The
[public quick start](../../README.md#quick-start-with-the-authoring-kit) shows
how editing the filter changes the result.

## What you should see

```text
DuckDB: [{'order_id': 1, 'amount': 12}]
Spark: [{'order_id': 1, 'amount': 12}]
```
