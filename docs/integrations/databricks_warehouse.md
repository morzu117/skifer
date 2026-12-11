# Databricks SQL warehouse

Install `skifer-databricks` for the SQL driver and connector. Add `skifer` for
governed semantic queries. The application opens the DB-API connection, selects
the Unity Catalog catalog and schema, and closes the connection after use.

```python
from skifer.databricks.warehouse import DatabricksWarehouseConnector

connector = DatabricksWarehouseConnector(connection, catalog="workspace", schema="analytics")
result = connector.execute_sql_with_metadata("SELECT 1 AS n")
rows = connector.fetch_rows(result.dataframe, limit=1)
```

For a statement returning rows, `fetch_rows` consumes and closes the cursor.
Close `result.dataframe` directly when discarding the result. The driver supplies
`result.statement_id` when a server operation ID is available. Pass the connector
to `SemanticEngine.from_backend()` for governed reads. [Semantic layer](../semantic.md)

## Warehouse qualification

On 8 December 2026 the Serverless Starter Warehouse 2X-Small ran the connector
suite with SQL driver 4.10.0. The final live run recorded 76 passes, seven skips
for unsupported write modes, and zero remaining test objects.

| Operation | Measured on this warehouse |
|---|---|
| Governed reads | The Board model applied row policy for two tenants. The 39 parity cases compared warehouse SQL with both local Spark SQL and Spark DataFrames. |
| Catalog and views | Catalog inspection and ordinary view creation, replacement and readback passed. A failed replacement preserved rows and schema. View DDL requires execution outside a caller transaction. |
| Table publication | The connector refuses append and overwrite before mutation. Native writes produced Delta tables, but the warehouse refused replacement DDL and refused INSERT on the default Delta table inside a caller transaction. Participation for catalog-managed tables remains unmeasured. |
| Certified publication | No warehouse publisher has qualified for this operation. |

The repository records server statement IDs, the failed-transaction probes and
the replay command in `docs/roadmap/49_warehouse_qualification.md`. For the
capabilities of each publisher, see [Packaging and connector contract](../packaging.md#qualified-operations-by-surface).
