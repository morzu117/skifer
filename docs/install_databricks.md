# Installing Skifer on Databricks

The Skifer pipeline runtime is published on PyPI as `skifer-engine`; Databricks platform
helpers are available with `skifer-databricks[services]`. The bare package installs the SQL DB-API driver. No token or manually built wheel is needed.

## Prerequisites

- A Databricks workspace
- A running cluster on Databricks Runtime 13.3 LTS or later: Skifer requires Python 3.10, and
  earlier runtimes ship Python 3.9
- Outbound access to PyPI from the cluster

> **Which package to install**: a Databricks Runtime already ships PySpark and Delta. Install plain
> `skifer-engine` there, so the runtime's own versions are left untouched. Use
> `skifer-engine[spark]` only for local development, where PySpark and Delta have to come from PyPI.

---

## Option 1 — Cluster-level installation (recommended)

Installing at the cluster level makes the library available to every notebook attached to that
cluster, with no `%pip install` line in the notebooks themselves.

1. In your workspace, go to **Compute** in the left sidebar.
2. Click your cluster name.
3. Open the **Libraries** tab.
4. Click **Install new**.
5. Select **PyPI** as the source.
6. Enter `skifer-engine` as the package name, or `skifer-engine==4.2.0` to pin a version.
7. Click **Install**.
8. **Restart the cluster** for the library to take effect.

Once the cluster restarts, the library status shows **Installed** and you can import it from any
attached notebook:

```python
from skifer import SkiferEngine, RuleRegistry
```

---

## Option 2 — Notebook-level installation

If you cannot modify the cluster configuration, install from a notebook cell instead:

```python
%pip install skifer-engine
dbutils.library.restartPython()
```

To pin a version:

```python
%pip install skifer-engine==4.2.0
dbutils.library.restartPython()
```

> **Attention** : `%pip install` restarts the Python kernel. Put it in the first cell of the
> notebook, before any other import, and re-run the cells below it afterwards.

---

## Verifying the installation

```python
import skifer

print(skifer.__version__)   # e.g. 4.2.0
```

---

## Optional dependencies

Skifer declares optional dependency groups. Install them as extras rather than one package at a
time, so version constraints stay consistent:

| Feature | Install |
|---|---|
| SQL warehouse DB-API driver | `skifer-databricks` |
| Databricks workspace API (SQL warehouses, materialized views) | `skifer-databricks[services]` |
| LLM — OpenAI | `skifer[llm-openai]` |
| LLM — Anthropic | `skifer[llm-anthropic]` |
| LLM — Google Gemini | `skifer[llm-google]` |
| PDF export | `skifer[semantic-pdf]` |
| Full semantic layer | `skifer[semantic-full]` |
| Read-only MCP server | `skifer[mcp]` |
| Runtime tracing | `skifer[tracing]` |
| Model Serving deployment | not on a cluster — see below |

Combine them in one install:

```python
%pip install "skifer-databricks[services]" "skifer[llm-anthropic]"
dbutils.library.restartPython()
```

The same names work in the cluster **Libraries** tab, in the PyPI package field.

Do not install `skifer-databricks[serving]` on a cluster: it adds `databricks-connect`, which must
not sit next to the runtime's own PySpark. That extra is for the serving endpoint; from a notebook,
install `skifer-engine "skifer-databricks[services]" "mlflow>=3,<4" "openai>=1.0"` instead. See
[Skifer behind a Databricks supervisor](databricks_supervisor.md).

---

## Pre-release builds

Every push to `main` publishes a build to TestPyPI. To install one:

```python
%pip install --index-url https://test.pypi.org/simple/ \
             --extra-index-url https://pypi.org/simple/ skifer-engine
dbutils.library.restartPython()
```

The second index is required: Skifer's dependencies live on PyPI, not on TestPyPI.

---

## Troubleshooting

**`ModuleNotFoundError: No module named 'skifer'`**
→ The cluster was not restarted after a cluster-level install. Restart it and reattach the notebook.
After a notebook-level install, check that `dbutils.library.restartPython()` actually ran.

**Library status shows `Failed` in the cluster Libraries tab**
→ Most often the cluster has no outbound access to PyPI. Check with your workspace administrator,
who may need to configure an internal package mirror.

**`skifer.__version__` reports an unexpected version**
→ Two installs are shadowing each other, typically a cluster-level library plus a notebook-level
`%pip install`. Remove one of the two.

**Spark or Delta errors right after installing `skifer-engine[spark]` on a cluster**
→ That extra pulls PySpark and Delta from PyPI and overrides the runtime's own versions. Install
plain `skifer-engine` on Databricks instead.
