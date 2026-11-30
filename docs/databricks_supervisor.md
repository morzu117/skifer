# Skifer behind a Databricks supervisor

Genie answers open questions over tables. Skifer answers the questions whose figures must be
official: it only knows the metrics declared in the semantic models, refuses what it cannot
resolve, applies the certification gate, and returns evidence with every answer. This page
deploys the Skifer agent on Model Serving and puts it next to a Genie space behind an Agent
Bricks supervisor, which routes each question to one or the other.

```text
                       ┌── Genie space ─── certified Gold tables only (exploration)
user ── supervisor ────┤
                       └── Skifer endpoint ─ semantic models, certification gate, evidence (KPIs)
```

> **Not yet validated on a workspace**: every step below is tested up to MLflow. Two points
> depend on the Databricks product and have not been checked yet: that the supervisor accepts a
> custom `ResponsesAgent` endpoint as an agent, and how long the endpoint takes to start. Check
> the first one before anything else; without it the endpoint still works on its own, from a
> notebook, an app or the Playground.

## 1. Prerequisites

- **Serverless compute** enabled on the workspace. The endpoint reads tables through
  Databricks Connect serverless: Model Serving gives a container no Spark of its own.
- **A chat endpoint** the agent calls to turn a question into a semantic query, for example a
  Foundation Model API endpoint. Skifer has no default model; the endpoint name is given at
  log time.
- **Certified publication** running for the Gold tables the agent reads (see
  [End-to-end Governance](governance.md)), so that the certification store in
  `<catalog>._skifer_certification` has something to say. The endpoint resolves that schema
  against the environment's catalog, never against the session's current catalog.
- **UC tags** turned on in the production environment, so Genie can be limited to the same
  certified tables:

```yaml
environments:
  prod:
    catalog: main
    semantic_certification_policy: enforce   # or warn while migrating
    uc_certification_tags: true              # tag each table on promotion
```

With `uc_certification_tags: true`, every promotion runs
`ALTER TABLE … SET TAGS ('certification' = 'CERTIFIED', 'contract_version' = …)` on the target.
A tagging failure (usually a missing `APPLY TAG` privilege) is logged as a warning and never fails
the publication. The tags are a snapshot taken at promotion: a certification that later expires
through `semantic_certification_max_age` keeps its tag, and only the Skifer endpoint enforces the
expiry.

- **A Skifer release that contains `SkiferResponsesAgent`.** The serving distribution is
  `skifer-databricks[serving]`; it includes bare `skifer-engine`, while Databricks Connect
  supplies PySpark. `log_agent` reaches that distribution through the retained compatibility
  requirement `skifer[serving]==<installed version>`. A development install reports the version
  of its last release, which may predate the agent; until the release is published, pass
  `pip_requirements` pointing at installable wheels or at the direct serving distribution.

## 2. Log and register the agent

From a Databricks notebook, install the engine and Databricks platform wheel with MLflow and the
OpenAI client, **without** the `serving` extra: that extra adds `databricks-connect`, which must not
sit next to the cluster's own PySpark. The extra is for the endpoint, which `log_agent` declares.

```python
%pip install skifer-engine skifer-databricks "mlflow>=3,<4" "openai>=1.0"
dbutils.library.restartPython()
```

```python
import mlflow
from skifer.serving import log_agent

mlflow.set_registry_uri("databricks-uc")

with mlflow.start_run():
    info = log_agent(
        "config.yaml",
        "semantic",
        llm_endpoint="databricks-meta-llama-3-3-70b-instruct",
        registered_model_name="main.agents.skifer",
        example_question="Quel est le CA par région ?",
    )
```

`log_agent` ships `config.yaml` and the semantic models directory as artifacts, writes the chat
endpoint into the model configuration, and declares it as a resource (plus `warehouse_id=` when
the models use a SQL warehouse). **MLflow calls the agent once while logging**: the hub is built
on the notebook's session and the example question is really asked, so a wrong path, a missing
model or an unreachable chat endpoint fails here rather than on the endpoint.

The notebook needs neither `DATABRICKS_HOST` nor `DATABRICKS_TOKEN`: without them, the chat
endpoint is called with the notebook's own credentials. Any chat endpoint of the workspace works;
the Claude 5.5 endpoints refuse a `temperature` parameter, and the provider drops it after the first
refusal.

From a laptop, `scripts/deploy_to_databricks.py` does the same through Databricks Connect
serverless; install `skifer-databricks[serving]` there. It includes bare `skifer-engine`;
never add `skifer-engine[spark]` to this environment:

```bash
export DATABRICKS_SERVERLESS_COMPUTE_ID=auto
python scripts/deploy_to_databricks.py \
    --llm-endpoint databricks-meta-llama-3-3-70b-instruct \
    --registered-name main.agents.skifer
```

## 3. Create the serving endpoint

Serve the registered model (*Serving → Create serving endpoint*, or `databricks.agents.deploy`)
with these environment variables:

| Variable | Value |
|---|---|
| `DATABRICKS_SERVERLESS_COMPUTE_ID` | `auto` — Spark through Connect serverless |
| `DATABRICKS_HOST` | the workspace URL |
| `DATABRICKS_TOKEN` | `{{secrets/<scope>/<key>}}`, a token of a principal that can read the Gold tables and the certification schema |

The hub is built once per replica, at start, and reused by every request. Test the endpoint in
the Responses format:

```bash
curl -X POST "$DATABRICKS_HOST/serving-endpoints/<endpoint>/invocations" \
  -H "Authorization: Bearer $DATABRICKS_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"input": [{"role": "user", "content": "Quel est le CA par région ?"}]}'
```

The answer text is in `output[0].content[0].text`, the evidence in
`custom_outputs.skifer.evidence`. The text is Markdown, which the Playground and the supervisor
render: a KPI shows the metric's `label` (else its `description`, when short) and a French-formatted
value, a breakdown is a Markdown table of at most 30 rows — a time axis in chronological order,
anything else ranked by its first measure, since the query has no `ORDER BY` — and a
**Provenance** block lists the sources, the weakest certification and the freshness. Filter values
never appear in it.

A client may declare who is asking in `custom_inputs` (`consumer_id`, `user_id`, `trace_id`);
those values feed logs and traces, never an authorization, and `scopes` is ignored.

## 4. Limit the Genie space to certified data

**Recommended: metric views (Plan 42).** `SemanticEngine.publish_metric_views()` publishes each
semantic model as a Unity Catalog metric view — the same dimensions and measures Skifer computes,
gated by certification. Add only these views to the Genie space, and Genie answers with Skifer's own
definitions instead of raw tables it reaggregates itself. See
[Genie on metric views](genie_metric_views.md) for the publication step and its limits.

**Without metric views, limit Genie to the certified Gold tables directly.** This query lists them:

```sql
SELECT catalog_name, schema_name, table_name
FROM main.information_schema.table_tags
WHERE tag_name = 'certification' AND tag_value = 'CERTIFIED'
ORDER BY schema_name, table_name;
```

Genie and Skifer then read the same tables, and a figure Genie shows can be cross-checked against
the Skifer answer — but Genie still writes its own SQL over them, so it can compute a metric
differently from Skifer.

## 5. Wire the supervisor

In Agent Bricks, create a supervisor and attach the Genie space directly (`tool_type: genie_space`).
**The Skifer endpoint cannot be attached the same way**: as of this writing, `serving_endpoint` is
listed as an allowed `tool_type` value by the CLI and SDK, but neither actually has a spec field
for it — `create-tool` fails server-side with `"Tool spec must be provided"` whatever key is tried
(checked against `databricks-sdk` 0.152.0 and 0.153.0; confirmed against the CLI's own JSON schema,
not just its client-side validation). Verified live on this workspace in Plan 41.9.

**Workaround: a Unity Catalog SQL function wrapping `ai_query`, attached as `tool_type: uc_function`.**
`ai_query` against a custom `ResponsesAgent` endpoint only accepts a plain `STRING` request — passing
a `STRUCT` matching the endpoint's own `{"input": [...]}` shape is rejected
(`only the following types are supported: STRING`). Databricks adapts the plain string into the
endpoint's expected request from its logged MLflow signature. The function calls `ai_query` once,
aliased, so a single question is a single call to the endpoint (and to its own chat endpoint inside
`AgenticHub`) rather than twice:

```sql
CREATE OR REPLACE FUNCTION <catalog>.<schema>.ask_skifer(question STRING)
RETURNS STRING
COMMENT 'Official figures: KPIs, revenue, volumes, every metric defined in the semantic layer.
Refuses an invented metric and returns the evidence behind each figure. Use whenever a number
will be reported or compared.'
RETURN (
  SELECT COALESCE(ai_response.errorMessage, ai_response.result)
  FROM (SELECT ai_query('<skifer-endpoint-name>', question, failOnError => false) AS ai_response)
)
```

```bash
databricks supervisor-agents create-tool supervisor-agents/<id> skifer_kpi --json '{
    "tool_type": "uc_function",
    "description": "Official figures: KPIs, revenue, volumes and every metric defined in the
      semantic layer. Answers only with certified data. Use it whenever a number will be reported
      or compared.",
    "uc_function": {"name": "<catalog>.<schema>.ask_skifer"}
}'
databricks supervisor-agents create-tool supervisor-agents/<id> genie_exploration --json '{
    "tool_type": "genie_space",
    "description": "Free exploration of the certified Gold tables: listing, filtering, ad-hoc
      breakdowns and questions no defined metric covers.",
    "genie_space": {"id": "<genie_space_id>"}
}'
```

The function loses `custom_outputs.skifer.evidence` — `ai_query` only surfaces the top-level text —
so the supervisor's answer carries the figure and the provenance block already embedded in that
text (source dataset, certification status), not the full evidence structure. A client that needs
the full evidence record still calls the Skifer endpoint directly (section 3), bypassing the
supervisor.

## 6. Verify

Run these checks after each deployment:

1. A KPI question sent to the endpoint returns `custom_outputs.skifer.evidence` with a
   `sql_hash` and the certification of each source.
2. A question about a metric that no model defines is refused, with suggestions, and no SQL is
   run.
3. With `semantic_certification_policy: enforce`, a question over a table without a `CERTIFIED`
   record is refused.
4. Through the supervisor, a KPI question goes to Skifer and an exploration question goes to
   Genie.
5. The first request after the endpoint scales from zero answers within the client's timeout.

## What the fallback agent adds to Genie

Behind the supervisor, a KPI question that no semantic model covers used to end in a refusal.
With `candidate_fallback` set on the endpoint's environment, the Skifer endpoint can answer it
too. Its answer starts with `> Réponse non certifiée — calculée hors du semantic layer, à
valider.`, and the evidence marks the metric `CANDIDATE`. See
[Metric candidates](metric_candidates.md).

| | Genie | Skifer, fallback `on` |
|---|---|---|
| Uncovered question | SQL generated over the tables of the space | a `schema_dict` in the pipeline grammar, validated against the knowledge index and the domain graph, compiled by Skifer; the model never writes the executed SQL |
| Trust signal | none beyond the space's table list | « non certifiée » in the text, `CANDIDATE` in `custom_outputs["skifer"]`, the sources' certification gate still applied |
| Memory | none | the same need asked again is one candidate with a growing request count, judged by `candidates validate` and arbitrated by a human |
| Path to certified | none | level 1 view and metric view (Genie can read the metric view), then the level 2 pull request |

**Start with `shadow`.** The supervisor keeps receiving the certified answer or the refusal,
and the candidates accumulate for review. Move to `on` once the arbiter trusts what they see.

## Limits

- The caller's identity is declared by the client, not authenticated by Model Serving: the
  endpoint reads data as the principal of `DATABRICKS_TOKEN`.
- Answers are not streamed.
- Genie does not see the semantic models directly: without the metric views of
  [Plan 42](genie_metric_views.md), the metric definitions are not exported to it.
- Skifer's [read-only MCP server](mcp.md) is not deployed by this page.
