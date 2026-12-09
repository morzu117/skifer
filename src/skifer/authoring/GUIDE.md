# Skifer authoring guide

Start with a pipeline YAML in `schemas/<layer>/`. Use the declarative filters,
joins, projections and aggregates described in `docs/yaml_spec.md`. Strict
authoring excludes author-written SQL. For legacy expressions and their
declarative equivalents, see `docs/strict_authoring.md`.

When YAML cannot express a transformation, use a Spark Column rule only if
the project allows a Spark dependency. If portability is required, refuse the
unsupported transformation and identify the operation the target would need.

Select a provider declared in `config.yaml` through the process environment
variable `SKIFER_PROVIDER` or an untracked project-root `.env`. Keep the
provider selection and credentials outside version control.

From the project directory, check the pipeline before running it:

```sh
skifer validate schemas/silver/orders.yaml
skifer lint
```

Open the configured project, run the YAML and preview the published table:

```python
from skifer import open_project

with open_project() as project:
    run = project.run_from_yaml("schemas/silver/orders.yaml", target_layer="silver")
    print(run.run_id, run.target_fqn)
    print(project.preview("silver", "orders", limit=20))
```

See `docs/getting_started.md` for project configuration and a worked example.
