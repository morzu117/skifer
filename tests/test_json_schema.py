"""
Tests for core/json_schema.py — pipeline JSON Schema generator.

Covers:
  - Meta-validation: generated schema is itself a valid JSON Schema
  - Non-drift: committed schemas/skifer-pipeline.schema.json matches generate_json_schema()
  - Positive validation: valid pipeline YAML passes
  - Negative validation: invalid structures fail (operator in wrong place, unknown values)
"""
from __future__ import annotations

import json
import pathlib

import pytest
import yaml

from skifer.core.json_schema import generate_json_schema
from skifer.core.constants import CLASSIFICATION_LEVELS, VALID_CONTRACT_STATUSES
from skifer.core.op_catalog import FILTER_OPERATORS, COLUMN_OPS
from skifer.core.schema_loader import parse_schema


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

SCHEMA_FILE = pathlib.Path(__file__).parents[1] / "schemas" / "skifer-pipeline.schema.json"


def _load_committed_schema() -> dict:
    with open(SCHEMA_FILE, encoding="utf-8") as f:
        return json.load(f)


def _schema_accepts(document: dict, schema: dict) -> bool:
    try:
        jsonschema.validate(document, schema)
    except jsonschema.ValidationError:
        return False
    return True


def _parser_accepts(document: dict) -> bool:
    try:
        parse_schema(
            yaml.safe_dump(document, sort_keys=False), allow_raw_sql=True
        )
    except ValueError:
        return False
    return True


try:
    import jsonschema
    _HAS_JSONSCHEMA = True
except ImportError:
    _HAS_JSONSCHEMA = False


# ---------------------------------------------------------------------------
# Structure checks (no jsonschema dep needed)
# ---------------------------------------------------------------------------

class TestGenerateJsonSchema:
    def test_returns_dict(self):
        assert isinstance(generate_json_schema(), dict)

    def test_top_level_keys(self):
        s = generate_json_schema()
        assert s.get("$schema") == "http://json-schema.org/draft-07/schema#"
        assert "title" in s
        assert "properties" in s
        assert "$defs" in s

    def test_filter_operator_enum_reflects_catalog(self):
        s = generate_json_schema()
        enum = s["$defs"]["FilterOperator"]["enum"]
        assert set(enum) == set(FILTER_OPERATORS.keys())

    def test_all_catalog_ops_mentioned_in_column_op_description(self):
        s = generate_json_schema()
        desc = s["$defs"]["ColumnOpString"].get("description", "")
        for op in COLUMN_OPS:
            assert op in desc, f"Column op '{op}' missing from ColumnOpString description"

    def test_required_defs_present(self):
        s = generate_json_schema()
        for def_name in (
            "TableDef", "JoinDef", "SinkDef", "SelectEntry", "FilterEntry",
            "FilterMapping", "FilterList", "SourceDef",
            "MaterializationDef", "PartialDef", "DataProductDef", "ContractDef",
            "OutputFieldDef", "SemanticSeedDef",
        ):
            assert def_name in s["$defs"], f"Missing $defs entry: {def_name}"

    def test_top_level_properties_present(self):
        s = generate_json_schema()
        for prop in ("tables", "join", "business_rules", "select_final", "add_columns",
                     "keep_all_columns", "dev_limit", "sink", "materialization", "partials",
                     "data_product", "contract", "semantic"):
            assert prop in s["properties"], f"Missing top-level property: {prop}"

    def test_agent_ready_defs_are_closed_and_require_identity(self):
        s = generate_json_schema()
        product = s["$defs"]["DataProductDef"]
        contract = s["$defs"]["ContractDef"]
        semantic = s["$defs"]["SemanticSeedDef"]
        assert product["required"] == ["id", "version"]
        assert product["additionalProperties"] is False
        assert contract["required"] == ["output"]
        assert semantic["required"] == ["model_key"]
        assert semantic["additionalProperties"] is False

    def test_json_schema_owner_oneof(self):
        owner = generate_json_schema()["$defs"]["DataProductDef"]["properties"]["owner"]

        assert [shape["type"] for shape in owner["oneOf"]] == ["string", "object"]
        owner_mapping = owner["oneOf"][1]
        assert owner_mapping["additionalProperties"] is False
        assert set(owner_mapping["properties"]) == {"team", "steward", "domain", "contact"}

    def test_json_schema_data_product_domain(self):
        domain = generate_json_schema()["$defs"]["DataProductDef"]["properties"]["domain"]

        assert domain == {"type": "string", "minLength": 1}

    def test_classification_is_closed_enum(self):
        classification = generate_json_schema()["$defs"]["OutputFieldDef"][
            "properties"
        ]["classification"]

        assert classification["enum"] == list(CLASSIFICATION_LEVELS)

    def test_contract_lifecycle_sla_and_security_schema(self):
        contract = generate_json_schema()["$defs"]["ContractDef"]["properties"]

        assert contract["status"]["enum"] == sorted(VALID_CONTRACT_STATUSES)
        assert contract["reviewers"]["items"] == {"type": "string", "minLength": 1}
        assert contract["effective_from"] == {"type": "string", "format": "date"}
        assert contract["effective_until"] == {"type": "string", "format": "date"}
        assert contract["sla"]["additionalProperties"] is False
        assert set(contract["sla"]["properties"]) == {"refresh_frequency", "max_latency"}
        assert contract["security"]["additionalProperties"] is False
        assert set(contract["security"]["properties"]) == {"level", "access_policy"}

    def test_table_def_has_streaming_flag(self):
        s = generate_json_schema()
        assert s["$defs"]["TableDef"]["properties"]["streaming"]["type"] == "boolean"

    def test_materialization_def_shapes(self):
        """MaterializationDef accepts the string shorthand and the dict form."""
        s = generate_json_schema()
        mat = s["$defs"]["MaterializationDef"]
        shorthand, dict_form = mat["oneOf"]
        assert "streaming_table" in shorthand["enum"]
        assert "materialized_view" in shorthand["enum"]
        assert set(dict_form["properties"]) == {
            "type", "trigger", "checkpoint", "write_mode", "keys",
            "schedule", "comment", "cluster_by", "partition_by", "refresh",
        }
        assert dict_form["properties"]["write_mode"]["enum"] == ["append", "upsert"]
        assert dict_form["properties"]["refresh"]["enum"] == ["auto", "never"]
        schedule_forms = dict_form["properties"]["schedule"]["oneOf"]
        assert schedule_forms[1]["additionalProperties"] is False
        assert schedule_forms[2]["additionalProperties"] is False

    def test_aggregate_def_shape(self):
        s = generate_json_schema()
        agg = s["$defs"]["AggregateDef"]
        assert agg["required"] == ["group_by", "measures"]
        assert set(agg["properties"]) == {"group_by", "measures", "having"}
        measure_dict = s["$defs"]["MeasureEntry"]["oneOf"][1]
        assert "count_distinct" in measure_dict["properties"]["func"]["enum"]

    def test_sink_type_enum(self):
        s = generate_json_schema()
        sink_type = s["$defs"]["SinkDef"]["properties"]["type"]["enum"]
        assert "delta" in sink_type
        assert "postgres" in sink_type
        assert "jdbc" in sink_type

    def test_source_type_enum(self):
        s = generate_json_schema()
        source_type = s["$defs"]["SourceDef"]["properties"]["type"]["enum"]
        for fmt in ("csv", "parquet", "json", "delta"):
            assert fmt in source_type

    def test_join_type_enum_covers_canonical_join_types(self):
        """The JoinDef type enum must stay a superset of ir.VALID_JOIN_TYPES.

        left_anti / left_semi are IR-valid and documented join types, but were
        absent from this enum — a `type: left_anti` pipeline failed JSON Schema
        validation even though the engine supports it.
        """
        from skifer.core.ir import VALID_JOIN_TYPES

        join_type = generate_json_schema()["$defs"]["JoinDef"]["properties"]["type"]["enum"]
        assert VALID_JOIN_TYPES <= set(join_type)
        assert "left_anti" in join_type
        assert "left_semi" in join_type

    def test_deterministic_output(self):
        """generate_json_schema() returns the same result on repeated calls."""
        s1 = generate_json_schema()
        s2 = generate_json_schema()
        assert json.dumps(s1, sort_keys=True) == json.dumps(s2, sort_keys=True)


# ---------------------------------------------------------------------------
# Non-drift test
# ---------------------------------------------------------------------------

class TestNonDrift:
    def test_committed_schema_matches_generated(self):
        """
        The committed schemas/skifer-pipeline.schema.json must match what
        generate_json_schema() produces.  If this fails, regenerate the file:

            python -c "from skifer.core.json_schema import generate_json_schema; \\
                       import json; print(json.dumps(generate_json_schema(), indent=2))" \\
                   > schemas/skifer-pipeline.schema.json
        """
        assert SCHEMA_FILE.exists(), f"Committed schema not found: {SCHEMA_FILE}"
        committed = _load_committed_schema()
        generated = generate_json_schema()
        assert committed == generated, (
            "schemas/skifer-pipeline.schema.json is stale. "
            "Regenerate it by running generate_json_schema() and writing the output."
        )


@pytest.mark.skipif(not _HAS_JSONSCHEMA, reason="jsonschema not installed")
def test_editor_schema_accepts_observability():
    schema = generate_json_schema()
    published_schema = _load_committed_schema()
    assert published_schema == schema
    violation_forms = [
        ["amount:less_than:0"],
        [{"column": "amount", "operator": "less_than", "value": 0}],
        {"amount": {"less_than": 0}},
    ]

    for index, violations in enumerate(violation_forms):
        document = {
            "tables": [{"name": "silver.orders"}],
            "select_final": [["amount", "amount"]],
            "observability": {
                "freshness": {
                    "max_delay": "2h",
                    "timestamp_column": "updated_at",
                },
                "volume": {
                    "min_rows": 1,
                    "max_rows": 100,
                    "variation_threshold": 0.3,
                },
                "schema_drift": {"enabled": True},
                "custom_checks": [
                    {
                        "sql": "SELECT COUNT(*) FROM {table}",
                        "expect": 0,
                        "severity": "critical",
                    },
                    {
                        "name": f"negative_amount_{index}",
                        "violations": violations,
                        "max_violations": 0,
                        "severity": "critical",
                    },
                ],
            },
        }
        jsonschema.validate(document, schema)
        jsonschema.validate(document, published_schema)
        assert "observability" in parse_schema(
            yaml.safe_dump(document, sort_keys=False), allow_raw_sql=True
        )

    invalid_documents = [
        {
            "observability": {"unknown": True},
        },
        {
            "observability": {
                "custom_checks": [{"name": "missing_violations"}],
            },
        },
        {
            "observability": {
                "custom_checks": [
                    {
                        "name": "mixed",
                        "sql": "SELECT 1",
                        "violations": ["amount:less_than:0"],
                    }
                ],
            },
        },
    ]
    for invalid in invalid_documents:
        invalid["tables"] = [{"name": "silver.orders"}]
        with pytest.raises(jsonschema.ValidationError):
            jsonschema.validate(invalid, schema)


@pytest.mark.skipif(not _HAS_JSONSCHEMA, reason="jsonschema not installed")
@pytest.mark.parametrize("include_expect", [False, True])
@pytest.mark.parametrize("include_name", [False, True])
@pytest.mark.parametrize("include_severity", [False, True])
def test_editor_schema_matches_parser_for_legacy_custom_checks(
    include_expect, include_name, include_severity
):
    custom_check = {"sql": "SELECT 1"}
    if include_expect:
        custom_check["expect"] = 1
    if include_name:
        custom_check["name"] = "legacy_check"
    if include_severity:
        custom_check["severity"] = "warning"
    document = {
        "tables": [{"name": "silver.orders"}],
        "observability": {"custom_checks": [custom_check]},
    }
    generated_schema = generate_json_schema()
    published_schema = _load_committed_schema()

    parser_verdict = _parser_accepts(document)
    assert _schema_accepts(document, generated_schema) == parser_verdict
    assert _schema_accepts(document, published_schema) == parser_verdict
    assert parser_verdict


# ---------------------------------------------------------------------------
# Validation tests (require jsonschema)
# ---------------------------------------------------------------------------

@pytest.mark.skipif(not _HAS_JSONSCHEMA, reason="jsonschema not installed")
class TestValidation:
    @pytest.fixture(autouse=True)
    def _schema(self):
        self.schema = generate_json_schema()

    def _validate(self, instance):
        jsonschema.validate(instance=instance, schema=self.schema)

    def _expect_fail(self, instance):
        with pytest.raises(jsonschema.ValidationError):
            self._validate(instance)

    def test_minimal_valid_pipeline(self):
        """Minimal pipeline with only tables passes."""
        self._validate({
            "tables": [{"name": "silver.orders", "alias": "ord"}],
        })

    def test_select_final_list_form_valid(self):
        self._validate({
            "tables": [{"name": "silver.orders"}],
            "select_final": [["amount", "amount_eur", ["cast:double"]]],
        })

    def test_select_final_source_target_form_valid(self):
        self._validate({
            "tables": [{"name": "silver.orders"}],
            "select_final": [{"source": "amount", "target": "amount_eur", "ops": ["cast:double"]}],
        })

    def test_select_final_from_as_form_valid(self):
        self._validate({
            "tables": [{"name": "silver.orders"}],
            "select_final": [{"from": "amount", "as": "amount_eur", "ops": [{"cast": "double"}]}],
        })

    def test_filter_list_form_valid(self):
        self._validate({
            "tables": [{"name": "silver.orders", "filter": ["region:equals:EMEA"]}],
        })

    def test_filter_dict_form_valid(self):
        self._validate({
            "tables": [{
                "name": "silver.orders",
                "filter": [{"column": "region", "operator": "equals", "value": "EMEA"}],
            }],
        })

    def test_filter_mapping_form_valid(self):
        self._validate({
            "tables": [{
                "name": "silver.orders",
                "filter": {"region": "EMEA"},
            }],
        })

    def test_materialized_view_schedule_forms_validate(self):
        schedules = [
            "EVERY 6 HOURS",
            {"every": 6, "unit": "hours"},
            {"cron": "0 0 6 * * ?", "timezone": "Europe/Paris"},
        ]
        for schedule in schedules:
            self._validate({
                "tables": [{"name": "silver.orders"}],
                "materialization": {
                    "type": "materialized_view",
                    "schedule": schedule,
                },
            })

        self._expect_fail({
            "tables": [{"name": "silver.orders"}],
            "materialization": {
                "type": "materialized_view",
                "schedule": {"every": 6, "unit": "hours", "extra": True},
            },
        })

    def test_sink_valid(self):
        self._validate({
            "tables": [{"name": "silver.orders"}],
            "sink": {"type": "postgres"},
        })

    def test_keep_all_columns_valid(self):
        self._validate({
            "tables": [{"name": "silver.orders"}],
            "keep_all_columns": True,
        })

    def test_dev_limit_valid(self):
        self._validate({
            "tables": [{"name": "silver.orders"}],
            "dev_limit": 1000,
        })

    def test_dev_limit_must_be_positive(self):
        self._expect_fail({
            "tables": [{"name": "silver.orders"}],
            "dev_limit": 0,
        })

    def test_agent_ready_metadata_valid(self):
        self._validate({
            "tables": [{"name": "silver.orders"}],
            "select_final": [["order_id", "order_id"]],
            "data_product": {"id": "sales.orders", "version": "1.0.0"},
            "contract": {
                "status": "active",
                "reviewers": ["alice@example.com"],
                "effective_from": "2026-01-01",
                "effective_until": "2026-12-31",
                "sla": {"refresh_frequency": "1h", "max_latency": "12h"},
                "security": {"level": "restricted", "access_policy": "row_filter:region"},
                "output": {"order_id": {"required": True}},
            },
            "semantic": {"model_key": "orders", "dimensions": ["order_id"]},
        })

    def test_agent_ready_metadata_invalid_shapes_fail(self):
        self._expect_fail({
            "tables": [{"name": "silver.orders"}],
            "data_product": {"id": "sales orders", "version": "1.0"},
            "contract": {"output": ["order_id"]},
            "semantic": {"model_key": "orders", "sql": "SELECT 1"},
        })

    def test_sink_unknown_type_fails(self):
        self._expect_fail({
            "tables": [{"name": "silver.orders"}],
            "sink": {"type": "kafka"},
        })

    def test_sink_missing_type_fails(self):
        self._expect_fail({
            "tables": [{"name": "silver.orders"}],
            "sink": {"schema": "analytics"},
        })


@pytest.mark.skipif(not _HAS_JSONSCHEMA, reason="jsonschema not installed")
def test_keep_rank_editor_schema():
    from tests.test_schema_loader import _RANK_FIELDS

    schema = generate_json_schema()
    doc = {"tables": [{"name": "scores"}], "keep_rank": _RANK_FIELDS, "select_final": [["score", "score"]]}
    assert _schema_accepts(doc, schema)
    for field, value in [("partition_by", []), ("order_by", [["score", "down"]]),
                         ("tiebreak", [["cycle + 1", "asc"]]), ("k", True), ("k", 0), ("extra", 1)]:
        assert not _schema_accepts({**doc, "keep_rank": {**_RANK_FIELDS, field: value}}, schema)
    assert not _schema_accepts({**doc, "keep_all_columns": True}, schema)
    assert not _schema_accepts({**doc, "tables": [{"name": "scores", "streaming": True}]}, schema)
