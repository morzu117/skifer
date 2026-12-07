"""Tests for draft/rule-stub emission (Plan 43 — 43.4): staging-then-validation,
overwrite refusal, reproducible re-emission, and the country-rule wiring on
the real corpus.
"""
from __future__ import annotations

import glob

import pytest
import yaml

from skifer.analyzer.emitter import _rule_stub_source, emit_corpus
from skifer.analyzer.parser import parse_script
from skifer.analyzer.patterns import RuleOccurrence, SharedRuleCandidate
from skifer.core.authoring_policy import check_authoring
from skifer.core.rule_policy import analyze_rule_file

CORPUS_DIR = "examples/24_project_analyzer/legacy_sql"


def _corpus_statements():
    statements = []
    for path in sorted(glob.glob(f"{CORPUS_DIR}/*.sql")):
        statements.extend(parse_script(path))
    return statements


@pytest.mark.parametrize(("sql_text", "expected"), [
    ("UPPER(TRIM(country))", "F.upper(F.trim(F.col('country')))"),
    ("LOWER(country)", "F.lower(F.col('country'))"),
    (
        "ROUND(ABS(CAST(amount AS DOUBLE)), 2)",
        "F.round(F.abs(F.col('amount').cast('double')), 2)",
    ),
    (
        "COALESCE(country, 'unknown')",
        "F.coalesce(F.col('country'), F.lit('unknown'))",
    ),
])
def test_catalogue_scalar_chains_become_active_column_rules(sql_text, expected):
    candidate = SharedRuleCandidate(
        name="derived",
        kind="projection",
        fingerprint="fp",
        occurrences=(RuleOccurrence(
            source_path="legacy.sql",
            line=1,
            output_alias="derived",
            sql_text=sql_text,
        ),),
    )

    source, active = _rule_stub_source(candidate)

    assert active is True
    assert expected in source
    assert "expr(" not in source


class TestCorpusEmission:
    def test_only_fully_translated_mains_and_intermediate_table_are_drafted(self, tmp_path):
        report = emit_corpus(_corpus_statements(), out_dir=tmp_path)

        drafts = {a.path for a in report.artifacts if a.kind == "draft"}
        assert drafts == {
            "schemas/.drafts/gold/margin_v1.yaml",
            "schemas/.drafts/gold/margin_v2.yaml",
            "schemas/.drafts/silver/orders_enriched.yaml",
            "schemas/.drafts/silver/stg_orders.yaml",
            "schemas/.drafts/silver/stg_customers.yaml",
            "schemas/.drafts/silver/stg_refunds.yaml",
            "schemas/.drafts/silver/orders_enriched_agg_sum_amount.yaml",
        }
        assert all(a.status == "written" for a in report.artifacts if a.kind == "draft")
        assert {s.name for s in report.skipped if s.name and s.name.endswith(".sql")} == {
            f"{CORPUS_DIR}/05_silver_customers_geo.sql",
            f"{CORPUS_DIR}/08_kpi_monthly.sql",
        }

    def test_emit_reports_both_margin_formulas(self, tmp_path):
        report = emit_corpus(_corpus_statements(), out_dir=tmp_path)
        divergence, = report.to_dict()["divergences"]
        assert divergence["output_alias"] == "net_margin"
        assert [(o["source_path"], o["sql_text"]) for o in divergence["occurrences"]] == [
            (f"{CORPUS_DIR}/06_gold_margin_v1.sql", "amount - cost"),
            (f"{CORPUS_DIR}/07_gold_margin_v2.sql", "amount * (1 - margin_rate)"),
        ]
        assert not (tmp_path / "rules/_generated/net_margin.py").exists()

    def test_bare_select_scripts_are_skipped_with_a_reason(self, tmp_path):
        report = emit_corpus(_corpus_statements(), out_dir=tmp_path)

        skipped_names = {s.name for s in report.skipped}
        assert f"{CORPUS_DIR}/05_silver_customers_geo.sql" in skipped_names
        assert f"{CORPUS_DIR}/08_kpi_monthly.sql" in skipped_names
        assert all(
            "no CREATE/INSERT target" in s.reason
            for s in report.skipped
            if s.name in {
                f"{CORPUS_DIR}/05_silver_customers_geo.sql",
                f"{CORPUS_DIR}/08_kpi_monthly.sql",
            }
        )

    def test_partials_are_skipped_not_silently_attached(self, tmp_path):
        report = emit_corpus(_corpus_statements(), out_dir=tmp_path)

        partial_names = {s.name for s in report.skipped if s.name in (
            "cleaned_customers_branch1", "cleaned_customers_branch2", "monthly",
        )}
        assert partial_names == {"cleaned_customers_branch1", "cleaned_customers_branch2", "monthly"}

    def test_emitter_has_no_active_sql_stub(self, tmp_path):
        report = emit_corpus(_corpus_statements(), out_dir=tmp_path)

        stub = next(a for a in report.artifacts if a.kind == "rule_stub")
        assert stub.path == "rules/_generated/country.py"
        assert stub.status == "written"
        source = (tmp_path / stub.path).read_text()
        assert "def country(df):" in source
        assert 'F.upper(F.trim(F.col(\'country\')))' in source
        assert "# project_analyzer:marker" in source
        verdicts = analyze_rule_file(tmp_path / stub.path, project_root=tmp_path)
        assert len(verdicts) == 1
        assert verdicts[0].verdict == "compliant"

        for draft_name in ("stg_customers",):
            draft = yaml.safe_load((tmp_path / f"schemas/.drafts/silver/{draft_name}.yaml").read_text())
            assert "country" in draft.get("business_rules", [])
            assert all(
                (entry[1] if isinstance(entry, list) else entry.get("target")) != "country"
                for entry in draft.get("select_final", [])
            )

        for artifact in report.artifacts:
            if artifact.status != "written":
                continue
            text = (tmp_path / artifact.path).read_text()
            assert "expr(" not in text
            assert "expr:" not in text
            assert "selectExpr" not in text
            assert ".sql(" not in text
            if artifact.kind == "draft":
                draft = yaml.safe_load(text)
                assert check_authoring(draft, source=artifact.path) == ()

    def test_every_draft_carries_the_marker_and_metadata(self, tmp_path):
        report = emit_corpus(_corpus_statements(), out_dir=tmp_path)

        for artifact in report.artifacts:
            if artifact.kind != "draft":
                continue
            draft = yaml.safe_load((tmp_path / artifact.path).read_text())
            assert draft["_generated_by"] == "project_analyzer"
            assert "sql_sha256" in draft["metadata"]["source"]
            assert isinstance(draft["metadata"]["needs_curation"], list)

    def test_reemitting_from_a_fresh_parse_is_a_byte_for_byte_noop(self, tmp_path):
        emit_corpus(_corpus_statements(), out_dir=tmp_path)
        report2 = emit_corpus(_corpus_statements(), out_dir=tmp_path)

        assert all(a.status == "unchanged" for a in report2.artifacts)


class TestStagingAndValidation:
    def test_overwrite_is_refused_without_the_marker(self, tmp_path):
        existing = tmp_path / "schemas/.drafts" / "silver" / "stg_orders.yaml"
        existing.parent.mkdir(parents=True)
        existing.write_text("tables: []\n# hand-edited, no marker\n")

        report = emit_corpus(_corpus_statements(), out_dir=tmp_path)

        target = next(a for a in report.artifacts if a.path == "schemas/.drafts/silver/stg_orders.yaml")
        assert target.status == "refused_exists"
        assert existing.read_text() == "tables: []\n# hand-edited, no marker\n"

    def test_a_rule_stub_file_without_the_marker_is_not_overwritten(self, tmp_path):
        stub_path = tmp_path / "rules" / "_generated" / "country.py"
        stub_path.parent.mkdir(parents=True)
        stub_path.write_text("# hand-written\ndef country(df):\n    return {}\n")

        report = emit_corpus(_corpus_statements(), out_dir=tmp_path)

        stub = next(a for a in report.artifacts if a.kind == "rule_stub")
        assert stub.status == "refused_exists"
        assert "hand-written" in stub_path.read_text()

    def test_changed_source_sql_rewrites_a_marked_draft(self, tmp_path):
        emit_corpus(_corpus_statements(), out_dir=tmp_path)

        draft_path = tmp_path / "schemas/.drafts" / "silver" / "stg_orders.yaml"
        draft = yaml.safe_load(draft_path.read_text())
        draft["metadata"]["source"]["sql_sha256"] = "stale"
        draft_path.write_text(yaml.safe_dump(draft, sort_keys=False))

        report = emit_corpus(_corpus_statements(), out_dir=tmp_path)

        target = next(a for a in report.artifacts if a.path == "schemas/.drafts/silver/stg_orders.yaml")
        assert target.status == "written"

    def test_has_residue_is_true_when_anything_is_skipped(self, tmp_path):
        report = emit_corpus(_corpus_statements(), out_dir=tmp_path)

        assert report.has_residue  # the corpus always has skipped partials/non-materialized mains.

    def test_dry_run_validates_without_touching_disk(self, tmp_path):
        report = emit_corpus(_corpus_statements(), out_dir=tmp_path, dry_run=True)

        assert report.artifacts
        assert all(a.status == "would_write" for a in report.artifacts)
        assert not tmp_path.exists() or list(tmp_path.iterdir()) == []


class TestGenericBehavior:
    def _write(self, tmp_path, name: str, sql: str):
        (tmp_path / name).write_text(sql)
        return parse_script(str(tmp_path / name))

    def test_a_clean_single_statement_script_is_drafted(self, tmp_path):
        src_dir = tmp_path / "src"
        src_dir.mkdir()
        statements = self._write(src_dir, "a.sql", "CREATE TABLE silver.t AS SELECT id FROM bronze.t_raw;")

        out_dir = tmp_path / "out"
        report = emit_corpus(statements, out_dir=out_dir)

        assert [a.path for a in report.artifacts] == ["schemas/.drafts/silver/t.yaml"]
        assert report.artifacts[0].status == "written"

    def test_unverified_calc_draft_is_not_written(self, tmp_path):
        statements = self._write(tmp_path, "distinct.sql",
                                 "CREATE TABLE silver.t AS SELECT DISTINCT a + b AS total FROM t;")
        out = tmp_path / "out"
        report = emit_corpus(statements, out_dir=out)
        assert report.artifacts == ()
        skipped, = report.skipped
        assert "calc round-trip unverified" in skipped.reason
        assert not out.exists()

    def test_an_unmappable_statement_is_skipped_not_drafted(self, tmp_path):
        src_dir = tmp_path / "src"
        src_dir.mkdir()
        statements = self._write(
            src_dir, "a.sql",
            "CREATE TABLE silver.t AS SELECT id, ROW_NUMBER() OVER (ORDER BY id) AS rn FROM bronze.t_raw;",
        )

        out_dir = tmp_path / "out"
        report = emit_corpus(statements, out_dir=out_dir)

        assert report.artifacts == ()
        assert len(report.skipped) == 1
        assert "needs_curation" in report.skipped[0].reason

    def test_untranslatable_recurring_projection_emits_only_an_inert_stub(self, tmp_path):
        src_dir = tmp_path / "src"
        src_dir.mkdir()
        statements = []
        # The CAST puts this expression outside the calc: grammar.
        for index in range(3):
            statements.extend(self._write(
                src_dir,
                f"source_{index}.sql",
                f"CREATE TABLE silver.t{index} AS "
                "SELECT amount * 1.2 + CAST(fee AS DOUBLE) AS amount_with_vat FROM bronze.orders;",
            ))

        out_dir = tmp_path / "out"
        report = emit_corpus(statements, out_dir=out_dir)

        assert not any(artifact.kind == "draft" for artifact in report.artifacts)
        stub = next(artifact for artifact in report.artifacts if artifact.kind == "rule_stub")
        source = (out_dir / stub.path).read_text()
        assert "@RuleRegistry.register_rule" not in source
        assert "NotImplementedError" in source
        assert "Expected column 'amount_with_vat' requires curation" in source
        assert "# Original legacy SQL: amount * 1.2" in source
        assert analyze_rule_file(out_dir / stub.path, project_root=out_dir) == ()
