"""Public CLI and installed package resource for atlas-export/v1."""
from importlib.resources import files
import json
from pathlib import Path
import sys

import pytest

from skifer.cli import main
from skifer.semantic.atlas_export import check_export
from tests.test_atlas_export_contract import (
    FIXTURE, SCHEMA_PATH, _copy_fixture, _manifest, _r1_hash, _r8_missing,
    _r14_view, _r15_bridge, _write_yaml,
)


def _run(monkeypatch, capsys, *args):
    monkeypatch.setattr(sys, "argv", ["skifer", "atlas", "check-export", *map(str, args)])
    with pytest.raises(SystemExit) as result:
        main()
    return result.value.code, capsys.readouterr()


def test_package_supplies_published_schema():
    schema = files("skifer.semantic").joinpath("skifer-atlas-export.schema.json")
    assert json.loads(schema.read_bytes())["$id"] == "https://skifer.io/schemas/atlas-export/v1"
    assert schema.read_bytes() == SCHEMA_PATH.read_bytes()


@pytest.mark.parametrize("root", [FIXTURE, FIXTURE / "last_value"])
def test_check_export_cli_valid(monkeypatch, capsys, root):
    code, output = _run(monkeypatch, capsys, root, "--json")
    assert code == 0
    assert json.loads(output.out) == {"valid": True, "error": None, "violations": []}
    assert not output.err


@pytest.mark.parametrize(("rule", "mutate"), [
    ("R1", _r1_hash), ("R8", _r8_missing), ("R14", _r14_view), ("R15", _r15_bridge()),
])
def test_check_export_cli_violation(monkeypatch, capsys, tmp_path, rule, mutate):
    root, manifest = _copy_fixture(tmp_path), _manifest()
    mutate(root, manifest)
    _write_yaml(root / "export.yaml", manifest)
    code, output = _run(monkeypatch, capsys, root)
    assert code == 1
    assert output.out.startswith(f"{rule}: ")
    assert len(output.out.splitlines()) == 1
    assert not output.err


def test_cli_preserves_checker_order(monkeypatch, capsys, tmp_path):
    root, manifest = _copy_fixture(tmp_path), _manifest()
    for mutate in (_r1_hash, _r8_missing, _r14_view, _r15_bridge()):
        mutate(root, manifest)
    _write_yaml(root / "export.yaml", manifest)
    expected = check_export(root, manifest)
    code, output = _run(monkeypatch, capsys, root, "--json")
    assert code == 1
    assert json.loads(output.out) == {
        "valid": False, "error": None, "violations": [{"rule": r, "message": m} for r, m in expected],
    }
    code, output = _run(monkeypatch, capsys, root)
    assert code == 1
    assert output.out.splitlines() == [f"{r}: {m}" for r, m in expected]


@pytest.mark.parametrize(("content", "message"), [
    (None, "export.yaml"), ("[", "expected"), ("{}", "required property"),
])
def test_check_export_technical_failure(monkeypatch, capsys, tmp_path, content, message):
    if content is not None:
        (tmp_path / "export.yaml").write_text(content)
    code, output = _run(monkeypatch, capsys, tmp_path, "--json")
    assert code == 1
    report = json.loads(output.out)
    assert report["valid"] is False and report["violations"] == []
    assert message in report["error"] and message in output.err
    assert "Traceback" not in output.err


def test_check_export_requires_directory(monkeypatch, capsys, tmp_path):
    assert _run(monkeypatch, capsys)[0] == 2
    assert _run(monkeypatch, capsys, tmp_path / "absent")[0] == 1


def test_check_export_requires_schema_extra(monkeypatch, capsys):
    monkeypatch.setitem(sys.modules, "jsonschema", None)
    code, output = _run(monkeypatch, capsys, FIXTURE, "--json")
    assert code == 1
    assert "skifer[schema]" in output.err
    report = json.loads(output.out)
    assert report["valid"] is False and report["violations"] == []
    assert "skifer[schema]" in report["error"]


@pytest.mark.parametrize("escape", ["absolute", "parent", "artifact-symlink", "directory-symlink", "manifest-symlink"])
def test_check_export_never_opens_external_file(monkeypatch, capsys, tmp_path, escape):
    root, manifest = _copy_fixture(tmp_path), _manifest()
    outside = tmp_path / "outside"
    outside.mkdir()
    target = outside / "external.yaml"
    target.write_text("external")
    if escape == "manifest-symlink":
        (root / "export.yaml").unlink()
        (root / "export.yaml").symlink_to(target)
    else:
        if escape == "absolute":
            relative = str(target)
        elif escape == "parent":
            relative = "../outside/external.yaml"
        elif escape == "artifact-symlink":
            (root / "alias").symlink_to(target)
            relative = "alias"
        else:
            (root / "alias").symlink_to(outside, target_is_directory=True)
            relative = "alias/external.yaml"
        manifest["artifacts"][0]["path"] = relative
        _write_yaml(root / "export.yaml", manifest)

    original_open = Path.open

    def guarded_open(path, *args, **kwargs):
        if path.resolve().is_relative_to(outside):
            pytest.fail(f"Opened external file: {path}")
        return original_open(path, *args, **kwargs)

    monkeypatch.setattr(Path, "open", guarded_open)
    code, output = _run(monkeypatch, capsys, root)
    assert code == 1
    assert ("outside export directory" if escape.endswith("symlink") else "does not match") in output.err
