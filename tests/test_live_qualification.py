from pathlib import Path

import pytest


pytest_plugins = ["pytester"]


@pytest.mark.parametrize(
    "surface, body, args, qualified",
    [
        ("warehouse", "@pytest.mark.live('warehouse')\ndef test_run(): pytest.skip()", [], False),
        ("warehouse", "@pytest.mark.live('warehouse')\ndef test_run(): pass", [], True),
        ("warehouse", "@pytest.mark.live('fabric')\ndef test_run(): pass", [], False),
        ("warehouse", "@pytest.mark.live('warehouse')\ndef test_run(): assert False", [], False),
        ("warehouse", "", [], False),
        ("warehouse", "@pytest.mark.live('warehouse')\ndef test_run(): pass", ["-k", "other"], False),
        (None, "@pytest.mark.live('warehouse')\ndef test_run(): pytest.skip()", [], True),
    ],
    ids=["skipped", "executed", "other-surface", "failed", "empty", "deselected", "disabled"],
)
def test_live_qualification(pytester, monkeypatch, surface, body, args, qualified):
    if surface is None:
        monkeypatch.delenv("SKIFER_LIVE_QUALIFICATION", raising=False)
    else:
        monkeypatch.setenv("SKIFER_LIVE_QUALIFICATION", surface)
    pytester.makeini("[pytest]\nmarkers = live(surface): real surface")
    pytester.makeconftest(Path(__file__).with_name("conftest.py").read_text())
    pytester.makepyfile("import pytest\n" + body)
    result = pytester.runpytest_subprocess("-q", *args)
    assert result.ret == (pytest.ExitCode.OK if qualified else pytest.ExitCode.TESTS_FAILED)
    messages = [line for line in result.outlines if "Live qualification did not execute" in line]
    assert messages == ([] if qualified else [f"Live qualification did not execute: {surface}"])
