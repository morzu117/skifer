#!/usr/bin/env python3
"""Measure static rule-policy verdicts over one or more source corpora."""

from __future__ import annotations

import argparse
import ast
import re
import sys
from collections import Counter
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

from skifer.core.rule_policy import _Finding, _analyze_rule_file_details  # noqa: E402

INVALID_NAME_MARKERS = ("invalid", "refused", "bad", "raw_sql")
REFUSAL_DIRECTORY_MARKERS = (
    "invalid",
    "refused",
    "refuses",
    "refusal",
    "reject",
    "rejection",
    "bad",
    "raw_sql",
)


def _project_root(corpus: Path) -> Path:
    for candidate in (corpus, *corpus.parents):
        if (candidate / "pyproject.toml").is_file():
            return candidate
    return corpus.parent


def _enclosing_function_names(path: Path, line: int) -> tuple[str, ...]:
    try:
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    except (OSError, UnicodeError, SyntaxError):
        return ()
    return tuple(
        node.name
        for node in ast.walk(tree)
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
        and node.lineno <= line <= (node.end_lineno or node.lineno)
    )


def _is_intentionally_invalid(finding: _Finding, corpus: Path) -> bool:
    verdict = finding.verdict
    path = Path(verdict.file)
    names = [path.stem, verdict.function]
    if path.is_file():
        names.extend(_enclosing_function_names(path, verdict.line))
    if any(marker in name.lower() for name in names for marker in INVALID_NAME_MARKERS):
        return True

    try:
        relative = path.resolve().relative_to(corpus.resolve())
    except ValueError:
        relative = path
    directories = [part.lower() for part in relative.parts[:-1]]
    fixture_positions = [
        index for index, part in enumerate(directories) if "fixture" in part
    ]
    return any(
        any(
            marker in part
            for part in directories[index + 1 :]
            for marker in REFUSAL_DIRECTORY_MARKERS
        )
        for index in fixture_positions
    )


def _normalized_cause(cause: str) -> str:
    normalized = re.sub(r"'[^']+'", "'<symbol>'", cause)
    return re.sub(r"\s+", " ", normalized).strip()


def _measure(corpus: Path) -> tuple[list[_Finding], list[_Finding]]:
    root = _project_root(corpus)
    findings: list[_Finding] = []
    for path in sorted(corpus.rglob("*.py")):
        findings.extend(_analyze_rule_file_details(path, project_root=root))
    invalid: list[_Finding] = []
    legitimate: list[_Finding] = []
    for finding in findings:
        target = invalid if _is_intentionally_invalid(finding, corpus) else legitimate
        target.append(finding)
    return legitimate, invalid


def _verdict_counts(findings: list[_Finding]) -> Counter[str]:
    return Counter(finding.verdict.verdict for finding in findings)


def _print_group(name: str, findings: list[_Finding]) -> None:
    counts = _verdict_counts(findings)
    print(
        f"  {name}: total={len(findings)}, compliant={counts['compliant']}, "
        f"rule.raw_sql={counts['rule.raw_sql']}, "
        f"rule.unverifiable={counts['rule.unverifiable']}"
    )
    causes = Counter(
        (finding.verdict.verdict, _normalized_cause(finding.verdict.cause))
        for finding in findings
    )
    for (verdict, cause), count in sorted(causes.items()):
        print(f"    {count:>3}  {verdict:<19} {cause}")


def _print_corpus(label: str, corpus: Path) -> None:
    legitimate, invalid = _measure(corpus)
    findings = [*legitimate, *invalid]
    loaders = sum(finding.verdict.kind == "loader" for finding in findings)
    closures = sum(finding.generated_closure for finding in findings)
    no_source = sum(finding.no_source for finding in findings)
    decorated_loaders = sum(
        finding.registration == "decorated" and finding.verdict.kind == "loader"
        for finding in findings
    )
    call_loaders = sum(
        finding.registration == "call" and finding.verdict.kind == "loader"
        for finding in findings
    )
    decorated_rules = sum(
        finding.registration == "decorated" and finding.verdict.kind != "loader"
        for finding in findings
    )
    call_rules = sum(
        finding.registration == "call" and finding.verdict.kind != "loader"
        for finding in findings
    )

    print(f"Corpus: {label}")
    print(f"  root: {corpus.resolve()}")
    print(f"  denominator: {len(findings)} registered rules/loaders")
    print(
        "  registration modes: "
        f"decorated_rules={decorated_rules}, call_rules={call_rules}, "
        f"decorated_loaders={decorated_loaders}, call_loaders={call_loaders}, "
        f"resolved_closures={closures}, no_source={no_source}, loaders={loaders}"
    )
    _print_group("legitimate", legitimate)
    _print_group("intentionally invalid", invalid)

    unresolved = [
        finding
        for finding in legitimate
        if finding.verdict.verdict == "rule.unverifiable"
    ]
    print("  legitimate rule.unverifiable:")
    if not unresolved:
        print("    (none)")
    for finding in unresolved:
        path = Path(finding.verdict.file)
        try:
            display = path.resolve().relative_to(corpus.resolve())
        except ValueError:
            display = path
        print(
            f"    {display}:{finding.verdict.line} "
            f"{finding.verdict.rule} — {_normalized_cause(finding.verdict.cause)}"
        )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("roots", nargs="+", type=Path, metavar="ROOT")
    parser.add_argument(
        "--label",
        action="append",
        required=True,
        help="corpus label; repeat once per ROOT when measuring several roots",
    )
    args = parser.parse_args(argv)
    if len(args.label) not in {1, len(args.roots)}:
        parser.error("use one --label for all roots or one --label per ROOT")

    for index, corpus in enumerate(args.roots):
        if not corpus.is_dir():
            parser.error(f"corpus root does not exist: {corpus}")
        label = args.label[index] if len(args.label) > 1 else args.label[0]
        if len(args.roots) > 1 and len(args.label) == 1:
            label = f"{label}:{corpus.name}"
        if index:
            print()
        _print_corpus(label, corpus)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
