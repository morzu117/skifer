"""Lazy sqlglot-backed SQL parsing (Plan 43 — 43.0).

The analyzer package must stay importable without the optional ``sqlglot``
dependency — only calling :func:`parse_script` needs it, and only then does a
missing-dependency error surface, with an install hint.
"""
from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Any

from skifer.analyzer.frontends import (
    ExtractionResidue,
    RawStatement,
    split_ipynb_notebook,
    split_py_notebook,
    split_sql_file,
)

ANALYZER_EXTRA = 'pip install -e ".[analyzer]"'

DEFAULT_DIALECT = "databricks"


class AnalyzerDependencyError(RuntimeError):
    """sqlglot is required to parse SQL and is not installed."""


class StatementParseError(ValueError):
    """A single SQL statement failed to parse — names its file, line and the
    underlying sqlglot error, rather than failing the whole script opaquely."""

    def __init__(self, raw: RawStatement, cause: Exception):
        super().__init__(f"{raw.source_path}:{raw.line}: failed to parse statement: {cause}")
        self.source_path = raw.source_path
        self.line = raw.line


@dataclass(frozen=True)
class Statement:
    """One parsed SQL statement: its sqlglot AST plus its file/line origin."""

    source_path: str
    line: int
    text: str
    ast: Any  # sqlglot.Expression — typed Any so sqlglot need not be importable


def _sqlglot():
    try:
        import sqlglot
    except ImportError as exc:
        raise AnalyzerDependencyError(
            f"SQL parsing requires the optional dependency: `{ANALYZER_EXTRA}`."
        ) from exc
    return sqlglot


def _parse_raw_statements(raws: list[RawStatement], *, dialect: str) -> list[Statement]:
    sqlglot = _sqlglot()
    statements: list[Statement] = []
    for raw in raws:
        try:
            ast = sqlglot.parse_one(raw.text, dialect=dialect)
        except Exception as exc:  # sqlglot's own ParseError/TokenizeError
            raise StatementParseError(raw, exc) from exc
        # Keep the source dialect with each division when the splitter copies subtrees.
        for division in ast.find_all(sqlglot.exp.Div):
            division.meta["source_dialect"] = dialect
        statements.append(Statement(source_path=raw.source_path, line=raw.line, text=raw.text, ast=ast))
    return statements


def parse_script(path: str | Path, *, dialect: str = DEFAULT_DIALECT) -> list[Statement]:
    """Split *path* into statements and parse each with sqlglot.

    Raises:
        AnalyzerDependencyError: sqlglot is not installed.
        StatementParseError: a statement fails to parse; names the file, line
            and underlying sqlglot error.
    """
    return _parse_raw_statements(split_sql_file(path), dialect=dialect)


def parse_notebook(
    path: str | Path, *, dialect: str = DEFAULT_DIALECT
) -> tuple[list[Statement], list[ExtractionResidue]]:
    """Extract embedded SQL from a Databricks ``.py`` export or a Jupyter
    ``.ipynb`` notebook (Plan 43 — 43.7) and parse each with sqlglot, exactly
    like :func:`parse_script`. A cell this front-end could not safely read as
    SQL (an f-string argument, a non-literal ``spark.sql(...)`` call) comes
    back as an :class:`ExtractionResidue`, never silently dropped.

    Raises:
        AnalyzerDependencyError: sqlglot is not installed.
        StatementParseError: an extracted statement fails to parse.
        ValueError: *path*'s extension is neither ``.py`` nor ``.ipynb``.
    """
    path = Path(path)
    if path.suffix == ".py":
        raws, residues = split_py_notebook(path)
    elif path.suffix == ".ipynb":
        raws, residues = split_ipynb_notebook(path)
    else:
        raise ValueError(f"Not a supported notebook extension (.py or .ipynb): {path}")
    return _parse_raw_statements(raws, dialect=dialect), residues
