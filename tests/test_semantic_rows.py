"""Connector-neutral bounded row access for the governed layer."""

from dataclasses import dataclass

import pytest

from skifer.semantic.evidence import SemanticResult
from skifer.semantic.rows import fetch_bounded_rows
from tests.fakes.duckdb_connector import DuckDBConnector
from tests.fakes.fake_backend import FakeDataFrame


class Cursor:
    def __init__(self, rows):
        self.rows = rows
        self.closed = False


class CursorBackend:
    def __init__(self):
        self.calls = []

    def fetch_rows(self, result, limit):
        self.calls.append((result, limit))
        try:
            return list(result.rows[:limit])
        finally:
            result.closed = True


class OverReturningBackend(CursorBackend):
    def fetch_rows(self, result, limit):
        self.calls.append((result, limit))
        return list(result.rows)


@dataclass
class Evidence:
    value: str = "safe"


def test_list_and_tuple_are_sliced_before_backend_dispatch():
    backend = CursorBackend()

    assert fetch_bounded_rows(backend, [{"id": 1}, {"id": 2}], 1) == [{"id": 1}]
    assert fetch_bounded_rows(backend, ({"id": 1}, {"id": 2}), 1) == [{"id": 1}]
    assert backend.calls == []


def test_semantic_result_delegates_to_rows_contract_and_hides_backend():
    backend = CursorBackend()
    cursor = Cursor([{"id": 1}, {"id": 2}])
    result = SemanticResult(cursor, Evidence(), backend=backend)

    assert result.rows(1) == [{"id": 1}]
    assert backend.calls == [(cursor, 1)]
    assert cursor.closed is True
    assert "backend" not in repr(result)
    assert result == SemanticResult(cursor, Evidence(), backend=object())


def test_rows_contract_output_is_sliced_even_if_backend_over_returns():
    backend = OverReturningBackend()
    cursor = Cursor([{"id": 1}, {"id": 2}])

    assert fetch_bounded_rows(backend, cursor, 1) == [{"id": 1}]
    assert backend.calls == [(cursor, 1)]


def test_real_duckdb_relation_is_read_through_reference_connector():
    backend = DuckDBConnector()
    try:
        relation = backend.execute_sql_with_metadata(
            "SELECT * FROM (VALUES (1, 'a'), (2, 'b')) AS t(id, label) ORDER BY id"
        ).dataframe

        assert fetch_bounded_rows(backend, relation, 1) == [{"id": 1, "label": "a"}]
    finally:
        backend.close()


def test_fake_dataframe_keeps_spark_compatible_bounded_fallback():
    frame = FakeDataFrame([{"id": 1}, {"id": 2}])

    assert fetch_bounded_rows(None, frame, 1) == [{"id": 1}]


def test_unsupported_result_names_rows_contract():
    with pytest.raises(TypeError, match="RowsContract"):
        fetch_bounded_rows(None, object(), 1)


@pytest.mark.parametrize(
    ("backend", "frame"),
    [
        (None, []),
        (CursorBackend(), Cursor([])),
        (None, FakeDataFrame([])),
        (None, object()),
    ],
)
def test_negative_limit_is_rejected_before_every_dispatch_branch(backend, frame):
    with pytest.raises(ValueError, match="non-negative"):
        fetch_bounded_rows(backend, frame, -1)
