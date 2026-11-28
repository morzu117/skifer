"""Bounded row access shared by governed semantic consumers."""

from __future__ import annotations

from typing import Any

from skifer.core.connector import RowsContract


def fetch_bounded_rows(backend: Any, frame: Any, limit: int) -> list[Any]:
    """Read at most ``limit`` rows without assuming a Spark DataFrame."""
    if limit < 0:
        raise ValueError("Row limit must be non-negative.")
    if isinstance(frame, (list, tuple)):
        return list(frame[:limit])
    if isinstance(backend, RowsContract):
        return list(backend.fetch_rows(frame, limit))[:limit]
    if callable(getattr(frame, "limit", None)) and callable(
        getattr(frame, "collect", None)
    ):
        return frame.limit(limit).collect()
    raise TypeError(
        "Rows require a backend satisfying RowsContract, a list or tuple, "
        "or a Spark-like object with callable limit() and collect()."
    )
