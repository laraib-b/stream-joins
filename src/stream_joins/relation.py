"""Paged access to disk-resident relation R."""

from __future__ import annotations

import math
from abc import ABC, abstractmethod
from pathlib import Path
from typing import Iterable, Sequence

import pandas as pd

from .types import Row


class PagedRelation(ABC):
    """Abstract cyclic page source for stream-relation joins."""

    def __init__(self, page_size: int, join_key: str):
        if page_size <= 0:
            raise ValueError("page_size must be > 0")
        self.page_size = page_size
        self.join_key = join_key

    @property
    @abstractmethod
    def n_tuples(self) -> int:
        raise NotImplementedError

    @property
    def n_pages(self) -> int:
        return max(1, math.ceil(self.n_tuples / self.page_size)) if self.n_tuples else 0

    @abstractmethod
    def read_page(self, page_idx: int) -> list[Row]:
        """Return one page. page_idx may be any non-negative integer (cyclic)."""
        raise NotImplementedError

    def read_pages(self, start_page: int, n_pages: int) -> list[Row]:
        rows: list[Row] = []
        for offset in range(n_pages):
            rows.extend(self.read_page(start_page + offset))
        return rows


class ListRelation(PagedRelation):
    """In-memory relation useful for tests and synthetic benchmarks."""

    def __init__(self, rows: Sequence[dict], page_size: int, join_key: str):
        super().__init__(page_size=page_size, join_key=join_key)
        self._rows = [dict(r) for r in rows]

    @property
    def n_tuples(self) -> int:
        return len(self._rows)

    def read_page(self, page_idx: int) -> list[Row]:
        if self.n_pages == 0:
            return []
        idx = page_idx % self.n_pages
        start = idx * self.page_size
        end = start + self.page_size
        return [dict(r) for r in self._rows[start:end]]


class CsvRelation(PagedRelation):
    """CSV-backed relation loaded once, then served in pages."""

    def __init__(self, path: str | Path, page_size: int, join_key: str):
        super().__init__(page_size=page_size, join_key=join_key)
        frame = pd.read_csv(path)
        if join_key not in frame.columns:
            raise KeyError(f"join_key '{join_key}' missing from {path}")
        frame[join_key] = frame[join_key].astype(str)
        self._rows = frame.to_dict("records")

    @property
    def n_tuples(self) -> int:
        return len(self._rows)

    def read_page(self, page_idx: int) -> list[Row]:
        if self.n_pages == 0:
            return []
        idx = page_idx % self.n_pages
        start = idx * self.page_size
        end = start + self.page_size
        return [dict(r) for r in self._rows[start:end]]


def concat_relations(parts: Iterable[PagedRelation]) -> ListRelation:
    """Helper for demos that enrich against more than one master table sequentially."""
    rows: list[dict] = []
    page_size = 500
    join_key = "id"
    for part in parts:
        page_size = part.page_size
        join_key = part.join_key
        for page in range(part.n_pages):
            rows.extend(part.read_page(page))
    return ListRelation(rows, page_size=page_size, join_key=join_key)
