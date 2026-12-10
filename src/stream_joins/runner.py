"""Shared runner API for demos, benchmarks, and a future UI."""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass
from typing import Callable, Deque, Iterable, Iterator, Literal, Sequence

from .base import StreamRelationJoin
from .cachejoin import CacheJoin
from .config import JoinConfig
from .hybridjoin import HybridJoin
from .meshjoin import MeshJoin
from .relation import PagedRelation
from .rmeshjoin import RMeshJoin
from .types import JoinMetrics, Row

AlgoName = Literal["meshjoin", "r-meshjoin", "cachejoin", "hybridjoin"]


def build_join(
    name: AlgoName,
    relation: PagedRelation,
    config: JoinConfig | None = None,
) -> StreamRelationJoin:
    cfg = config or JoinConfig()
    if name == "meshjoin":
        return MeshJoin(relation, JoinConfig(w=cfg.w, b=cfg.b, l=1, page_size=cfg.page_size,
                                             stream_buffer_limit=cfg.stream_buffer_limit))
    if name == "r-meshjoin":
        return RMeshJoin(relation, cfg)
    if name == "cachejoin":
        return CacheJoin(relation, cfg)
    if name == "hybridjoin":
        return HybridJoin(relation, cfg)
    raise ValueError(f"unknown algorithm: {name}")


@dataclass
class RunnerResult:
    rows: list[Row]
    metrics: JoinMetrics


class JoinRunner:
    """Thin orchestration layer around a StreamRelationJoin implementation."""

    def __init__(self, join: StreamRelationJoin):
        self.join = join

    @property
    def metrics(self) -> JoinMetrics:
        return self.join.metrics

    def run(self, stream: Sequence[dict] | Iterable[dict]) -> RunnerResult:
        rows = list(self.join.join_stream(stream))
        return RunnerResult(rows=rows, metrics=self.join.metrics)

    def run_iter(self, stream: Iterable[dict]) -> Iterator[Row]:
        yield from self.join.join_stream(stream)


class StreamBuffer:
    """Optional bounded buffer for producer/consumer demos and future UI feeds."""

    def __init__(self, limit: int = 1000):
        self.limit = limit
        self._buf: Deque[dict] = deque()

    def __len__(self) -> int:
        return len(self._buf)

    def push(self, row: dict) -> bool:
        if len(self._buf) >= self.limit:
            return False
        self._buf.append(row)
        return True

    def push_many(self, rows: Iterable[dict]) -> int:
        accepted = 0
        for row in rows:
            if not self.push(row):
                break
            accepted += 1
        return accepted

    def pop_many(self, n: int) -> list[dict]:
        out: list[dict] = []
        while self._buf and len(out) < n:
            out.append(self._buf.popleft())
        return out

    def snapshot(self) -> dict:
        return {"size": len(self._buf), "limit": self.limit}


ResultHandler = Callable[[Row], None]


def enrich_and_handle(
    join: StreamRelationJoin,
    stream: Iterable[dict],
    on_row: ResultHandler | None = None,
) -> JoinMetrics:
    """Convenience helper for demos / UI backends."""
    for row in join.join_stream(stream):
        if on_row is not None:
            on_row(row)
    return join.metrics
