"""Pluggable stream-relation join interface."""

from __future__ import annotations

from abc import ABC, abstractmethod
from typing import Iterable, Iterator, Sequence

from .config import JoinConfig
from .relation import PagedRelation
from .types import JoinMetrics, Row


class StreamRelationJoin(ABC):
    """Common interface for MESHJOIN, R-MESHJOIN, Cache Join, Hybrid Join."""

    name: str = "stream-relation-join"

    def __init__(self, relation: PagedRelation, config: JoinConfig | None = None):
        self.relation = relation
        self.config = config or JoinConfig()
        self.metrics = JoinMetrics()

    @abstractmethod
    def join_stream(self, stream: Iterable[dict]) -> Iterator[Row]:
        """Consume a stream and yield enriched join results."""
        raise NotImplementedError

    def join_all(self, stream: Sequence[dict]) -> list[Row]:
        return list(self.join_stream(stream))

    def reset_metrics(self) -> None:
        self.metrics = JoinMetrics()
