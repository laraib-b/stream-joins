"""Shared types for stream-relation joins."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Iterable, Iterator, Mapping, MutableMapping, Sequence


Row = MutableMapping[str, Any]
FrozenRow = Mapping[str, Any]


@dataclass
class JoinMetrics:
    """Runtime counters exposed to runners, demos, and future UI layers."""

    stream_ingested: int = 0
    pages_read: int = 0
    logical_probes: int = 0
    matches_emitted: int = 0
    expired_tuples: int = 0
    h_size: int = 0
    queue_partitions: int = 0
    elapsed_seconds: float = 0.0

    @property
    def throughput_tps(self) -> float:
        if self.elapsed_seconds <= 0:
            return 0.0
        return self.matches_emitted / self.elapsed_seconds


@dataclass
class ChunkMeta:
    """One stream chunk currently resident in the MESHJOIN/R-MESHJOIN window."""

    keys: list[str]
    seen_pages: set[int] = field(default_factory=set)
    seen_logical: set[tuple[int, int]] = field(default_factory=set)


def as_rows(items: Iterable[Mapping[str, Any]]) -> list[Row]:
    return [dict(item) for item in items]


def iter_keys(rows: Sequence[Mapping[str, Any]], join_key: str) -> Iterator[str]:
    for row in rows:
        yield str(row[join_key])
