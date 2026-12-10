"""Hybrid Join stub (planned).

Hybrid Join combines MESHJOIN-style amortization with index nested-loops style
useful page loads:

- assume an index on R
- load disk partitions using the oldest queue join key (useful pages only)
- probe that partition against all stream tuples currently in H
- delete matched stream tuples from H/Q immediately (random delete support)
- allow disk invocation even when the stream is intermittent

See docs/roadmap.md.
"""

from __future__ import annotations

from typing import Iterable, Iterator

from .base import StreamRelationJoin
from .types import Row


class HybridJoin(StreamRelationJoin):
    name = "hybridjoin"

    def join_stream(self, stream: Iterable[dict]) -> Iterator[Row]:
        raise NotImplementedError(
            "HybridJoin is scaffolded only. Implement index-driven useful partition "
            "loads next; see docs/roadmap.md and docs/papers.md."
        )
