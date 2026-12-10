"""Cache Join stub (planned).

Cache Join targets skewed / Zipfian streams by caching frequent R rows in ``H_R``.

Planned phases (not implemented yet):
1. Stream probing (SP): probe new stream tuples against ``H_R``; hits emit
   immediately; misses enter stream hash ``H_S`` + queue Q.
2. Disk probing (DP): when ``H_S`` is full (or stream pauses), use an index on R
   to load a useful partition, probe ``H_S``, update frequencies, and promote hot
   rows into ``H_R``.

Requires an index on relation R. See docs/roadmap.md.
"""

from __future__ import annotations

from typing import Iterable, Iterator

from .base import StreamRelationJoin
from .types import Row


class CacheJoin(StreamRelationJoin):
    name = "cachejoin"

    def join_stream(self, stream: Iterable[dict]) -> Iterator[Row]:
        raise NotImplementedError(
            "CacheJoin is scaffolded only. Implement H_R + SP/DP phases next; "
            "see docs/roadmap.md and docs/papers.md."
        )
