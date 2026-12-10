"""R-MESHJOIN (Reduced MESHJOIN).

Same high-level architecture as MESHJOIN (H, Q, stream window, cyclic scan of R),
with one key refinement: the disk buffer of ``b`` pages is split into ``l``
logical partitions of ``b_P = b / l`` pages.

Each iteration:
1. ensures a physical disk buffer of ``b`` pages is loaded when needed
2. probes only the next logical partition (``b_P`` pages) against H
3. ingests up to ``w`` new stream tuples into H / Q
4. expires the oldest chunk after it has observed every page of R

When ``l = 1``, behavior matches the MESHJOIN baseline.
"""

from __future__ import annotations

from collections import defaultdict, deque
import time
from typing import Deque, Dict, Iterable, Iterator, List

from .base import StreamRelationJoin
from .config import JoinConfig
from .relation import PagedRelation
from .types import ChunkMeta, Row


class RMeshJoin(StreamRelationJoin):
    name = "r-meshjoin"

    def __init__(self, relation: PagedRelation, config: JoinConfig | None = None):
        super().__init__(relation, config or JoinConfig())
        self._H: Dict[str, List[Row]] = defaultdict(list)
        self._queue: Deque[ChunkMeta] = deque()
        self._disk_pages: list[list[Row]] = []
        self._disk_buffer_start_page = 0
        self._logical_idx = 0

    def join_stream(self, stream: Iterable[dict]) -> Iterator[Row]:
        self.reset_metrics()
        started = time.perf_counter()
        stream_iter = iter(stream)
        exhausted = False
        page_cursor = 0
        join_key = self.relation.join_key
        n_pages = self.relation.n_pages
        if n_pages <= 0:
            self.metrics.elapsed_seconds = time.perf_counter() - started
            return

        b = self.config.b
        b_p = self.config.b_p
        l = self.config.l

        while True:
            if not exhausted:
                chunk_rows: list[Row] = []
                try:
                    for _ in range(self.config.w):
                        chunk_rows.append(dict(next(stream_iter)))
                except StopIteration:
                    exhausted = True
                if chunk_rows:
                    keys: list[str] = []
                    for txn in chunk_rows:
                        k = str(txn[join_key])
                        self._H[k].append(txn)
                        keys.append(k)
                    self._queue.append(ChunkMeta(keys=keys))
                    self.metrics.stream_ingested += len(chunk_rows)

            if not self._queue and exhausted:
                break

            if self._logical_idx == 0 or not self._disk_pages:
                self._disk_pages = []
                self._disk_buffer_start_page = page_cursor
                for _ in range(b):
                    self._disk_pages.append(self.relation.read_page(page_cursor))
                    page_cursor += 1
                    self.metrics.pages_read += 1

            start = self._logical_idx * b_p
            end = start + b_p
            partition_pages = self._disk_pages[start:end]

            for i, page in enumerate(partition_pages):
                abs_page = (self._disk_buffer_start_page + start + i) % n_pages
                for ch in self._queue:
                    ch.seen_pages.add(abs_page)
                for md_row in page:
                    k = str(md_row[join_key])
                    for txn in list(self._H.get(k, [])):
                        out = dict(txn)
                        out.update(md_row)
                        self.metrics.matches_emitted += 1
                        yield out
                # Expire immediately after each page so a wrapped revisit cannot
                # duplicate matches for chunks that already finished one R cycle.
                self._expire_ready_chunks(n_pages)

            self.metrics.logical_probes += 1
            self._logical_idx = (self._logical_idx + 1) % l
            if self._logical_idx == 0:
                self._disk_pages = []

            self.metrics.h_size = sum(len(v) for v in self._H.values())
            self.metrics.queue_partitions = len(self._queue)

            if exhausted and self._queue and page_cursor > n_pages * (self.metrics.stream_ingested + 2):
                break

        self.metrics.h_size = 0
        self.metrics.queue_partitions = 0
        self.metrics.elapsed_seconds = time.perf_counter() - started
        self._H.clear()
        self._queue.clear()
        self._disk_pages = []
        self._logical_idx = 0

    def _expire_ready_chunks(self, n_pages: int) -> None:
        while self._queue and len(self._queue[0].seen_pages) >= n_pages:
            done = self._queue.popleft()
            for k in done.keys:
                bucket = self._H.get(k)
                if bucket:
                    bucket.pop(0)
                    self.metrics.expired_tuples += 1
                    if not bucket:
                        del self._H[k]
