"""MESHJOIN baseline (Polyzotis et al.).

Joins a fast stream S with a disk-resident relation R under limited memory by:
- keeping a sliding window of stream tuples in hash table H
- tracking chunk arrival order in queue Q
- scanning R cyclically in pages and amortizing each page read across the window

R-MESHJOIN generalizes this by splitting the disk buffer into logical partitions.
With JoinConfig(l=1), R-MESHJOIN reduces to this baseline.
"""

from __future__ import annotations

from collections import defaultdict, deque
import time
from typing import Deque, Dict, Iterable, Iterator, List

from .base import StreamRelationJoin
from .config import JoinConfig
from .relation import PagedRelation
from .types import ChunkMeta, Row


class MeshJoin(StreamRelationJoin):
    name = "meshjoin"

    def __init__(self, relation: PagedRelation, config: JoinConfig | None = None):
        cfg = config or JoinConfig(l=1)
        if cfg.l != 1:
            raise ValueError("MeshJoin requires l=1; use RMeshJoin for l>1")
        super().__init__(relation, cfg)
        self._H: Dict[str, List[Row]] = defaultdict(list)
        self._queue: Deque[ChunkMeta] = deque()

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

            for _ in range(self.config.b):
                page = self.relation.read_page(page_cursor)
                seen = page_cursor % n_pages
                for ch in self._queue:
                    ch.seen_pages.add(seen)
                page_cursor += 1
                self.metrics.pages_read += 1

                for md_row in page:
                    k = str(md_row[join_key])
                    for txn in list(self._H.get(k, [])):
                        out = dict(txn)
                        out.update(md_row)
                        self.metrics.matches_emitted += 1
                        yield out

                # Expire as soon as a chunk completes one full R cycle so wrapped
                # pages in the next read cannot emit duplicate matches.
                self._expire_ready_chunks(n_pages)

            self.metrics.logical_probes += 1
            self.metrics.h_size = sum(len(v) for v in self._H.values())
            self.metrics.queue_partitions = len(self._queue)

            # Safety against pathological non-progress.
            if exhausted and self._queue and page_cursor > n_pages * (self.metrics.stream_ingested + 2):
                break

        self.metrics.h_size = 0
        self.metrics.queue_partitions = 0
        self.metrics.elapsed_seconds = time.perf_counter() - started
        self._H.clear()
        self._queue.clear()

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
