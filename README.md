# stream-joins

Research-oriented Python reimplementations of **MESHJOIN** and **R-MESHJOIN** for joining a fast stream with a large disk-resident relation under limited memory.

This repository is a refined algorithm project, not a semester submission dump. A small retail demo and a few OLAP queries are included only as an optional application example. **Cache Join** and **Hybrid Join** are scaffolded for later work. A UI can be added later on top of the same runner API.

## Features

- Storage-agnostic join core (`ListRelation` / `CsvRelation`)
- `MeshJoin` baseline
- `RMeshJoin` with logical disk-buffer partitions (`b`, `l`, `b_P = b/l`)
- Pluggable `StreamRelationJoin` interface
- Stubs for Cache Join and Hybrid Join
- Unit tests, synthetic throughput benchmark
- Tiny retail demo (SQLite) with light OLAP

## Quickstart

```bash
python -m venv .venv
# Windows:
.venv\Scripts\activate
pip install -e ".[dev]"
pytest -q
```

Run the retail demo (auto-generates a small sample if needed):

```bash
python -m demos.retail.run_demo
```

Benchmark MESHJOIN vs R-MESHJOIN:

```bash
python -m benchmarks.run_throughput --n-r 1000 --n-s 2000 --b 4 --l 2
```

## Algorithm sketch

```text
for each iteration:
  ingest up to w stream tuples into hash table H (+ queue Q)
  load / reuse disk buffer of b pages from relation R
  probe the next logical partition (b_P pages) against H
  emit matches
  expire oldest chunk after it has seen every page of R
```

When `l = 1`, R-MESHJOIN reduces to MESHJOIN.

See [docs/algorithm.md](docs/algorithm.md) and [docs/papers.md](docs/papers.md).

## Project layout

```text
src/stream_joins/   # join algorithms and runner API
demos/retail/       # optional small demo + light OLAP
benchmarks/         # synthetic throughput experiments
tests/              # correctness tests
docs/               # algorithm notes, references, roadmap
```

## Configuration

Key knobs (`JoinConfig` or env vars `JOIN_W`, `JOIN_B`, `JOIN_L`, `JOIN_PAGE_SIZE`):

| Knob | Meaning |
|------|---------|
| `w` | stream chunk size |
| `b` | physical disk-buffer pages |
| `l` | logical partitions of the disk buffer |
| `page_size` | tuples per relation page |

## What is intentionally not here

- Course report / Classroom zip layout
- Full 400k-row warehouse dump in git
- Hardcoded machine paths or DB passwords
- Full Cache Join / Hybrid Join implementations (stubs only)
- Production UI (planned; see [docs/roadmap.md](docs/roadmap.md))

## Citation

Please cite the original MESHJOIN / R-MESHJOIN papers (see `docs/papers.md`). This software is MIT-licensed; see `LICENSE` and `CITATION.cff`.
