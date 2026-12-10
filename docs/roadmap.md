# Roadmap

## Now (v0.1)

- MESHJOIN baseline
- R-MESHJOIN with logical partitions (`l`, `b_P`)
- unit tests and synthetic throughput benchmark
- small retail demo + light OLAP
- pluggable `StreamRelationJoin` interface

## Next: Cache Join

- add index-aware relation adapter
- implement `H_R` cache of frequent R rows
- stream-probing (SP) and disk-probing (DP) phases
- frequency threshold / promotion policy
- Zipfian stream benchmarks

## Next: Hybrid Join

- index-driven useful partition loads from oldest queue key
- random delete from queue / hash table on match
- support intermittent streams (disk phase without new arrivals)

## Later: UI

Build a thin UI on top of `JoinRunner` / metrics:

- choose algorithm (MESHJOIN / R-MESHJOIN / later Cache / Hybrid)
- tune `w`, `b`, `l`, page size
- live counters: throughput, `|H|`, pages read, matches
- start/stop stream and visualize backlog

The join core should stay UI-agnostic; the UI should call the same runner API used by demos and benchmarks.
