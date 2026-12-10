# Algorithm notes

## Problem

Join a fast update stream `S` with a large disk-resident relation `R` under limited memory. This is a core operation in near-real-time / active data warehousing (for example, enriching transactions with master data).

## MESHJOIN

Components:

- stream chunk size `w`
- hash table `H` of active stream tuples keyed by join attribute
- queue `Q` of chunk metadata in arrival order
- cyclic page scan of `R`
- disk buffer of `b` pages

A stream tuple remains in memory until it has observed one full scan of `R`. Each page read is amortized across all tuples currently in the window.

## R-MESHJOIN

R-MESHJOIN keeps the same architecture and adds logical disk-buffer partitions:

- physical disk buffer size: `b` pages
- logical partitions: `l`
- pages per logical probe: `b_P = b / l`

Each iteration probes one logical partition, then continues the stream window. A physical reread of `b` pages happens when the logical cycle over the current disk buffer completes. Setting `l = 1` recovers MESHJOIN.

This decoupling lets disk-buffer size be tuned independently of `|R|`, clarifying the memory trade-off between the disk buffer and hash table `H`.

## This repository

- `MeshJoin` implements the baseline
- `RMeshJoin` implements the reduced variant
- `CacheJoin` / `HybridJoin` are interface stubs for later work
- the retail demo is a small optional application layer, not the research focus
