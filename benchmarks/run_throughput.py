"""Compare MESHJOIN vs R-MESHJOIN throughput on synthetic data."""

from __future__ import annotations

import argparse
import csv
from pathlib import Path

from stream_joins import CsvRelation, JoinConfig, MeshJoin, RMeshJoin
import pandas as pd

from benchmarks.generate_synthetic import generate


def run_one(algo: str, relation_path: Path, stream_path: Path, config: JoinConfig) -> dict:
    relation = CsvRelation(relation_path, page_size=config.page_size, join_key="id")
    stream = pd.read_csv(stream_path).to_dict("records")
    if algo == "meshjoin":
        join = MeshJoin(
            relation,
            JoinConfig(w=config.w, b=config.b, l=1, page_size=config.page_size),
        )
    else:
        join = RMeshJoin(relation, config)
    rows = join.join_all(stream)
    return {
        "algo": algo,
        "w": config.w,
        "b": config.b,
        "l": config.l,
        "page_size": config.page_size,
        "n_r": relation.n_tuples,
        "n_s": len(stream),
        "matches": len(rows),
        "elapsed_seconds": round(join.metrics.elapsed_seconds, 6),
        "throughput_tps": round(join.metrics.throughput_tps, 2),
        "pages_read": join.metrics.pages_read,
        "logical_probes": join.metrics.logical_probes,
    }


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Throughput microbenchmark")
    parser.add_argument("--n-r", type=int, default=1000)
    parser.add_argument("--n-s", type=int, default=2000)
    parser.add_argument("--w", type=int, default=50)
    parser.add_argument("--b", type=int, default=4)
    parser.add_argument("--l", type=int, default=2)
    parser.add_argument("--page-size", type=int, default=25)
    parser.add_argument("--out", type=Path, default=Path("benchmarks/out/throughput.csv"))
    args = parser.parse_args(argv)

    synth = Path("benchmarks/out/synth")
    generate(args.n_r, args.n_s, synth)
    config = JoinConfig(w=args.w, b=args.b, l=args.l, page_size=args.page_size)

    results = [
        run_one("meshjoin", synth / "relation.csv", synth / "stream.csv", config),
        run_one("r-meshjoin", synth / "relation.csv", synth / "stream.csv", config),
    ]
    args.out.parent.mkdir(parents=True, exist_ok=True)
    with args.out.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=list(results[0].keys()))
        writer.writeheader()
        writer.writerows(results)
    for row in results:
        print(row)
    print(f"wrote {args.out}")


if __name__ == "__main__":
    main()
