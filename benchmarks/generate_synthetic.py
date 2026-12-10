"""Generate synthetic stream and relation for throughput experiments."""

from __future__ import annotations

import argparse
from pathlib import Path

import pandas as pd


def generate(n_r: int, n_s: int, out_dir: Path) -> None:
    out_dir.mkdir(parents=True, exist_ok=True)
    relation = pd.DataFrame(
        {
            "id": [f"K{i}" for i in range(n_r)],
            "attr": [f"A{i % 17}" for i in range(n_r)],
        }
    )
    # Uniform foreign keys into R.
    stream = pd.DataFrame(
        {
            "txn": [f"T{i}" for i in range(n_s)],
            "id": [f"K{i % n_r}" for i in range(n_s)],
            "payload": [i for i in range(n_s)],
        }
    )
    relation.to_csv(out_dir / "relation.csv", index=False)
    stream.to_csv(out_dir / "stream.csv", index=False)
    print(f"wrote {out_dir} (|R|={n_r}, |S|={n_s})")


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--n-r", type=int, default=2000)
    parser.add_argument("--n-s", type=int, default=5000)
    parser.add_argument("--out", type=Path, default=Path("benchmarks/out/synth"))
    args = parser.parse_args(argv)
    generate(args.n_r, args.n_s, args.out)


if __name__ == "__main__":
    main()
