"""Create a tiny deterministic retail sample for the demo and CI.

By default this generates synthetic data (no large UCI file required).
Optional: pass --from-uci path/to/OnlineRetail.xlsx to downsample a real file.
"""

from __future__ import annotations

import argparse
import hashlib
from pathlib import Path

import pandas as pd

SAMPLE_DIR = Path(__file__).resolve().parent / "sample"


def md5_mod(text: str, n: int) -> int:
    hex8 = hashlib.md5(str(text).encode("utf-8")).hexdigest()[:8]
    return int(hex8, 16) % n


def build_synthetic(n_txns: int = 800, n_customers: int = 40, n_products: int = 50) -> dict[str, pd.DataFrame]:
    customers = []
    genders = ["Male", "Female"]
    ages = ["18-25", "26-35", "36-45", "46-50", "51-55"]
    for i in range(1, n_customers + 1):
        cid = f"C{i:03d}"
        customers.append(
            {
                "customer_id": cid,
                "gender": genders[md5_mod(cid, 2)],
                "age_group": ages[md5_mod(cid + "age", len(ages))],
                "city_category": ["A", "B", "C"][md5_mod(cid, 3)],
            }
        )

    categories = ["Toys", "Books", "Kitchen", "Jewelry", "Garden"]
    products = []
    for i in range(1, n_products + 1):
        pid = f"P{i:03d}"
        products.append(
            {
                "product_id": pid,
                "product_name": f"Product {i}",
                "product_category": categories[md5_mod(pid + "cat", len(categories))],
                "unit_price": round(1.5 + md5_mod(pid, 20), 2),
            }
        )

    stream_rows = []
    for i in range(1, n_txns + 1):
        tid = f"T{i:04d}"
        cid = f"C{(md5_mod(tid, n_customers) + 1):03d}"
        pid = f"P{(md5_mod(tid + 'p', n_products) + 1):03d}"
        price = next(p["unit_price"] for p in products if p["product_id"] == pid)
        qty = 1 + md5_mod(tid + "q", 5)
        month = 1 + md5_mod(tid + "m", 12)
        day = 1 + md5_mod(tid + "d", 28)
        stream_rows.append(
            {
                "transaction_id": tid,
                "customer_id": cid,
                "product_id": pid,
                "quantity": qty,
                "unit_price": price,
                "event_time": f"2011-{month:02d}-{day:02d} 10:00:00",
                "store_id": 1 + md5_mod(tid, 3),
            }
        )

    stores = pd.DataFrame(
        [
            {"store_id": 1, "store_name": "Online", "city": "Web"},
            {"store_id": 2, "store_name": "Central", "city": "London"},
            {"store_id": 3, "store_name": "North", "city": "Manchester"},
        ]
    )
    return {
        "customers": pd.DataFrame(customers),
        "products": pd.DataFrame(products),
        "stream": pd.DataFrame(stream_rows),
        "stores": stores,
    }


def build_from_uci(xlsx_path: Path, n_txns: int = 1000) -> dict[str, pd.DataFrame]:
    raw = pd.read_excel(xlsx_path)
    raw = raw.rename(
        columns={
            "InvoiceNo": "transaction_id",
            "StockCode": "product_id",
            "Description": "product_name",
            "Quantity": "quantity",
            "InvoiceDate": "event_time",
            "UnitPrice": "unit_price",
            "CustomerID": "customer_id",
        }
    )
    df = raw.dropna(subset=["customer_id"]).copy()
    df = df[(df["quantity"] > 0) & (df["unit_price"] > 0)]
    df = df[~df["transaction_id"].astype(str).str.startswith("C")]
    df = df.head(n_txns).copy()
    df["transaction_id"] = df["transaction_id"].astype(str)
    df["customer_id"] = df["customer_id"].astype(int).astype(str)
    df["product_id"] = df["product_id"].astype(str)
    df["store_id"] = 1

    customers = (
        df[["customer_id"]]
        .drop_duplicates()
        .assign(
            gender=lambda x: x["customer_id"].map(lambda c: ["Male", "Female"][md5_mod(c, 2)]),
            age_group=lambda x: x["customer_id"].map(
                lambda c: ["18-25", "26-35", "36-45", "46-50"][md5_mod(c + "age", 4)]
            ),
            city_category=lambda x: x["customer_id"].map(lambda c: ["A", "B", "C"][md5_mod(c, 3)]),
        )
    )
    products = (
        df.sort_values("product_name")
        .groupby("product_id", as_index=False)
        .agg(product_name=("product_name", "last"), unit_price=("unit_price", "median"))
    )
    products["product_category"] = products["product_id"].map(
        lambda p: ["Toys", "Books", "Kitchen", "Jewelry", "Garden"][md5_mod(p + "cat", 5)]
    )
    stream = df[
        ["transaction_id", "customer_id", "product_id", "quantity", "unit_price", "event_time", "store_id"]
    ].copy()
    stores = pd.DataFrame(
        [
            {"store_id": 1, "store_name": "Online", "city": "Web"},
            {"store_id": 2, "store_name": "Central", "city": "London"},
            {"store_id": 3, "store_name": "North", "city": "Manchester"},
        ]
    )
    return {
        "customers": customers,
        "products": products,
        "stream": stream,
        "stores": stores,
    }


def write_sample(frames: dict[str, pd.DataFrame], out_dir: Path = SAMPLE_DIR) -> Path:
    out_dir.mkdir(parents=True, exist_ok=True)
    frames["customers"].to_csv(out_dir / "customer_master.csv", index=False)
    frames["products"].to_csv(out_dir / "product_master.csv", index=False)
    frames["stream"].to_csv(out_dir / "sales_stream.csv", index=False)
    frames["stores"].to_csv(out_dir / "stores.csv", index=False)
    (out_dir / "README.md").write_text(
        "Tiny demo sample for stream-relation joins.\n"
        "Synthetic by default. Optional UCI Online Retail downsample via prepare_sample.py.\n"
        "Citation: Chen, D., Sain, S. L., and Guo, K. Online Retail. UCI ML Repository.\n"
        "https://archive.ics.uci.edu/dataset/352/online+retail\n",
        encoding="utf-8",
    )
    return out_dir


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Prepare small retail sample CSVs")
    parser.add_argument("--from-uci", type=Path, default=None, help="Optional Online Retail xlsx path")
    parser.add_argument("--n", type=int, default=800, help="Approximate stream size")
    args = parser.parse_args(argv)
    if args.from_uci:
        frames = build_from_uci(args.from_uci, n_txns=args.n)
    else:
        frames = build_synthetic(n_txns=args.n)
    out = write_sample(frames)
    print(f"wrote sample to {out}")


if __name__ == "__main__":
    main()
