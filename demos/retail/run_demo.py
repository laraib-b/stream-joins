"""Run R-MESHJOIN on the small retail sample and load a SQLite star schema."""

from __future__ import annotations

import argparse
import sqlite3
from datetime import datetime
from pathlib import Path

import pandas as pd

from stream_joins import CsvRelation, JoinConfig, JoinRunner, RMeshJoin

ROOT = Path(__file__).resolve().parent
SAMPLE = ROOT / "sample"
SCHEMA = ROOT / "schema.sql"
DB_PATH = ROOT / "demo.sqlite"


def ensure_sample() -> None:
    if (SAMPLE / "sales_stream.csv").exists():
        return
    from demos.retail.prepare_sample import main as prepare_main

    prepare_main(["--n", "800"])


def init_db(conn: sqlite3.Connection) -> None:
    conn.executescript(SCHEMA.read_text(encoding="utf-8"))
    stores = pd.read_csv(SAMPLE / "stores.csv")
    stores.to_sql("dim_store", conn, if_exists="append", index=False)


def load_time(conn: sqlite3.Connection, event_time: str) -> int:
    ts = pd.Timestamp(event_time)
    full_date = ts.date().isoformat()
    is_weekend = 1 if ts.dayofweek >= 5 else 0
    conn.execute(
        """
        insert or ignore into dim_time (event_time, full_date, month_num, year_num, is_weekend)
        values (?, ?, ?, ?, ?)
        """,
        (ts.isoformat(sep=" "), full_date, int(ts.month), int(ts.year), is_weekend),
    )
    row = conn.execute(
        "select time_id from dim_time where event_time = ?",
        (ts.isoformat(sep=" "),),
    ).fetchone()
    return int(row[0])


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Retail R-MESHJOIN demo")
    parser.add_argument("--w", type=int, default=25)
    parser.add_argument("--b", type=int, default=4)
    parser.add_argument("--l", type=int, default=2)
    parser.add_argument("--page-size", type=int, default=10)
    args = parser.parse_args(argv)

    ensure_sample()
    if DB_PATH.exists():
        DB_PATH.unlink()

    config = JoinConfig(w=args.w, b=args.b, l=args.l, page_size=args.page_size)
    customers = CsvRelation(SAMPLE / "customer_master.csv", page_size=config.page_size, join_key="customer_id")
    products = CsvRelation(SAMPLE / "product_master.csv", page_size=config.page_size, join_key="product_id")
    stream = pd.read_csv(SAMPLE / "sales_stream.csv").to_dict("records")

    # Pass 1: enrich with customer master
    cust_join = RMeshJoin(customers, config)
    after_cust = JoinRunner(cust_join).run(stream).rows

    # Pass 2: enrich with product master
    prod_join = RMeshJoin(products, config)
    enriched = JoinRunner(prod_join).run(after_cust).rows

    conn = sqlite3.connect(DB_PATH)
    init_db(conn)
    for row in enriched:
        conn.execute(
            """
            insert or ignore into dim_customer (customer_id, gender, age_group, city_category)
            values (?, ?, ?, ?)
            """,
            (row["customer_id"], row["gender"], row["age_group"], row["city_category"]),
        )
        conn.execute(
            """
            insert or ignore into dim_product (product_id, product_name, product_category)
            values (?, ?, ?)
            """,
            (row["product_id"], row["product_name"], row["product_category"]),
        )
        time_id = load_time(conn, str(row["event_time"]))
        revenue = float(row["quantity"]) * float(row["unit_price"])
        conn.execute(
            """
            insert into fact_sales
            (transaction_id, customer_id, product_id, store_id, time_id, quantity, revenue)
            values (?, ?, ?, ?, ?, ?, ?)
            """,
            (
                str(row["transaction_id"]),
                str(row["customer_id"]),
                str(row["product_id"]),
                int(row["store_id"]),
                time_id,
                int(row["quantity"]),
                revenue,
            ),
        )
    conn.commit()

    n_facts = conn.execute("select count(*) from fact_sales").fetchone()[0]
    total_rev = conn.execute("select round(sum(revenue), 2) from fact_sales").fetchone()[0]
    print("algorithm: R-MESHJOIN")
    print(f"config: w={config.w} b={config.b} l={config.l} page_size={config.page_size}")
    print(f"customer pass matches: {cust_join.metrics.matches_emitted}")
    print(f"product pass matches:  {prod_join.metrics.matches_emitted}")
    print(f"facts loaded: {n_facts}")
    print(f"total revenue: {total_rev}")
    print(f"sqlite db: {DB_PATH}")
    print("run demos/retail/queries_light.sql against the sqlite db for light OLAP")
    conn.close()


if __name__ == "__main__":
    main()
