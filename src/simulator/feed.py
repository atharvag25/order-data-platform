"""Simulated daily feed: releases Olist orders by purchase date.

Usage:
    python -m src.simulator.feed --start 2017-01-01 --end 2017-01-07

Rerunning a date replaces that batch folder, so replays and backfills are safe.
Limitation: each order is released in its final state (status, delivery dates),
which a real feed would not know on the purchase date.
"""
import argparse
import json
import shutil
from datetime import date, timedelta
from pathlib import Path

import pandas as pd

ORDERS = "olist_orders_dataset.csv"
CUSTOMERS = "olist_customers_dataset.csv"
ORDER_CHILDREN = [
    "olist_order_items_dataset.csv",
    "olist_order_payments_dataset.csv",
    "olist_order_reviews_dataset.csv",
]
STATIC = [
    "olist_products_dataset.csv",
    "olist_sellers_dataset.csv",
    "olist_geolocation_dataset.csv",
    "product_category_name_translation.csv",
]


def _read(path: Path) -> pd.DataFrame:
    # Everything as text: the feed must not change source values.
    return pd.read_csv(path, dtype=str, keep_default_na=False, encoding="utf-8-sig")


def load_source(raw_dir: Path) -> dict:
    return {name: _read(raw_dir / name) for name in [ORDERS, CUSTOMERS, *ORDER_CHILDREN]}


def build_batch(source: dict, day: date) -> dict:
    orders = source[ORDERS]
    day_orders = orders[orders["order_purchase_timestamp"].str[:10] == day.isoformat()]
    batch = {ORDERS: day_orders}

    customers = source[CUSTOMERS]
    batch[CUSTOMERS] = customers[customers["customer_id"].isin(day_orders["customer_id"])]

    for name in ORDER_CHILDREN:
        table = source[name]
        batch[name] = table[table["order_id"].isin(day_orders["order_id"])]
    return batch


def write_batch(batch: dict, day: date, out_dir: Path) -> Path:
    final = out_dir / f"batch_date={day.isoformat()}"
    tmp = out_dir / f".tmp_{day.isoformat()}"
    shutil.rmtree(tmp, ignore_errors=True)
    tmp.mkdir(parents=True)

    for name, table in batch.items():
        table.to_csv(tmp / name, index=False, encoding="utf-8")

    manifest = {
        "batch_date": day.isoformat(),
        "row_counts": {name: len(table) for name, table in batch.items()},
    }
    (tmp / "manifest.json").write_text(json.dumps(manifest, indent=2), encoding="utf-8")

    # Swap in only after every file is written.
    shutil.rmtree(final, ignore_errors=True)
    tmp.rename(final)
    return final


def copy_static(raw_dir: Path, out_dir: Path) -> None:
    static_dir = out_dir / "static"
    static_dir.mkdir(parents=True, exist_ok=True)
    for name in STATIC:
        shutil.copyfile(raw_dir / name, static_dir / name)


def run(raw_dir: Path, out_dir: Path, start: date, end: date) -> int:
    if end < start:
        raise ValueError("end date is before start date")
    source = load_source(raw_dir)
    copy_static(raw_dir, out_dir)

    day, batches = start, 0
    while day <= end:
        write_batch(build_batch(source, day), day, out_dir)
        day += timedelta(days=1)
        batches += 1
    return batches


def main() -> None:
    parser = argparse.ArgumentParser(description="Release Olist data day by day.")
    parser.add_argument("--start", type=date.fromisoformat, required=True)
    parser.add_argument("--end", type=date.fromisoformat, help="defaults to --start")
    parser.add_argument("--raw-dir", type=Path, default=Path("data/raw"))
    parser.add_argument("--out-dir", type=Path, default=Path("data/landing"))
    args = parser.parse_args()

    batches = run(args.raw_dir, args.out_dir, args.start, args.end or args.start)
    print(f"Wrote {batches} batch(es) to {args.out_dir}")


if __name__ == "__main__":
    main()
    