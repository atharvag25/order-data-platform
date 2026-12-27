"""Inject known faults into a copy of one bronze batch and check silver catches them.

Usage:
    python -m src.fault_injection --date 2017-11-24 --per-fault 5

Covers the daily-batch rules only. DQ01 and DQ09-DQ12 apply to static tables.
Writes only under --work; data/bronze is read, never changed.
"""
import argparse
import shutil
from datetime import date
from pathlib import Path

import pandas as pd

from src.bronze.ingest import get_spark
from src.silver.transform import transform_batch

TABLES = ("orders", "customers", "order_items", "order_payments", "order_reviews")
FMT = "%Y-%m-%d %H:%M:%S"
REMOVED = {"DQ04", "DQ05", "DQ06", "DQ07", "INV01", "INV02", "INV03", "TYPE"}


def shift(value: str, days: int) -> str:
    return (pd.Timestamp(value) + pd.Timedelta(days=days)).strftime(FMT)


def inject(t: dict, n: int) -> list:
    """Change the tables in place. Returns (fault, rule, table, key) per fault."""
    orders, items, reviews, customers = (
        t["orders"], t["order_items"], t["order_reviews"], t["customers"]
    )
    dates = ["order_purchase_timestamp", "order_approved_at",
             "order_delivered_carrier_date", "order_delivered_customer_date"]
    parsed = orders[dates].apply(pd.to_datetime, errors="coerce")
    clean = (
        (orders["order_status"] == "delivered")
        & parsed.notna().all(axis=1)
        & (parsed["order_approved_at"] >= parsed["order_purchase_timestamp"])
        & (parsed["order_delivered_customer_date"] >= parsed["order_delivered_carrier_date"])
        & orders["order_id"].isin(items["order_id"])
        & orders["order_id"].isin(reviews["order_id"])
    )
    victims = iter(orders.index[clean])
    log = []

    def take():
        return [next(victims) for _ in range(n)]

    def order_fault(rule, change):
        for i in take():
            change(i)
            log.append((rule, rule, "orders", orders.at[i, "order_id"]))

    def put(i, column, value):
        orders.at[i, column] = value

    order_fault("DQ02", lambda i: put(i, "order_approved_at", None))
    order_fault("DQ03", lambda i: put(i, "order_delivered_carrier_date", None))
    order_fault("DQ04", lambda i: put(i, "order_delivered_customer_date", None))
    order_fault("DQ05", lambda i: put(i, "order_status", "shipped"))
    order_fault("DQ06", lambda i: put(i, "order_delivered_customer_date",
                                      shift(orders.at[i, "order_delivered_carrier_date"], -1)))
    order_fault("INV01", lambda i: put(i, "order_delivered_customer_date",
                                       shift(orders.at[i, "order_purchase_timestamp"], -1)))
    order_fault("INV02", lambda i: put(i, "order_approved_at",
                                       shift(orders.at[i, "order_purchase_timestamp"], -1)))

    for i in take():  # bad value in a typed column
        put(i, "order_estimated_delivery_date", "not-a-date")
        log.append(("TYPE orders", "TYPE", "orders", orders.at[i, "order_id"]))

    for i in take():  # invoiced order that lost its items
        order_id = orders.at[i, "order_id"]
        put(i, "order_status", "invoiced")
        put(i, "order_delivered_customer_date", None)
        items.drop(items.index[items["order_id"] == order_id], inplace=True)
        log.append(("DQ08", "DQ08", "orders", order_id))

    for i in take():
        row = items.index[items["order_id"] == orders.at[i, "order_id"]][0]
        items.at[row, "price"] = "abc"
        key = f"{items.at[row, 'order_id']}|{items.at[row, 'order_item_id']}"
        log.append(("TYPE items", "TYPE", "order_items", key))

    orphans, older = [], []
    for k, i in enumerate(take()):
        item = items[items["order_id"] == orders.at[i, "order_id"]].iloc[0].copy()
        item["order_id"] = f"fault-order-{k}"
        orphans.append(item)
        log.append(("INV03", "INV03", "order_items", f"{item['order_id']}|{item['order_item_id']}"))

    for k, i in enumerate(take()):
        review = reviews[reviews["order_id"] == orders.at[i, "order_id"]].iloc[0].copy()
        review["review_id"] = f"fault-review-{k}"
        for column in ("review_creation_date", "review_answer_timestamp"):
            review[column] = shift(review[column], -365)
        older.append(review)
        log.append(("DQ07", "DQ07", "order_reviews", review["review_id"]))

    for i in take():  # one person with two states
        row = customers.index[customers["customer_id"] == orders.at[i, "customer_id"]][0]
        other = customers.index[customers["customer_state"] != customers.at[row, "customer_state"]][0]
        customers.at[row, "customer_unique_id"] = customers.at[other, "customer_unique_id"]
        log.append(("DQ13", "DQ13", "customers", customers.at[row, "customer_id"]))

    t["order_items"] = pd.concat([items, pd.DataFrame(orphans)], ignore_index=True)
    t["order_reviews"] = pd.concat([reviews, pd.DataFrame(older)], ignore_index=True)
    return log


def rules_by_key(folder: Path, table: str, column: str) -> dict:
    df = pd.read_parquet(folder)
    if table == "order_items":
        keys = df["order_id"].astype(str) + "|" + df["order_item_id"].astype(str)
    else:
        key = {"orders": "order_id", "order_reviews": "review_id", "customers": "customer_id"}
        keys = df[key[table]]
    return {k: str(v).split(",") for k, v in zip(keys, df[column].fillna(""))}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--date", type=date.fromisoformat, default=date(2017, 11, 24))
    parser.add_argument("--per-fault", type=int, default=5)
    parser.add_argument("--bronze", default="data/bronze")
    parser.add_argument("--work", default="data/faults")
    args = parser.parse_args()

    work, part = Path(args.work), f"batch_date={args.date.isoformat()}"
    shutil.rmtree(work, ignore_errors=True)
    tables = {name: pd.read_parquet(f"{args.bronze}/{name}/{part}") for name in TABLES}
    log = inject(tables, args.per_fault)

    for name, df in tables.items():
        folder = work / "bronze" / name / part
        folder.mkdir(parents=True)
        df.to_parquet(folder / "part-0.parquet", index=False,
                      coerce_timestamps="us", allow_truncated_timestamps=True)

    spark = get_spark()
    spark.conf.set("spark.sql.shuffle.partitions", "4")
    transform_batch(spark, str(work / "bronze"), str(work / "silver"), str(work / "quarantine"), args.date)
    spark.stop()

    kept, bad = {}, {}
    for table in {entry[2] for entry in log}:
        kept[table] = rules_by_key(work / "silver" / table / part, table, "dq_flags")
        bad[table] = rules_by_key(work / "quarantine" / table / part, table, "dq_rule")

    results = []
    for fault, rule, table, key in log:
        if rule in REMOVED:
            caught = rule in bad[table].get(key, []) and key not in kept[table]
        else:
            caught = rule in kept[table].get(key, [])
        results.append((fault, caught))

    summary = pd.DataFrame(results, columns=["fault", "caught"]).groupby("fault")["caught"].agg(["size", "sum"])
    summary.columns = ["injected", "caught"]
    print(summary.to_string())
    total, hit = len(results), sum(c for _, c in results)
    print(f"\nTOTAL: {hit} of {total} caught ({hit / total:.1%})")


if __name__ == "__main__":
    main()