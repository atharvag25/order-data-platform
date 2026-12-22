"""Silver layer: apply quality rules to bronze, cast types, quarantine bad rows.

Usage:
    python -m src.silver.transform --start 2017-01-01 --end 2017-01-07

Rules (pandas, src/quality_checks.py) only detect. Spark casts and writes.
Kept rows carry flagged rule ids in dq_flags; removed rows go to quarantine
with their original text values, dq_rule and dq_reason.
"""
import argparse
import json
import os
import sys
from datetime import date, timedelta

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from src import quality_checks as qc
from src.bronze.ingest import get_spark

os.environ.setdefault("PYSPARK_PYTHON", sys.executable)

TYPES = {
    "orders": {
        "order_purchase_timestamp": "timestamp",
        "order_approved_at": "timestamp",
        "order_delivered_carrier_date": "timestamp",
        "order_delivered_customer_date": "timestamp",
        "order_estimated_delivery_date": "timestamp",
    },
    "customers": {},
    "order_items": {
        "order_item_id": "int",
        "shipping_limit_date": "timestamp",
        "price": "decimal(10,2)",
        "freight_value": "decimal(10,2)",
    },
    "order_payments": {
        "payment_sequential": "int",
        "payment_installments": "int",
        "payment_value": "decimal(10,2)",
    },
    "order_reviews": {
        "review_score": "int",
        "review_creation_date": "timestamp",
        "review_answer_timestamp": "timestamp",
    },
    "products": {
        "product_name_length": "int",
        "product_description_length": "int",
        "product_photos_qty": "int",
        "product_weight_g": "int",
        "product_length_cm": "int",
        "product_height_cm": "int",
        "product_width_cm": "int",
    },
}

# DQ12 fix: English names missing from the source table, plus DQ09's "unknown".
EXTRA_TRANSLATIONS = [
    ("pc_gamer", "pc_gamer"),
    ("portateis_cozinha_e_preparadores_de_alimentos", "portable_kitchen_food_preparers"),
    ("unknown", "unknown"),
]

ISSUE_SCHEMA = "array<struct<_row_id:bigint,dq_rule:string,dq_reason:string,drop_row:boolean>>"


def issues_frame(spark: SparkSession, issues: list) -> DataFrame:
    """Build the issues table inside Spark; createDataFrame is slow on Windows."""
    names = ("_row_id", "dq_rule", "dq_reason", "drop_row")
    payload = json.dumps([dict(zip(names, issue)) for issue in issues])
    rows = F.explode(F.from_json(F.lit(payload), ISSUE_SCHEMA))
    return spark.range(1).select(rows.alias("r")).select("r.*")


def _issues(found, drop=None) -> list:
    """Turn a rule's output into (row_id, rule, reason, drop) tuples."""
    out = []
    for row_id, rule, reason in zip(found["_row_id"], found[qc.DQ_RULE_COL], found[qc.DQ_REASON_COL]):
        removed = qc.RULE_ACTIONS.get(rule) == "quarantine" if drop is None else drop
        out.append((int(row_id), rule, reason, removed))
    return out


def _manual(frame, mask, rule: str, reason: str) -> list:
    return [(int(i), rule, reason, True) for i in frame.loc[mask, "_row_id"]]


def detect(tables: dict) -> dict:
    """Run the rules on one batch of pandas tables. Returns issues per table."""
    orders, items = tables["orders"], tables["order_items"]
    issues = {
        name: _manual(df, df["_type_error"] != "", "TYPE", "value does not match column type")
        for name, df in tables.items()
    }

    for rule in (
        qc.dq02_delivered_without_approval,
        qc.dq03_delivered_without_carrier_date,
        qc.dq04_delivered_without_customer_date,
        qc.dq05_undelivered_with_customer_date,
        qc.dq06_delivery_before_carrier_pickup,
        qc.inv01_delivery_before_purchase,
        qc.inv02_approval_before_purchase,
    ):
        issues["orders"] += _issues(rule(orders))
    issues["orders"] += _issues(qc.dq08_orders_without_items(orders, items))
    issues["order_items"] += _issues(qc.inv03_items_without_order(items, orders))
    issues["customers"] += _issues(qc.dq13_customer_in_multiple_states(tables["customers"]))

    # DQ07: remove older reviews of an order. A review_id shared by different
    # orders is only flagged, because each order keeps its latest review.
    reviews = qc.dq07_duplicate_reviews(tables["order_reviews"])
    older = reviews[qc.DQ_REASON_COL].str.contains("older review")
    issues["order_reviews"] += _issues(reviews[older], drop=True)
    issues["order_reviews"] += _issues(reviews[~older], drop=False)

    # Children of a removed order are removed too, so gold has no orphans.
    removed_rows = {row_id for row_id, _, _, drop in issues["orders"] if drop}
    removed_orders = orders.loc[orders["_row_id"].isin(removed_rows), "order_id"]
    for name in ("order_items", "order_payments", "order_reviews"):
        child = tables[name]
        issues[name] += _manual(
            child, child["order_id"].isin(removed_orders), "PARENT", "parent order was quarantined"
        )
    return issues


def prepare(df: DataFrame, table: str) -> DataFrame:
    """Add a stable row id and mark values that cannot be cast."""
    data = [c for c in df.columns if not c.startswith("_")]
    errors = [
        F.when(F.col(c).isNotNull() & F.col(c).cast(t).isNull(), F.lit(c))
        for c, t in TYPES.get(table, {}).items()
    ]
    type_error = F.concat_ws(",", *errors) if errors else F.lit("")
    return df.select(
        *data,
        "_batch_id",
        "_source_file",
        "_ingested_at",
        type_error.alias("_type_error"),
        F.monotonically_increasing_id().alias("_row_id"),
    ).cache()


def to_pandas(df: DataFrame):
    return df.drop("_batch_id", "_source_file", "_ingested_at").toPandas()


def split(spark: SparkSession, df: DataFrame, table: str, issues: list):
    """Return (clean typed rows, quarantined original rows)."""
    found = (
        issues_frame(spark, issues)
        .groupBy("_row_id")
        .agg(
            F.max("drop_row").alias("drop_row"),
            F.concat_ws(",", F.sort_array(F.collect_set("dq_rule"))).alias("dq_rule"),
            F.concat_ws("; ", F.sort_array(F.collect_set("dq_reason"))).alias("dq_reason"),
        )
    )
    joined = df.join(found, "_row_id", "left")
    removed = F.coalesce(F.col("drop_row"), F.lit(False))
    helpers = ["_row_id", "_type_error", "drop_row"]

    bad = joined.where(removed).drop(*helpers)

    types = TYPES.get(table, {})
    good = joined.where(~removed).withColumnRenamed("dq_rule", "dq_flags").drop("dq_reason", *helpers)
    good = good.select(
        *[F.col(c).cast(types[c]).alias(c) if c in types else F.col(c) for c in good.columns]
    )
    return good, bad


def transform_batch(spark: SparkSession, bronze: str, silver: str, quarantine: str, day: date) -> dict:
    part = f"batch_date={day.isoformat()}"
    frames = {
        name: prepare(spark.read.parquet(f"{bronze}/{name}/{part}"), name)
        for name in ("orders", "customers", "order_items", "order_payments", "order_reviews")
    }
    issues = detect({name: to_pandas(df) for name, df in frames.items()})

    counts = {}
    for name, df in frames.items():
        good, bad = split(spark, df, name, issues[name])
        good.write.mode("overwrite").parquet(f"{silver}/{name}/{part}")
        bad.write.mode("overwrite").parquet(f"{quarantine}/{name}/{part}")
        total, kept, removed = df.count(), good.count(), bad.count()
        if kept + removed != total:
            raise RuntimeError(f"{day} {name}: {total} in, {kept} kept, {removed} quarantined")
        counts[name] = (kept, removed)
        df.unpersist()
    return counts


def transform_static(spark: SparkSession, bronze: str, silver: str, quarantine: str) -> dict:
    raw = spark.read.parquet(f"{bronze}/products")
    renamed = raw.toDF(*[qc.MISSPELLED_COLUMNS.get(c, c) for c in raw.columns])  # DQ11
    products = prepare(renamed, "products")
    pdf = to_pandas(products)
    issues = _manual(pdf, pdf["_type_error"] != "", "TYPE", "value does not match column type")
    issues += _issues(qc.dq09_products_missing_attributes(pdf), drop=False)
    issues += _issues(qc.dq10_products_missing_dimensions(pdf), drop=False)
    good, bad = split(spark, products, "products", issues)
    good = good.fillna({"product_category_name": "unknown"})  # DQ09
    good.write.mode("overwrite").parquet(f"{silver}/products")
    bad.write.mode("overwrite").parquet(f"{quarantine}/products")

    spark.read.parquet(f"{bronze}/sellers").write.mode("overwrite").parquet(f"{silver}/sellers")

    # DQ01: drop exact duplicates, then one averaged point per zip prefix.
    geo = spark.read.parquet(f"{bronze}/geolocation").drop("_batch_id", "_source_file", "_ingested_at")
    geo.dropDuplicates().groupBy("geolocation_zip_code_prefix").agg(
        F.avg(F.col("geolocation_lat").cast("double")).alias("geolocation_lat"),
        F.avg(F.col("geolocation_lng").cast("double")).alias("geolocation_lng"),
        F.min("geolocation_city").alias("geolocation_city"),
        F.min("geolocation_state").alias("geolocation_state"),
    ).write.mode("overwrite").parquet(f"{silver}/geolocation")

    names = spark.read.parquet(f"{bronze}/product_category_name_translation").select(
        "product_category_name", "product_category_name_english"
    )
    extra = spark.createDataFrame(EXTRA_TRANSLATIONS, names.schema)
    names.unionByName(extra.join(names, "product_category_name", "left_anti")).write.mode(
        "overwrite"
    ).parquet(f"{silver}/product_category_name_translation")

    return {
        t: spark.read.parquet(f"{silver}/{t}").count()
        for t in ("products", "sellers", "geolocation", "product_category_name_translation")
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Build silver and quarantine from bronze.")
    parser.add_argument("--start", type=date.fromisoformat, required=True)
    parser.add_argument("--end", type=date.fromisoformat, help="defaults to --start")
    parser.add_argument("--bronze", default="data/bronze")
    parser.add_argument("--silver", default="data/silver")
    parser.add_argument("--quarantine", default="data/quarantine")
    args = parser.parse_args()

    end = args.end or args.start
    if end < args.start:
        parser.error("end date is before start date")

    spark = get_spark()
    spark.conf.set("spark.sql.shuffle.partitions", "4")
    print("static", transform_static(spark, args.bronze, args.silver, args.quarantine))
    day = args.start
    while day <= end:
        print(day, "(kept, quarantined)", transform_batch(spark, args.bronze, args.silver, args.quarantine, day))
        day += timedelta(days=1)
    spark.stop()


if __name__ == "__main__":
    main()