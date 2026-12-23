"""Gold layer: star schema and aggregates, rebuilt from all of silver.

Usage:
    python -m src.gold.build

A full rebuild, so reruns cannot duplicate rows. Tables are written to a staging
folder and published only after every check passes. The old gold is kept in
<gold>_previous. Publishing uses the Hadoop filesystem API, so it works for local
and s3:// paths. It is not atomic: on S3 a rename copies and deletes objects.
"""
import argparse

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from src.bronze.ingest import get_spark


def _date_key(column: str):
    return F.date_format(column, "yyyyMMdd").cast("int")


def build_tables(spark: SparkSession, silver: str) -> dict:
    def read(table: str) -> DataFrame:
        return spark.read.parquet(f"{silver}/{table}")

    orders, items, customers = read("orders"), read("order_items"), read("customers")

    # Aggregate to one row per order BEFORE joining, to avoid double counting.
    item_totals = items.groupBy("order_id").agg(
        F.count("*").alias("item_count"),
        F.sum("price").alias("items_value"),
        F.sum("freight_value").alias("freight_value"),
    )
    payment_totals = read("order_payments").groupBy("order_id").agg(
        F.sum("payment_value").alias("payment_value")
    )
    reviews = read("order_reviews").select("order_id", "review_score")

    # Lateness is compared by day, for delivered orders with a delivery date only.
    delivered = (F.col("order_status") == "delivered") & F.col("order_delivered_customer_date").isNotNull()
    days_late = F.datediff("order_delivered_customer_date", "order_estimated_delivery_date")

    fact_orders = (
        orders.join(customers.select("customer_id", "customer_unique_id", "customer_state"), "customer_id", "left")
        .join(item_totals, "order_id", "left")
        .join(payment_totals, "order_id", "left")
        .join(reviews, "order_id", "left")
        .select(
            "order_id",
            "customer_id",
            "customer_unique_id",
            "customer_state",
            "order_status",
            _date_key("order_purchase_timestamp").alias("purchase_date_key"),
            "order_purchase_timestamp",
            "order_approved_at",
            "order_delivered_carrier_date",
            "order_delivered_customer_date",
            "order_estimated_delivery_date",
            F.when(delivered, F.datediff("order_delivered_customer_date", "order_purchase_timestamp"))
            .alias("delivery_days"),
            F.when(delivered, days_late).alias("days_late"),
            F.when(delivered, days_late > 0).alias("is_late"),
            F.coalesce("item_count", F.lit(0)).alias("item_count"),
            "items_value",
            "freight_value",
            "payment_value",
            "review_score",
            "dq_flags",
        )
    )

    fact_order_items = items.join(
        fact_orders.select("order_id", "customer_unique_id", "order_status", "purchase_date_key"),
        "order_id",
        "inner",
    ).select(
        "order_id", "order_item_id", "product_id", "seller_id", "customer_unique_id",
        "order_status", "purchase_date_key", "shipping_limit_date", "price", "freight_value",
    )

    # One row per person: location from the latest order; DQ13 over all customers.
    history = customers.join(orders.select("customer_id", "order_purchase_timestamp"), "customer_id")
    latest = Window.partitionBy("customer_unique_id").orderBy(
        F.col("order_purchase_timestamp").desc(), F.col("customer_id")
    )
    states = history.groupBy("customer_unique_id").agg(
        (F.countDistinct("customer_state") > 1).alias("has_multiple_states")
    )
    dim_customers = (
        history.withColumn("_rank", F.row_number().over(latest))
        .where("_rank = 1")
        .select("customer_unique_id", "customer_zip_code_prefix", "customer_city", "customer_state")
        .join(states, "customer_unique_id")
    )

    translation = read("product_category_name_translation")
    dim_products = read("products").join(translation, "product_category_name", "left").select(
        "product_id", "product_category_name", "product_category_name_english",
        "product_name_length", "product_description_length", "product_photos_qty",
        "product_weight_g", "product_length_cm", "product_height_cm", "product_width_cm",
    )
    dim_sellers = read("sellers").select(
        "seller_id", "seller_zip_code_prefix", "seller_city", "seller_state"
    )

    dim_date = (
        orders.agg(
            F.to_date(F.min("order_purchase_timestamp")).alias("first"),
            F.to_date(F.max("order_purchase_timestamp")).alias("last"),
        )
        .select(F.explode(F.sequence("first", "last")).alias("date"))
        .select(
            _date_key("date").alias("date_key"),
            "date",
            F.year("date").alias("year"),
            F.quarter("date").alias("quarter"),
            F.month("date").alias("month"),
            F.date_format("date", "MMMM").alias("month_name"),
            F.dayofmonth("date").alias("day"),
            F.date_format("date", "EEEE").alias("day_name"),
            F.dayofweek("date").isin(1, 7).alias("is_weekend"),
        )
    )

    month = F.date_format("order_purchase_timestamp", "yyyy-MM").alias("month")
    agg_delivery = (
        fact_orders.where("is_late is not null")
        .groupBy(month, "customer_state")
        .agg(
            F.count("*").alias("delivered_orders"),
            F.sum(F.col("is_late").cast("int")).alias("late_orders"),
            F.avg(F.col("is_late").cast("int")).alias("late_rate"),
            F.avg("delivery_days").alias("avg_delivery_days"),
        )
    )
    agg_sales = (
        fact_order_items.where(~F.col("order_status").isin("canceled", "unavailable"))
        .join(dim_products.select("product_id", "product_category_name_english"), "product_id", "left")
        .join(dim_date.select(F.col("date_key").alias("purchase_date_key"), "year", "month"), "purchase_date_key")
        .groupBy("year", "month", "product_category_name_english")
        .agg(
            F.countDistinct("order_id").alias("orders"),
            F.count("*").alias("items"),
            F.sum("price").alias("revenue"),
            F.sum("freight_value").alias("freight"),
        )
    )

    return {
        "fact_orders": fact_orders,
        "fact_order_items": fact_order_items,
        "dim_customers": dim_customers,
        "dim_products": dim_products,
        "dim_sellers": dim_sellers,
        "dim_date": dim_date,
        "agg_delivery_performance": agg_delivery,
        "agg_sales_performance": agg_sales,
    }


def check(spark: SparkSession, silver: str, tables: dict) -> None:
    """Raise ValueError if the star schema does not reconcile with silver."""
    problems = []

    for table, keys in {
        "fact_orders": ["order_id"],
        "fact_order_items": ["order_id", "order_item_id"],
        "dim_customers": ["customer_unique_id"],
        "dim_products": ["product_id"],
        "dim_sellers": ["seller_id"],
    }.items():
        df = tables[table]
        if df.count() != df.select(*keys).distinct().count():
            problems.append(f"{table}: duplicate key {keys}")

    for fact, source in (("fact_orders", "orders"), ("fact_order_items", "order_items")):
        expected, actual = spark.read.parquet(f"{silver}/{source}").count(), tables[fact].count()
        if expected != actual:
            problems.append(f"{fact}: {actual} rows, silver has {expected}")

    for dim, key in (("dim_products", "product_id"), ("dim_sellers", "seller_id")):
        orphans = tables["fact_order_items"].join(tables[dim], key, "left_anti").count()
        if orphans:
            problems.append(f"fact_order_items: {orphans} rows with unknown {key}")

    if problems:
        raise ValueError("; ".join(problems))


def publish(spark: SparkSession, staging: str, gold: str) -> None:
    """Move staging to gold, keeping the old gold in <gold>_previous."""
    path = spark._jvm.org.apache.hadoop.fs.Path
    fs = path(gold).getFileSystem(spark._jsc.hadoopConfiguration())
    previous = f"{gold}_previous"

    had_gold = fs.exists(path(gold))
    if had_gold:
        fs.delete(path(previous), True)
        if not fs.rename(path(gold), path(previous)):
            raise RuntimeError(f"could not move {gold} to {previous}")
    if not fs.rename(path(staging), path(gold)):
        if had_gold:
            fs.rename(path(previous), path(gold))
        raise RuntimeError(f"could not publish {staging} to {gold}")


def build(spark: SparkSession, silver: str, gold: str) -> dict:
    tables = build_tables(spark, silver)
    check(spark, silver, tables)

    staging = f"{gold}_staging"
    counts = {}
    for name, df in tables.items():
        df.write.mode("overwrite").parquet(f"{staging}/{name}")
        counts[name] = spark.read.parquet(f"{staging}/{name}").count()

    publish(spark, staging, gold)
    return counts


def main() -> None:
    parser = argparse.ArgumentParser(description="Build the gold star schema from silver.")
    parser.add_argument("--silver", default="data/silver")
    parser.add_argument("--gold", default="data/gold")
    args = parser.parse_args()

    spark = get_spark()
    spark.conf.set("spark.sql.shuffle.partitions", "4")
    for name, count in build(spark, args.silver, args.gold).items():
        print(f"{name}: {count}")
    spark.stop()


if __name__ == "__main__":
    main()