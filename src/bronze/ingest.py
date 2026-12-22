"""Bronze layer: landing CSVs to Parquet with lineage columns.

Usage:
    python -m src.bronze.ingest --start 2017-01-01 --end 2017-01-07

Source values stay as text. Rerunning a batch overwrites its folder.
Paths are plain strings so the same functions can take s3:// paths later.
"""
import argparse
from datetime import date, timedelta

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

DAILY_TABLES = {
    "orders": "olist_orders_dataset.csv",
    "customers": "olist_customers_dataset.csv",
    "order_items": "olist_order_items_dataset.csv",
    "order_payments": "olist_order_payments_dataset.csv",
    "order_reviews": "olist_order_reviews_dataset.csv",
}
STATIC_TABLES = {
    "products": "olist_products_dataset.csv",
    "sellers": "olist_sellers_dataset.csv",
    "geolocation": "olist_geolocation_dataset.csv",
    "product_category_name_translation": "product_category_name_translation.csv",
}


def get_spark() -> SparkSession:
    return (
        SparkSession.builder.master("local[2]")
        .appName("bronze")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )


def read_csv(spark: SparkSession, path: str) -> DataFrame:
    df = spark.read.csv(
        path, header=True, multiLine=True, escape='"', mode="FAILFAST", encoding="UTF-8"
    )
    return df.toDF(*[c.lstrip("\ufeff") for c in df.columns])


def add_lineage(df: DataFrame, batch_id: str, source_file: str) -> DataFrame:
    return (
        df.withColumn("_batch_id", F.lit(batch_id))
        .withColumn("_source_file", F.lit(source_file))
        .withColumn("_ingested_at", F.current_timestamp())
    )


def ingest_batch(spark: SparkSession, landing: str, bronze: str, day: date) -> dict:
    batch_id = day.isoformat()
    folder = f"{landing}/batch_date={batch_id}"
    manifest = spark.read.json(f"{folder}/manifest.json", multiLine=True).first()
    expected = manifest["row_counts"].asDict()

    # Check every table before writing any, so a bad batch leaves no partial output.
    frames, counts = {}, {}
    for table, filename in DAILY_TABLES.items():
        df = read_csv(spark, f"{folder}/{filename}")
        count = df.count()
        if count != expected[filename]:
            raise ValueError(
                f"{batch_id} {filename}: read {count} rows, manifest says {expected[filename]}"
            )
        frames[table] = add_lineage(df, batch_id, filename)
        counts[table] = count

    for table, df in frames.items():
        df.write.mode("overwrite").parquet(f"{bronze}/{table}/batch_date={batch_id}")
    return counts


def ingest_static(spark: SparkSession, landing: str, bronze: str) -> dict:
    counts = {}
    for table, filename in STATIC_TABLES.items():
        df = add_lineage(read_csv(spark, f"{landing}/static/{filename}"), "static", filename)
        df.write.mode("overwrite").parquet(f"{bronze}/{table}")
        counts[table] = spark.read.parquet(f"{bronze}/{table}").count()
    return counts


def main() -> None:
    parser = argparse.ArgumentParser(description="Ingest landing batches into bronze.")
    parser.add_argument("--start", type=date.fromisoformat, required=True)
    parser.add_argument("--end", type=date.fromisoformat, help="defaults to --start")
    parser.add_argument("--landing", default="data/landing")
    parser.add_argument("--bronze", default="data/bronze")
    args = parser.parse_args()

    end = args.end or args.start
    if end < args.start:
        parser.error("end date is before start date")

    spark = get_spark()
    print("static", ingest_static(spark, args.landing, args.bronze))
    day = args.start
    while day <= end:
        print(day, ingest_batch(spark, args.landing, args.bronze, day))
        day += timedelta(days=1)
    spark.stop()


if __name__ == "__main__":
    main()