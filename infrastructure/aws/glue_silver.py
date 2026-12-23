"""Glue entry point for the silver layer. The logic stays in src/silver/transform.py.

Job parameters: --bronze, --silver, --quarantine, --start, --end (and src.zip as library).
"""
import argparse
from datetime import date, timedelta

from pyspark.sql import SparkSession

from src.silver import transform


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--bronze", required=True)
    parser.add_argument("--silver", required=True)
    parser.add_argument("--quarantine", required=True)
    parser.add_argument("--start", type=date.fromisoformat, required=True)
    parser.add_argument("--end", type=date.fromisoformat, required=True)
    args, _ = parser.parse_known_args()  # Glue adds its own arguments

    # Not get_spark(): that one forces local mode.
    spark = SparkSession.builder.getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    spark.conf.set("spark.sql.shuffle.partitions", "4")

    print("static", transform.transform_static(spark, args.bronze, args.silver, args.quarantine))
    day = args.start
    while day <= args.end:
        counts = transform.transform_batch(spark, args.bronze, args.silver, args.quarantine, day)
        print(day, "(kept, quarantined)", counts)
        day += timedelta(days=1)


if __name__ == "__main__":
    main()