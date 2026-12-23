"""Glue entry point for the bronze layer. The logic stays in src/bronze/ingest.py.

Job parameters: --landing, --bronze, --start, --end (and --extra-py-files for src.zip).
"""
import argparse
from datetime import date, timedelta

from pyspark.sql import SparkSession

from src.bronze import ingest


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--landing", required=True)
    parser.add_argument("--bronze", required=True)
    parser.add_argument("--start", type=date.fromisoformat, required=True)
    parser.add_argument("--end", type=date.fromisoformat, required=True)
    args, _ = parser.parse_known_args()  # Glue adds its own arguments

    # Not ingest.get_spark(): that one forces local mode.
    spark = SparkSession.builder.getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")

    print("static", ingest.ingest_static(spark, args.landing, args.bronze))
    day = args.start
    while day <= args.end:
        print(day, ingest.ingest_batch(spark, args.landing, args.bronze, day))
        day += timedelta(days=1)


if __name__ == "__main__":
    main()