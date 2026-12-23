"""Glue entry point for the gold layer. The logic stays in src/gold/build.py.

Job parameters: --silver, --gold (and src.zip as library).
"""
import argparse

from pyspark.sql import SparkSession

from src.gold import build


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--silver", required=True)
    parser.add_argument("--gold", required=True)
    args, _ = parser.parse_known_args()  # Glue adds its own arguments

    # Not get_spark(): that one forces local mode.
    spark = SparkSession.builder.getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    spark.conf.set("spark.sql.shuffle.partitions", "4")

    for name, count in build.build(spark, args.silver, args.gold.rstrip("/")).items():
        print(f"{name}: {count}")


if __name__ == "__main__":
    main()