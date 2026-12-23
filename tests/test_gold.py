from datetime import datetime
from decimal import Decimal

import pytest

from src.bronze import ingest
from src.gold import build


def day(d):
    return datetime(2017, 1, d, 12, 0)


def write(spark, silver, table, schema, rows):
    spark.createDataFrame(rows, schema).write.mode("overwrite").parquet(f"{silver}/{table}")


def make_silver(spark, silver, product_id="p1"):
    write(spark, silver, "orders",
          "order_id string, customer_id string, order_status string, order_purchase_timestamp timestamp, "
          "order_approved_at timestamp, order_delivered_carrier_date timestamp, "
          "order_delivered_customer_date timestamp, order_estimated_delivery_date timestamp, dq_flags string",
          [("late", "c1", "delivered", day(1), day(1), day(2), day(6), day(5), None),
           ("ontime", "c2", "delivered", day(3), day(3), day(4), day(5), day(5), None),
           ("open", "c3", "canceled", day(4), None, None, None, day(9), None)])
    write(spark, silver, "customers",
          "customer_id string, customer_unique_id string, customer_zip_code_prefix string, "
          "customer_city string, customer_state string",
          [("c1", "u1", "09790", "a", "SP"), ("c2", "u1", "20000", "b", "RJ"), ("c3", "u2", "30000", "c", "MG")])
    write(spark, silver, "order_items",
          "order_id string, order_item_id int, product_id string, seller_id string, "
          "shipping_limit_date timestamp, price decimal(10,2), freight_value decimal(10,2)",
          [("late", 1, product_id, "s1", day(2), Decimal("10.00"), Decimal("1.00")),
           ("late", 2, product_id, "s1", day(2), Decimal("20.00"), Decimal("1.00"))])
    write(spark, silver, "order_payments", "order_id string, payment_value decimal(10,2)",
          [("late", Decimal("12.00")), ("late", Decimal("20.00"))])
    write(spark, silver, "order_reviews", "order_id string, review_score int", [("late", 1)])
    write(spark, silver, "products",
          "product_id string, product_category_name string, product_name_length int, "
          "product_description_length int, product_photos_qty int, product_weight_g int, "
          "product_length_cm int, product_height_cm int, product_width_cm int",
          [("p1", "beleza", 1, 1, 1, 1, 1, 1, 1)])
    write(spark, silver, "sellers",
          "seller_id string, seller_zip_code_prefix string, seller_city string, seller_state string",
          [("s1", "01000", "a", "SP")])
    write(spark, silver, "product_category_name_translation",
          "product_category_name string, product_category_name_english string", [("beleza", "beauty")])


@pytest.fixture(scope="module")
def spark():
    session = ingest.get_spark()
    yield session
    session.stop()


def rows(spark, gold, table, key):
    return {r[key]: r.asDict() for r in spark.read.parquet(f"{gold}/{table}").collect()}


def test_star_schema_has_no_double_counting(spark, tmp_path):
    silver, gold = (tmp_path / "silver").as_posix(), (tmp_path / "gold").as_posix()
    make_silver(spark, silver)
    build.build(spark, silver, gold)
    counts = build.build(spark, silver, gold)  # rerun

    orders = rows(spark, gold, "fact_orders", "order_id")
    assert counts["fact_orders"] == 3 and counts["fact_order_items"] == 2
    assert orders["late"]["items_value"] == Decimal("30.00")
    assert orders["late"]["payment_value"] == Decimal("32.00")
    assert orders["late"]["is_late"] is True and orders["late"]["days_late"] == 1
    assert orders["ontime"]["is_late"] is False
    assert orders["open"]["is_late"] is None and orders["open"]["item_count"] == 0

    customer = rows(spark, gold, "dim_customers", "customer_unique_id")["u1"]
    assert customer["customer_state"] == "RJ" and customer["has_multiple_states"] is True
    assert counts["dim_date"] == 4


def test_failed_build_keeps_the_previous_gold(spark, tmp_path):
    silver, gold = (tmp_path / "silver").as_posix(), (tmp_path / "gold").as_posix()
    make_silver(spark, silver)
    build.build(spark, silver, gold)
    make_silver(spark, silver, product_id="missing")

    with pytest.raises(ValueError, match="unknown product_id"):
        build.build(spark, silver, gold)
    assert spark.read.parquet(f"{gold}/fact_order_items").first()["product_id"] == "p1"

def test_publish_keeps_one_previous_gold(spark, tmp_path):
    silver, gold = (tmp_path / "silver").as_posix(), (tmp_path / "gold").as_posix()
    make_silver(spark, silver)
    build.build(spark, silver, gold)
    build.build(spark, silver, gold)

    assert spark.read.parquet(f"{gold}_previous/fact_orders").count() == 3
    assert not (tmp_path / "gold_staging").exists()
    assert not (tmp_path / "gold" / "gold_staging").exists()