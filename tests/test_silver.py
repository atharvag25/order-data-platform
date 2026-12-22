import csv
import json
from datetime import date

import pytest

from src.bronze import ingest
from src.silver import transform

DAY = date(2017, 1, 1)
T = "2017-01-01 10:00:00"
LATER = "2017-01-02 10:00:00"
LAST = "2017-01-05 10:00:00"

ORDER = ["order_id", "customer_id", "order_status", "order_purchase_timestamp", "order_approved_at",
         "order_delivered_carrier_date", "order_delivered_customer_date", "order_estimated_delivery_date"]
ROWS = {
    "orders": (ORDER, [
        ["ok", "c1", "delivered", T, T, LATER, LAST, LAST],
        ["flag", "c2", "delivered", T, "", LATER, LAST, LAST],     # DQ02
        ["bad", "c3", "delivered", T, T, LAST, LATER, LAST],       # DQ06
        ["typo", "c4", "shipped", T, T, "not a date", "", LAST],   # TYPE
    ]),
    "customers": (["customer_id", "customer_unique_id", "customer_state"],
                  [[f"c{i}", f"u{i}", "SP"] for i in range(1, 5)]),
    "order_items": (["order_id", "order_item_id", "shipping_limit_date", "price", "freight_value"],
                    [[o, "1", LAST, "10.50", "2.00"] for o in ("ok", "flag", "bad", "typo")]),
    "order_payments": (["order_id", "payment_sequential", "payment_installments", "payment_value"],
                       [["ok", "1", "1", "12.50"], ["bad", "1", "1", "12.50"]]),
    "order_reviews": (["review_id", "order_id", "review_score", "review_creation_date", "review_answer_timestamp"],
                      [["r1", "ok", "1", T, T], ["r2", "ok", "5", LATER, LATER]]),
}


@pytest.fixture(scope="module")
def result(tmp_path_factory):
    root = tmp_path_factory.mktemp("silver")
    folder = root / "landing" / f"batch_date={DAY}"
    folder.mkdir(parents=True)
    counts = {}
    for table, filename in ingest.DAILY_TABLES.items():
        header, rows = ROWS[table]
        with open(folder / filename, "w", newline="", encoding="utf-8") as f:
            csv.writer(f).writerows([header, *rows])
        counts[filename] = len(rows)
    (folder / "manifest.json").write_text(json.dumps({"row_counts": counts}))

    spark = ingest.get_spark()
    paths = [(root / n).as_posix() for n in ("landing", "bronze", "silver", "quarantine")]
    landing, bronze, silver, quarantine = paths
    ingest.ingest_batch(spark, landing, bronze, DAY)
    first = transform.transform_batch(spark, bronze, silver, quarantine, DAY)
    second = transform.transform_batch(spark, bronze, silver, quarantine, DAY)

    def read(layer, table):
        return [r.asDict() for r in spark.read.parquet(f"{root.as_posix()}/{layer}/{table}").collect()]

    yield first, second, read
    spark.stop()


def test_bad_orders_and_their_children_are_quarantined(result):
    _, _, read = result
    rejected = {r["order_id"]: r["dq_rule"] for r in read("quarantine", "orders")}
    assert rejected == {"bad": "DQ06", "typo": "TYPE"}
    assert {r["order_id"] for r in read("silver", "order_items")} == {"ok", "flag"}
    assert [r["dq_rule"] for r in read("quarantine", "order_payments")] == ["PARENT"]


def test_flagged_rows_are_kept_with_types(result):
    _, _, read = result
    orders = {r["order_id"]: r for r in read("silver", "orders")}
    assert orders["flag"]["dq_flags"] == "DQ02"
    assert orders["ok"]["dq_flags"] is None
    assert orders["ok"]["order_delivered_customer_date"].year == 2017


def test_only_latest_review_is_kept(result):
    _, _, read = result
    assert [r["review_id"] for r in read("silver", "order_reviews")] == ["r2"]


def test_rerun_gives_the_same_counts(result):
    first, second, read = result
    assert first == second
    assert len(read("silver", "orders")) == 2


def test_static_tables_are_fixed(tmp_path):
    spark = ingest.get_spark()
    landing, bronze, silver, quarantine = [(tmp_path / n).as_posix() for n in ("l", "b", "s", "q")]
    static = tmp_path / "l" / "static"
    static.mkdir(parents=True)
    tables = {
        "products": [["product_id", "product_category_name", "product_name_lenght",
                      "product_description_lenght", "product_photos_qty", "product_weight_g",
                      "product_length_cm", "product_height_cm", "product_width_cm"],
                     ["p1", "", "", "", "", "100", "1", "2", "3"]],
        "sellers": [["seller_id"], ["s1"]],
        "geolocation": [["geolocation_zip_code_prefix", "geolocation_lat", "geolocation_lng",
                         "geolocation_city", "geolocation_state"],
                        ["09790", "1.0", "2.0", "a", "SP"], ["09790", "1.0", "2.0", "a", "SP"],
                        ["09790", "3.0", "4.0", "a", "SP"]],
        "product_category_name_translation": [
            ["product_category_name", "product_category_name_english"], ["beleza", "beauty"]],
    }
    for table, filename in ingest.STATIC_TABLES.items():
        with open(static / filename, "w", newline="", encoding="utf-8-sig") as f:
            csv.writer(f).writerows(tables[table])

    ingest.ingest_static(spark, landing, bronze)
    counts = transform.transform_static(spark, bronze, silver, quarantine)

    assert counts == {"products": 1, "sellers": 1, "geolocation": 1,
                      "product_category_name_translation": 4}
    product = spark.read.parquet(f"{silver}/products").first()
    assert product["product_category_name"] == "unknown"
    assert product["product_name_length"] is None
    assert product["dq_flags"] == "DQ09"
    assert spark.read.parquet(f"{silver}/geolocation").first()["geolocation_lat"] == 2.0
    spark.stop()