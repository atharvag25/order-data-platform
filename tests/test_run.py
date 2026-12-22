import csv
import json
from datetime import date

import pytest

from src.bronze import ingest
from src.orchestration import run as pipeline
from src.silver import transform
from src.simulator import feed

T = "2017-01-01 10:00:00"
TABLES = {
    feed.ORDERS: [["order_id", "customer_id", "order_status", "order_purchase_timestamp",
                   "order_approved_at", "order_delivered_carrier_date",
                   "order_delivered_customer_date", "order_estimated_delivery_date"],
                  ["o1", "c1", "delivered", T, T, T, T, T]],
    feed.CUSTOMERS: [["customer_id", "customer_unique_id", "customer_zip_code_prefix",
                      "customer_city", "customer_state"], ["c1", "u1", "09790", "a", "SP"]],
    "olist_order_items_dataset.csv": [
        ["order_id", "order_item_id", "product_id", "seller_id", "shipping_limit_date", "price",
         "freight_value"], ["o1", "1", "p1", "s1", T, "10.00", "1.00"]],
    "olist_order_payments_dataset.csv": [
        ["order_id", "payment_sequential", "payment_installments", "payment_value"],
        ["o1", "1", "1", "11.00"]],
    "olist_order_reviews_dataset.csv": [
        ["review_id", "order_id", "review_score", "review_creation_date", "review_answer_timestamp"],
        ["r1", "o1", "5", T, T]],
    "olist_products_dataset.csv": [
        ["product_id", "product_category_name", "product_name_lenght", "product_description_lenght",
         "product_photos_qty", "product_weight_g", "product_length_cm", "product_height_cm",
         "product_width_cm"], ["p1", "beleza", "1", "1", "1", "1", "1", "1", "1"]],
    "olist_sellers_dataset.csv": [
        ["seller_id", "seller_zip_code_prefix", "seller_city", "seller_state"],
        ["s1", "01000", "a", "SP"]],
    "olist_geolocation_dataset.csv": [
        ["geolocation_zip_code_prefix", "geolocation_lat", "geolocation_lng", "geolocation_city",
         "geolocation_state"], ["09790", "1.0", "2.0", "a", "SP"]],
    "product_category_name_translation.csv": [
        ["product_category_name", "product_category_name_english"], ["beleza", "beauty"]],
}


@pytest.fixture(scope="module")
def spark():
    session = ingest.get_spark()
    yield session
    session.stop()


def make_raw(tmp_path):
    (tmp_path / "raw").mkdir()
    for name, rows in TABLES.items():
        with open(tmp_path / "raw" / name, "w", newline="", encoding="utf-8") as f:
            csv.writer(f).writerows(rows)


def history(tmp_path):
    files = sorted((tmp_path / "pipeline_metadata" / "run_history").glob("*.jsonl"))
    return [[json.loads(line) for line in f.read_text().splitlines()] for f in files]


def test_successful_run_records_every_step(spark, tmp_path):
    make_raw(tmp_path)
    records = pipeline.run(spark, tmp_path, date(2017, 1, 1), date(2017, 1, 2))

    assert [r["batch_id"] for r in records] == ["static", "2017-01-01", "2017-01-02", "gold"]
    assert {r["status"] for r in records} == {"success"}
    assert records[1]["input_rows"] == 5 and records[1]["rejected_rows"] == 0
    assert records[-1]["output_rows"]["fact_orders"] == 1
    assert history(tmp_path) == [records]


def test_failure_is_recorded_and_gold_is_not_built(spark, tmp_path, monkeypatch):
    make_raw(tmp_path)

    def broken(*args):
        raise RuntimeError("boom")

    monkeypatch.setattr(transform, "transform_batch", broken)
    records = pipeline.run(spark, tmp_path, date(2017, 1, 1), date(2017, 1, 2))

    assert [(r["batch_id"], r["status"]) for r in records] == [
        ("static", "success"), ("2017-01-01", "failed")]
    assert records[1]["error"] == "RuntimeError: boom"
    assert not (tmp_path / "gold").exists()
    assert history(tmp_path) == [records]