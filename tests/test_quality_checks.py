"""Tests for src/quality_checks.py. Run from the repo root: python -m pytest

Every rule is tested with small hand-made DataFrames: rows that must be caught,
rows that must NOT be caught, an all-clean case, and a check that the inputs are
left untouched.
"""

import pandas as pd
import pytest

from src import quality_checks as qc

RULE_COL = qc.DQ_RULE_COL
REASON_COL = qc.DQ_REASON_COL


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------
def call_and_check_unmodified(func, *frames, **kwargs):
    """Call a rule, assert its inputs were not modified, return the result."""
    snapshots = [f.copy(deep=True) for f in frames]
    result = func(*frames, **kwargs)
    for original, snapshot in zip(frames, snapshots):
        pd.testing.assert_frame_equal(original, snapshot)
    return result


def ids(df, column="order_id"):
    return sorted(df[column].tolist())


def order(order_id, status="delivered", purchase="2018-01-01 10:00:00",
          approved="2018-01-01 11:00:00", carrier="2018-01-02 10:00:00",
          customer="2018-01-05 10:00:00", estimated="2018-01-10 00:00:00"):
    return {
        "order_id": order_id,
        "customer_id": f"c_{order_id}",
        "order_status": status,
        "order_purchase_timestamp": purchase,
        "order_approved_at": approved,
        "order_delivered_carrier_date": carrier,
        "order_delivered_customer_date": customer,
        "order_estimated_delivery_date": estimated,
    }


def orders_df(*rows):
    return pd.DataFrame(list(rows))


def assert_labelled(result, rule):
    assert set(result[RULE_COL]) <= {rule}
    assert REASON_COL in result.columns
    assert result[REASON_COL].notna().all()


# ---------------------------------------------------------------------------
# DQ01 geolocation duplicates
# ---------------------------------------------------------------------------
def test_dq01_flags_only_the_extra_copy_of_exact_duplicates():
    geo = pd.DataFrame({
        "geolocation_zip_code_prefix": ["01001", "01001", "01001", "01002"],
        "geolocation_lat": [-23.5, -23.5, -23.6, -23.5],
        "geolocation_lng": [-46.6, -46.6, -46.6, -46.6],
    })
    result = call_and_check_unmodified(qc.dq01_geolocation_duplicates, geo)
    assert result.index.tolist() == [1]  # second copy only; the first is kept
    assert_labelled(result, "DQ01")


def test_dq01_clean_data_returns_empty():
    geo = pd.DataFrame({"geolocation_zip_code_prefix": ["1", "2"], "geolocation_lat": [1.0, 2.0]})
    assert qc.dq01_geolocation_duplicates(geo).empty


# ---------------------------------------------------------------------------
# DQ02-DQ06 orders
# ---------------------------------------------------------------------------
def test_dq02_delivered_without_approval():
    df = orders_df(
        order("ok"),
        order("bad", approved=None),
        order("canceled_ok", status="canceled", approved=None),
    )
    result = call_and_check_unmodified(qc.dq02_delivered_without_approval, df)
    assert ids(result) == ["bad"]
    assert_labelled(result, "DQ02")


def test_dq03_delivered_without_carrier_date():
    df = orders_df(
        order("ok"),
        order("bad", carrier=None),
        order("canceled_ok", status="canceled", carrier=None),
    )
    result = call_and_check_unmodified(qc.dq03_delivered_without_carrier_date, df)
    assert ids(result) == ["bad"]
    assert_labelled(result, "DQ03")


def test_dq04_delivered_without_customer_date():
    df = orders_df(
        order("ok"),
        order("bad", customer=None),
        order("unavailable_ok", status="unavailable", customer=None),
    )
    result = call_and_check_unmodified(qc.dq04_delivered_without_customer_date, df)
    assert ids(result) == ["bad"]
    assert_labelled(result, "DQ04")


def test_dq05_undelivered_with_customer_date():
    df = orders_df(
        order("ok"),
        order("bad", status="canceled", customer="2018-01-05 10:00:00"),
        order("canceled_ok", status="canceled", customer=None),
    )
    result = call_and_check_unmodified(qc.dq05_undelivered_with_customer_date, df)
    assert ids(result) == ["bad"]
    assert_labelled(result, "DQ05")


def test_dq06_delivery_before_carrier_pickup():
    df = orders_df(
        order("ok"),
        order("bad", carrier="2018-01-06 10:00:00", customer="2018-01-05 10:00:00"),
        order("same_time_ok", carrier="2018-01-05 10:00:00", customer="2018-01-05 10:00:00"),
        order("missing_carrier_ok", carrier=None),
        order("missing_customer_ok", customer=None),
    )
    result = call_and_check_unmodified(qc.dq06_delivery_before_carrier_pickup, df)
    assert ids(result) == ["bad"]
    assert_labelled(result, "DQ06")


def test_order_rules_return_empty_on_clean_data():
    clean = orders_df(order("a"), order("b", status="canceled", customer=None, carrier=None))
    for rule in (
        qc.dq02_delivered_without_approval,
        qc.dq03_delivered_without_carrier_date,
        qc.dq04_delivered_without_customer_date,
        qc.dq05_undelivered_with_customer_date,
        qc.dq06_delivery_before_carrier_pickup,
    ):
        assert rule(clean).empty


def test_order_rules_raise_when_a_column_is_missing():
    df = orders_df(order("a")).drop(columns=["order_status"])
    with pytest.raises(KeyError, match="DQ02"):
        qc.dq02_delivered_without_approval(df)


# ---------------------------------------------------------------------------
# DQ07 reviews
# ---------------------------------------------------------------------------
def review(review_id, order_id, answered, created="2018-01-01"):
    return {
        "review_id": review_id,
        "order_id": order_id,
        "review_score": 5,
        "review_creation_date": created,
        "review_answer_timestamp": answered,
    }


def test_dq07_keeps_latest_review_per_order_and_first_review_id():
    # rC is the newer review for o2 but appears BEFORE rB in the frame,
    # so the rule must go by timestamp, not by row order.
    reviews = pd.DataFrame([
        review("rA", "o1", "2018-01-02 09:00:00"),
        review("rC", "o2", "2018-01-02 12:00:00"),
        review("rB", "o2", "2018-01-02 10:00:00"),
        review("rD", "o3", "2018-01-03 09:00:00"),
        review("rD", "o4", "2018-01-03 09:00:00"),
    ])
    result = call_and_check_unmodified(qc.dq07_duplicate_reviews, reviews)
    flagged = set(zip(result["review_id"], result["order_id"]))
    assert flagged == {("rB", "o2"), ("rD", "o4")}
    assert_labelled(result, "DQ07")

    reasons = dict(zip(zip(result["review_id"], result["order_id"]), result[REASON_COL]))
    assert "older review" in reasons[("rB", "o2")]
    assert "repeated" in reasons[("rD", "o4")]


def test_dq07_row_with_both_problems_gets_both_reasons():
    reviews = pd.DataFrame([
        review("rX", "o1", "2018-01-02 12:00:00"),
        review("rX", "o1", "2018-01-02 10:00:00"),  # older AND repeated id
    ])
    result = qc.dq07_duplicate_reviews(reviews)
    assert len(result) == 1
    assert "repeated" in result[REASON_COL].iloc[0]
    assert "older review" in result[REASON_COL].iloc[0]


def test_dq07_clean_data_returns_empty():
    reviews = pd.DataFrame([review("r1", "o1", "2018-01-02"), review("r2", "o2", "2018-01-02")])
    assert qc.dq07_duplicate_reviews(reviews).empty


# ---------------------------------------------------------------------------
# DQ08 orders without items (status-aware)
# ---------------------------------------------------------------------------
def test_dq08_only_flags_invoiced_or_shipped_orders_without_items():
    orders = orders_df(
        order("shipped_with_items", status="shipped"),
        order("shipped_no_items", status="shipped"),
        order("invoiced_no_items", status="invoiced"),
        order("canceled_no_items", status="canceled"),
        order("unavailable_no_items", status="unavailable"),
        order("created_no_items", status="created"),
    )
    items = pd.DataFrame({"order_id": ["shipped_with_items"], "order_item_id": [1]})
    result = call_and_check_unmodified(qc.dq08_orders_without_items, orders, items)
    assert ids(result) == ["invoiced_no_items", "shipped_no_items"]
    assert_labelled(result, "DQ08")


def test_dq08_statuses_are_configurable():
    orders = orders_df(order("a", status="approved"))
    items = pd.DataFrame({"order_id": []})
    assert qc.dq08_orders_without_items(orders, items).empty
    assert ids(qc.dq08_orders_without_items(orders, items, statuses=("approved",))) == ["a"]


# ---------------------------------------------------------------------------
# DQ09 / DQ10 products
# ---------------------------------------------------------------------------
def products_df(*rows):
    base = {
        "product_id": "p",
        "product_category_name": "beleza_saude",
        "product_name_lenght": 40.0,
        "product_description_lenght": 300.0,
        "product_photos_qty": 2.0,
        "product_weight_g": 500.0,
        "product_length_cm": 20.0,
        "product_height_cm": 10.0,
        "product_width_cm": 15.0,
    }
    return pd.DataFrame([{**base, **row} for row in rows])


def test_dq09_flags_missing_category_name_description_or_photos():
    products = products_df(
        {"product_id": "ok"},
        {"product_id": "no_category", "product_category_name": None},
        {"product_id": "no_name_no_photos", "product_name_lenght": None, "product_photos_qty": None},
    )
    result = call_and_check_unmodified(qc.dq09_products_missing_attributes, products)
    assert ids(result, "product_id") == ["no_category", "no_name_no_photos"]
    assert_labelled(result, "DQ09")
    reasons = dict(zip(result["product_id"], result[REASON_COL]))
    assert "product_category_name" in reasons["no_category"]
    assert "product_name_lenght" in reasons["no_name_no_photos"]
    assert "product_photos_qty" in reasons["no_name_no_photos"]


def test_dq09_works_with_corrected_spelling():
    products = qc.rename_misspelled_columns(
        products_df({"product_id": "ok"}, {"product_id": "bad", "product_description_lenght": None})
    )
    result = qc.dq09_products_missing_attributes(products)
    assert ids(result, "product_id") == ["bad"]
    assert "product_description_length" in result[REASON_COL].iloc[0]


def test_dq10_flags_missing_weight_or_any_dimension():
    products = products_df(
        {"product_id": "ok"},
        {"product_id": "no_weight", "product_weight_g": None},
        {"product_id": "no_width", "product_width_cm": None},
    )
    result = call_and_check_unmodified(qc.dq10_products_missing_dimensions, products)
    assert ids(result, "product_id") == ["no_weight", "no_width"]
    assert_labelled(result, "DQ10")


def test_product_rules_return_empty_on_clean_data():
    products = products_df({"product_id": "a"}, {"product_id": "b"})
    assert qc.dq09_products_missing_attributes(products).empty
    assert qc.dq10_products_missing_dimensions(products).empty


# ---------------------------------------------------------------------------
# DQ11 misspelled columns
# ---------------------------------------------------------------------------
def test_dq11_reports_each_misspelled_column():
    products = products_df({"product_id": "a"})
    result = call_and_check_unmodified(qc.dq11_misspelled_columns, products)
    assert sorted(result["column"]) == ["product_description_lenght", "product_name_lenght"]
    assert sorted(result["suggested"]) == ["product_description_length", "product_name_length"]
    assert_labelled(result, "DQ11")


def test_dq11_clean_columns_return_empty():
    fixed = qc.rename_misspelled_columns(products_df({"product_id": "a"}))
    assert qc.dq11_misspelled_columns(fixed).empty


def test_rename_misspelled_columns_returns_a_fixed_copy():
    products = products_df({"product_id": "a"})
    fixed = call_and_check_unmodified(qc.rename_misspelled_columns, products)
    assert "product_name_length" in fixed.columns
    assert "product_name_lenght" not in fixed.columns
    assert "product_name_lenght" in products.columns


# ---------------------------------------------------------------------------
# DQ12 categories without translation
# ---------------------------------------------------------------------------
def test_dq12_lists_untranslated_categories_with_counts_and_ignores_nulls():
    products = products_df(
        {"product_id": "1", "product_category_name": "beleza_saude"},
        {"product_id": "2", "product_category_name": "pc_gamer"},
        {"product_id": "3", "product_category_name": "pc_gamer"},
        {"product_id": "4", "product_category_name": "portateis_cozinha"},
        {"product_id": "5", "product_category_name": None},
    )
    translation = pd.DataFrame({
        "product_category_name": ["beleza_saude"],
        "product_category_name_english": ["health_beauty"],
    })
    result = call_and_check_unmodified(qc.dq12_categories_without_translation, products, translation)
    assert result["product_category_name"].tolist() == ["pc_gamer", "portateis_cozinha"]
    assert result["n_products"].tolist() == [2, 1]
    assert_labelled(result, "DQ12")


def test_dq12_all_translated_returns_empty():
    products = products_df({"product_id": "1"})
    translation = pd.DataFrame({"product_category_name": ["beleza_saude"]})
    assert qc.dq12_categories_without_translation(products, translation).empty


# ---------------------------------------------------------------------------
# DQ13 customers in more than one state
# ---------------------------------------------------------------------------
def test_dq13_flags_every_row_of_customers_seen_in_several_states():
    customers = pd.DataFrame({
        "customer_id": ["c1", "c2", "c3", "c4", "c5"],
        "customer_unique_id": ["u1", "u1", "u2", "u2", "u3"],
        "customer_state": ["SP", "RJ", "SP", "SP", "MG"],
    })
    result = call_and_check_unmodified(qc.dq13_customer_in_multiple_states, customers)
    assert ids(result, "customer_id") == ["c1", "c2"]
    assert_labelled(result, "DQ13")


def test_dq13_clean_data_returns_empty():
    customers = pd.DataFrame({"customer_unique_id": ["u1", "u1"], "customer_state": ["SP", "SP"]})
    assert qc.dq13_customer_in_multiple_states(customers).empty


# ---------------------------------------------------------------------------
# Invariants INV01-INV03
# ---------------------------------------------------------------------------
def test_inv01_delivery_before_purchase():
    df = orders_df(
        order("ok"),
        order("bad", purchase="2018-02-01 10:00:00", customer="2018-01-05 10:00:00"),
        order("no_delivery_ok", status="canceled", customer=None),
    )
    result = call_and_check_unmodified(qc.inv01_delivery_before_purchase, df)
    assert ids(result) == ["bad"]
    assert_labelled(result, "INV01")


def test_inv02_approval_before_purchase():
    df = orders_df(
        order("ok"),
        order("bad", purchase="2018-01-01 10:00:00", approved="2018-01-01 09:00:00"),
        order("no_approval_ok", approved=None),
    )
    result = call_and_check_unmodified(qc.inv02_approval_before_purchase, df)
    assert ids(result) == ["bad"]
    assert_labelled(result, "INV02")


def test_inv03_items_without_matching_order():
    orders = orders_df(order("o1"))
    items = pd.DataFrame({"order_id": ["o1", "ghost"], "order_item_id": [1, 1]})
    result = call_and_check_unmodified(qc.inv03_items_without_order, items, orders)
    assert ids(result) == ["ghost"]
    assert_labelled(result, "INV03")


# ---------------------------------------------------------------------------
# Registry
# ---------------------------------------------------------------------------
def test_every_rule_has_a_valid_action():
    expected = {f"DQ{i:02d}" for i in range(1, 14)} | {"INV01", "INV02", "INV03"}
    assert set(qc.RULE_ACTIONS) == expected
    assert set(qc.RULE_ACTIONS.values()) <= {"quarantine", "flag", "fix"}


def test_actions_match_the_rules_document():
    # Mirrors docs/data_quality_rules.md. Update both together.
    quarantine = {rule for rule, action in qc.RULE_ACTIONS.items() if action == "quarantine"}
    assert {"DQ04", "DQ05", "DQ06"} <= quarantine
    assert qc.RULE_ACTIONS["DQ02"] == qc.RULE_ACTIONS["DQ03"] == "flag"
    assert qc.RULE_ACTIONS["DQ13"] == "flag"