"""Data quality rules DQ01-DQ13 for the Olist tables, plus three invariant checks.

Contract (same for every rule):
  * takes the relevant pandas DataFrame(s) and never modifies them;
  * returns a NEW DataFrame holding only the offending rows, with two extra
    columns, ``dq_rule`` (e.g. "DQ04") and ``dq_reason`` (human-readable);
  * returns an empty DataFrame (same columns) when nothing is wrong;
  * raises KeyError if a required column is missing, so schema drift is loud.

Two rules return a slightly different shape because their subject is not a row:
  * DQ11 (misspelled column names) returns one row per misspelled column.
  * DQ12 (categories without an English name) returns one row per category.

Rules only DETECT. What happens next (quarantine / flag / fix) is decided in the
Silver layer using ``RULE_ACTIONS``, which mirrors docs/data_quality_rules.md.

Source of truth for the rules: docs/data_quality_rules.md.
"""

from __future__ import annotations

import numpy as np
import pandas as pd

DQ_RULE_COL = "dq_rule"
DQ_REASON_COL = "dq_reason"

# Order statuses that must have at least one item (DQ08). Other statuses
# (canceled, unavailable, created, ...) legitimately have no items.
ITEMS_REQUIRED_STATUSES = ("invoiced", "shipped")

# Source columns that are misspelled in the raw Olist files (DQ11).
MISSPELLED_COLUMNS = {
    "product_name_lenght": "product_name_length",
    "product_description_lenght": "product_description_length",
}

# What the Silver layer should do with each rule's findings.
# DQ01-DQ13 come from docs/data_quality_rules.md. INV01-INV03 are the
# "always hold" checks; 0 rows are expected, so any hit is quarantined.
RULE_ACTIONS = {
    "DQ01": "fix",
    "DQ02": "flag",
    "DQ03": "flag",
    "DQ04": "quarantine",
    "DQ05": "quarantine",
    "DQ06": "quarantine",
    "DQ07": "fix",
    "DQ08": "flag",
    "DQ09": "fix",
    "DQ10": "flag",
    "DQ11": "fix",
    "DQ12": "fix",
    "DQ13": "flag",
    "INV01": "quarantine",
    "INV02": "quarantine",
    "INV03": "quarantine",
}


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------
def _require(df: pd.DataFrame, columns: list[str], rule: str) -> None:
    missing = [c for c in columns if c not in df.columns]
    if missing:
        raise KeyError(f"{rule}: required column(s) missing: {missing}")


def _pick(df: pd.DataFrame, rule: str, *candidates: str) -> str:
    """Return the first candidate column present (handles raw vs fixed spelling)."""
    for name in candidates:
        if name in df.columns:
            return name
    raise KeyError(f"{rule}: none of these columns found: {list(candidates)}")


def _ts(series: pd.Series) -> pd.Series:
    """Parse timestamps (strings or datetimes); unparseable values become NaT."""
    return pd.to_datetime(series, errors="coerce")


def _bad(df: pd.DataFrame, mask, rule: str, reason) -> pd.DataFrame:
    """Copy the rows where mask is True and attach rule id and reason.

    ``mask`` may be a boolean Series or numpy array. ``reason`` may be a single
    string or a sequence with one entry per row of ``df``.
    """
    mask = np.asarray(mask, dtype=bool)
    out = df.loc[mask].copy()
    out[DQ_RULE_COL] = rule
    if isinstance(reason, str):
        out[DQ_REASON_COL] = reason
    else:
        out[DQ_REASON_COL] = np.asarray(reason, dtype=object)[mask]
    return out


def _missing_values_rule(df: pd.DataFrame, columns: list[str], rule: str, label: str) -> pd.DataFrame:
    missing = df[columns].isna()
    mask = missing.any(axis=1).to_numpy()
    reasons = [
        f"{label}: " + ", ".join(c for c, m in zip(columns, row) if m)
        for row in missing.to_numpy()
    ]
    return _bad(df, mask, rule, reasons)


# ---------------------------------------------------------------------------
# DQ01 geolocation
# ---------------------------------------------------------------------------
def dq01_geolocation_duplicates(geolocation: pd.DataFrame) -> pd.DataFrame:
    """Exact duplicate rows (every column identical). The first copy is kept."""
    mask = geolocation.duplicated(keep="first")
    return _bad(geolocation, mask, "DQ01", "exact duplicate geolocation row")


# ---------------------------------------------------------------------------
# DQ02-DQ06 orders: status and date consistency
# ---------------------------------------------------------------------------
def dq02_delivered_without_approval(orders: pd.DataFrame) -> pd.DataFrame:
    _require(orders, ["order_status", "order_approved_at"], "DQ02")
    mask = (orders["order_status"] == "delivered") & orders["order_approved_at"].isna()
    return _bad(orders, mask, "DQ02", "delivered order has no approval date")


def dq03_delivered_without_carrier_date(orders: pd.DataFrame) -> pd.DataFrame:
    _require(orders, ["order_status", "order_delivered_carrier_date"], "DQ03")
    mask = (orders["order_status"] == "delivered") & orders["order_delivered_carrier_date"].isna()
    return _bad(orders, mask, "DQ03", "delivered order has no carrier pickup date")


def dq04_delivered_without_customer_date(orders: pd.DataFrame) -> pd.DataFrame:
    _require(orders, ["order_status", "order_delivered_customer_date"], "DQ04")
    mask = (orders["order_status"] == "delivered") & orders["order_delivered_customer_date"].isna()
    return _bad(orders, mask, "DQ04", "delivered order has no customer delivery date")


def dq05_undelivered_with_customer_date(orders: pd.DataFrame) -> pd.DataFrame:
    _require(orders, ["order_status", "order_delivered_customer_date"], "DQ05")
    mask = (orders["order_status"] != "delivered") & orders["order_delivered_customer_date"].notna()
    return _bad(orders, mask, "DQ05", "non-delivered order has a customer delivery date")


def dq06_delivery_before_carrier_pickup(orders: pd.DataFrame) -> pd.DataFrame:
    """Customer delivery strictly earlier than carrier pickup (both present)."""
    _require(orders, ["order_delivered_carrier_date", "order_delivered_customer_date"], "DQ06")
    carrier = _ts(orders["order_delivered_carrier_date"])
    customer = _ts(orders["order_delivered_customer_date"])
    mask = customer < carrier  # NaT compares False, so missing dates are never flagged here
    return _bad(orders, mask, "DQ06", "customer delivery is before carrier pickup")


# ---------------------------------------------------------------------------
# DQ07 reviews
# ---------------------------------------------------------------------------
def dq07_duplicate_reviews(order_reviews: pd.DataFrame) -> pd.DataFrame:
    """Rows that break 'one review per order and per review_id'.

    Two reasons, which can apply to the same row:
      * older review for an order that has several (the latest one is kept);
      * review_id seen before (the first occurrence is kept).
    """
    _require(
        order_reviews,
        ["review_id", "order_id", "review_creation_date", "review_answer_timestamp"],
        "DQ07",
    )
    n = len(order_reviews)

    work = pd.DataFrame(
        {
            "order_id": order_reviews["order_id"].to_numpy(),
            "answered": _ts(order_reviews["review_answer_timestamp"]).to_numpy(),
            "created": _ts(order_reviews["review_creation_date"]).to_numpy(),
            "pos": np.arange(n),
        }
    ).sort_values(["order_id", "answered", "created", "pos"], na_position="first")

    # After sorting, the last row of each order is its latest review.
    older_positions = work.loc[work.duplicated("order_id", keep="last"), "pos"].to_numpy()
    older = np.zeros(n, dtype=bool)
    older[older_positions] = True

    repeated_id = order_reviews["review_id"].duplicated(keep="first").to_numpy()

    reasons = np.full(n, "", dtype=object)
    reasons[older & ~repeated_id] = "older review for the same order (latest is kept)"
    reasons[repeated_id & ~older] = "review_id repeated"
    reasons[older & repeated_id] = "review_id repeated; older review for the same order"

    return _bad(order_reviews, older | repeated_id, "DQ07", reasons)


# ---------------------------------------------------------------------------
# DQ08 orders without items (status-aware)
# ---------------------------------------------------------------------------
def dq08_orders_without_items(
    orders: pd.DataFrame,
    order_items: pd.DataFrame,
    statuses: tuple[str, ...] = ITEMS_REQUIRED_STATUSES,
) -> pd.DataFrame:
    """Orders whose status requires items (invoiced, shipped) but have none.

    Canceled, unavailable and created orders are expected to have no items and
    are NOT flagged.
    """
    _require(orders, ["order_id", "order_status"], "DQ08")
    _require(order_items, ["order_id"], "DQ08")
    has_items = orders["order_id"].isin(order_items["order_id"])
    mask = orders["order_status"].isin(statuses) & ~has_items
    return _bad(orders, mask, "DQ08", "order status requires items but none found")


# ---------------------------------------------------------------------------
# DQ09-DQ12 products and categories
# ---------------------------------------------------------------------------
def dq09_products_missing_attributes(products: pd.DataFrame) -> pd.DataFrame:
    """Missing category, name length, description length or photo count.

    Works on both the raw ('lenght') and the corrected ('length') spelling.
    """
    columns = [
        _pick(products, "DQ09", "product_category_name"),
        _pick(products, "DQ09", "product_name_lenght", "product_name_length"),
        _pick(products, "DQ09", "product_description_lenght", "product_description_length"),
        _pick(products, "DQ09", "product_photos_qty"),
    ]
    return _missing_values_rule(products, columns, "DQ09", "missing")


def dq10_products_missing_dimensions(products: pd.DataFrame) -> pd.DataFrame:
    """Missing weight or any of the three dimensions."""
    columns = ["product_weight_g", "product_length_cm", "product_height_cm", "product_width_cm"]
    _require(products, columns, "DQ10")
    return _missing_values_rule(products, columns, "DQ10", "missing")


def dq11_misspelled_columns(df: pd.DataFrame) -> pd.DataFrame:
    """One row per misspelled column name found in ``df``."""
    rows = [
        {"column": col, "suggested": MISSPELLED_COLUMNS[col]}
        for col in df.columns
        if col in MISSPELLED_COLUMNS
    ]
    out = pd.DataFrame(rows, columns=["column", "suggested"])
    out[DQ_RULE_COL] = "DQ11"
    out[DQ_REASON_COL] = "misspelled column name"
    return out


def rename_misspelled_columns(df: pd.DataFrame) -> pd.DataFrame:
    """Fix for DQ11: return a copy with the misspelled columns renamed."""
    return df.rename(columns=MISSPELLED_COLUMNS)


def dq12_categories_without_translation(
    products: pd.DataFrame, translation: pd.DataFrame
) -> pd.DataFrame:
    """Product categories (non-null) that have no English name.

    One row per category with the number of products affected. Null categories
    are DQ09's job, not this rule's.
    """
    _require(products, ["product_category_name"], "DQ12")
    _require(translation, ["product_category_name"], "DQ12")
    counts = products["product_category_name"].dropna().value_counts()
    missing = counts[~counts.index.isin(translation["product_category_name"])]
    out = (
        missing.rename_axis("product_category_name")
        .reset_index(name="n_products")
        .sort_values("product_category_name")
        .reset_index(drop=True)
    )
    out[DQ_RULE_COL] = "DQ12"
    out[DQ_REASON_COL] = "category has no English translation"
    return out


# ---------------------------------------------------------------------------
# DQ13 customers
# ---------------------------------------------------------------------------
def dq13_customer_in_multiple_states(customers: pd.DataFrame) -> pd.DataFrame:
    """All rows of any customer_unique_id that appears in more than one state."""
    _require(customers, ["customer_unique_id", "customer_state"], "DQ13")
    n_states = customers.groupby("customer_unique_id")["customer_state"].transform("nunique")
    return _bad(
        customers, n_states > 1, "DQ13", "customer_unique_id appears in more than one state"
    )


# ---------------------------------------------------------------------------
# Invariants: expected to find 0 rows every run
# ---------------------------------------------------------------------------
def inv01_delivery_before_purchase(orders: pd.DataFrame) -> pd.DataFrame:
    _require(orders, ["order_purchase_timestamp", "order_delivered_customer_date"], "INV01")
    mask = _ts(orders["order_delivered_customer_date"]) < _ts(orders["order_purchase_timestamp"])
    return _bad(orders, mask, "INV01", "customer delivery is before purchase")


def inv02_approval_before_purchase(orders: pd.DataFrame) -> pd.DataFrame:
    _require(orders, ["order_purchase_timestamp", "order_approved_at"], "INV02")
    mask = _ts(orders["order_approved_at"]) < _ts(orders["order_purchase_timestamp"])
    return _bad(orders, mask, "INV02", "approval is before purchase")


def inv03_items_without_order(order_items: pd.DataFrame, orders: pd.DataFrame) -> pd.DataFrame:
    _require(order_items, ["order_id"], "INV03")
    _require(orders, ["order_id"], "INV03")
    mask = ~order_items["order_id"].isin(orders["order_id"])
    return _bad(order_items, mask, "INV03", "order item has no matching order")