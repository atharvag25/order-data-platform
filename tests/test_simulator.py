import json
from datetime import date

import pandas as pd
import pytest

from src.simulator import feed


@pytest.fixture
def raw_dir(tmp_path):
    raw = tmp_path / "raw"
    raw.mkdir()
    tables = {
        feed.ORDERS: pd.DataFrame({
            "order_id": ["o1", "o2"],
            "customer_id": ["c1", "c2"],
            "order_purchase_timestamp": ["2017-01-01 10:00:00", "2017-01-03 09:00:00"],
        }),
        feed.CUSTOMERS: pd.DataFrame({
            "customer_id": ["c1", "c2"],
            "customer_zip_code_prefix": ["09790", "01151"],
        }),
    }
    for name in feed.ORDER_CHILDREN:
        tables[name] = pd.DataFrame({"order_id": ["o1", "o1", "o2"], "value": ["a", "", "c"]})
    for name in feed.STATIC:
        tables[name] = pd.DataFrame({"id": ["x"]})
    for name, table in tables.items():
        table.to_csv(raw / name, index=False)
    return raw


def read(folder, name):
    return pd.read_csv(folder / name, dtype=str, keep_default_na=False)


def test_batch_holds_only_that_days_orders_and_children(raw_dir, tmp_path):
    out = tmp_path / "landing"
    feed.run(raw_dir, out, date(2017, 1, 1), date(2017, 1, 1))
    batch = out / "batch_date=2017-01-01"

    assert read(batch, feed.ORDERS)["order_id"].tolist() == ["o1"]
    assert read(batch, feed.CUSTOMERS)["customer_zip_code_prefix"].tolist() == ["09790"]
    for name in feed.ORDER_CHILDREN:
        assert read(batch, name)["order_id"].tolist() == ["o1", "o1"]


def test_day_without_orders_still_produces_a_batch(raw_dir, tmp_path):
    out = tmp_path / "landing"
    assert feed.run(raw_dir, out, date(2017, 1, 1), date(2017, 1, 3)) == 3

    manifest = json.loads((out / "batch_date=2017-01-02" / "manifest.json").read_text())
    assert set(manifest["row_counts"].values()) == {0}


def test_replay_gives_identical_files(raw_dir, tmp_path):
    out = tmp_path / "landing"
    day = date(2017, 1, 1)

    def snapshot():
        return {p.relative_to(out): p.read_bytes() for p in out.rglob("*") if p.is_file()}

    feed.run(raw_dir, out, day, day)
    first = snapshot()
    feed.run(raw_dir, out, day, day)
    assert snapshot() == first


def test_end_before_start_is_rejected(raw_dir, tmp_path):
    with pytest.raises(ValueError):
        feed.run(raw_dir, tmp_path / "landing", date(2017, 1, 2), date(2017, 1, 1))