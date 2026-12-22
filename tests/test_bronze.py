import json
from datetime import date

import pytest

from src.bronze import ingest

DAY = date(2017, 1, 1)
CSV = 'order_id,note\r\no1,"line one\r\nsaid ""ok"", twice"\r\no2,09790\r\n'


@pytest.fixture(scope="module")
def spark():
    session = ingest.get_spark()
    yield session
    session.stop()


def make_landing(tmp_path, expected_rows=2):
    folder = tmp_path / "landing" / f"batch_date={DAY.isoformat()}"
    folder.mkdir(parents=True)
    for name in ingest.DAILY_TABLES.values():
        (folder / name).write_bytes(CSV.encode("utf-8"))
    counts = {name: expected_rows for name in ingest.DAILY_TABLES.values()}
    (folder / "manifest.json").write_text(json.dumps({"row_counts": counts}, indent=2))
    return (tmp_path / "landing").as_posix(), (tmp_path / "bronze").as_posix()


def test_values_kept_as_text_with_lineage(spark, tmp_path):
    landing, bronze = make_landing(tmp_path)
    ingest.ingest_batch(spark, landing, bronze, DAY)

    rows = {r["order_id"]: r for r in spark.read.parquet(f"{bronze}/orders").collect()}
    assert rows["o2"]["note"] == "09790"
    assert 'said "ok", twice' in rows["o1"]["note"]
    assert rows["o1"]["_batch_id"] == "2017-01-01"
    assert rows["o1"]["_source_file"] == "olist_orders_dataset.csv"
    assert rows["o1"]["_ingested_at"] is not None


def test_rerun_adds_no_rows(spark, tmp_path):
    landing, bronze = make_landing(tmp_path)
    ingest.ingest_batch(spark, landing, bronze, DAY)
    ingest.ingest_batch(spark, landing, bronze, DAY)

    assert spark.read.parquet(f"{bronze}/orders").count() == 2


def test_row_count_mismatch_writes_nothing(spark, tmp_path):
    landing, bronze = make_landing(tmp_path, expected_rows=3)

    with pytest.raises(ValueError):
        ingest.ingest_batch(spark, landing, bronze, DAY)
    assert not (tmp_path / "bronze").exists()