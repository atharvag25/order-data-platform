import io
import json

import pytest

from src.agent import tools


class FakeS3:
    def __init__(self, records):
        self.records = records

    def list_objects_v2(self, **kwargs):
        return {"Contents": [{"Key": str(i)} for i in range(len(self.records))]}

    def get_object(self, Bucket, Key):
        return {"Body": io.BytesIO(json.dumps(self.records[int(Key)]).encode())}


def test_describe_one_table():
    text = tools.describe_tables("dim_date")["dictionary"]
    assert "is_weekend" in text and "late_rate" not in text
    assert "error" in tools.describe_tables("nope")


def test_blocked_sql_never_reaches_athena():
    assert "blocked" in tools.run_guarded_sql("DROP TABLE fact_orders", athena=object())


def test_run_history_newest_first_with_short_error():
    cause = json.dumps({"JobName": "order-platform-gold", "ErrorMessage": "duplicate key"})
    s3 = FakeS3([
        {"status": "success", "started_at": "2026-01-01"},
        {"status": "failed", "started_at": "2026-01-02", "error": {"Cause": cause}},
    ])
    runs = tools.get_run_history(s3=s3, bucket="b")["runs"]
    assert runs[0]["error"] == "duplicate key"
    assert runs[0]["failed_job"] == "order-platform-gold"
    assert runs[1]["status"] == "success"


def test_quarantine_rejects_bad_dates():
    with pytest.raises(ValueError):
        tools.get_quarantine_report(start="2017' OR '1'='1", athena=object())

def test_quarantine_rule_totals(monkeypatch):
    rows = [
        ["order_reviews", "DQ07,PARENT", "a", "1"],
        ["order_reviews", "PARENT", "b", "36"],
        ["order_reviews", "DQ07", "c", "382"],
        ["order_reviews", "DQ07", "d", "169"],
    ]
    monkeypatch.setattr(tools, "_query", lambda sql, athena=None: ([], rows, 0))
    assert tools.get_quarantine_report()["rule_totals"] == {"DQ07": 552, "PARENT": 37}