from src.agent.agent import ask


def _call(sql):
    return {"tool_calls": [{"id": "1", "type": "function", "function": {
        "name": "run_guarded_sql", "arguments": f'{{"sql": "{sql}"}}'}}]}


def test_refusal_is_logged(tmp_path):
    log = tmp_path / "trace.jsonl"
    trace = ask("delete all orders", llm=lambda m: {"content": "REFUSE: read only"}, trace_path=log)
    assert trace["outcome"] == "refused"
    assert "delete all orders" in log.read_text()


def test_sql_repair_is_bounded(tmp_path):
    trace = ask("q", llm=lambda m: _call("DROP TABLE fact_orders"), trace_path=tmp_path / "t")
    assert trace["outcome"] == "sql_failed"
    assert len(trace["tool_calls"]) == 3
    assert all(c["blocked"] for c in trace["tool_calls"])