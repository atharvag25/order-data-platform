import json

from evaluation import run_eval
from src.agent.sql_guard import guard


def test_rows_match():
    assert run_eval.rows_match([["MA", "0.175"]], [["MA", "717", "17.5"]], True)
    assert not run_eval.rows_match([["MA", "0.175"]], [["CE", "13.8"], ["MA", "17.5"]], True)
    assert run_eval.rows_match([["true", "2.3"], ["false", "4.3"]], [["false", "4.3"], ["true", "2.3"]], False)
    assert not run_eval.rows_match([["625"]], [["62500"]], False)


def test_reference_sql_passes_the_guard():
    for item in run_eval.read_jsonl(run_eval.QUESTIONS):
        if "sql" in item:
            guard(item["sql"])


def test_run_resumes_and_stops_on_rate_limit(tmp_path, monkeypatch):
    questions = tmp_path / "q.jsonl"
    questions.write_text("".join(json.dumps({"id": i, "question": i, "expect": [7]}) + "\n" for i in "ab"))
    monkeypatch.setattr(run_eval, "QUESTIONS", questions)
    monkeypatch.setattr(run_eval, "RESULTS", tmp_path / "r.jsonl")

    def ask(question, trace_path):
        if question == "b":
            return {"outcome": "error", "answer": "LLM error 429: limit", "tool_calls": [], "sql": []}
        return {"outcome": "answered", "answer": "7 rows", "tool_calls": [], "sql": []}

    run_eval.run(ask=ask)
    run_eval.run(ask=ask)
    assert [r["id"] for r in run_eval.read_jsonl(tmp_path / "r.jsonl")] == ["a"]