"""Run the agent on the evaluation questions. Resumable: graded questions are skipped.

Usage:
    python -m evaluation.run_eval              # run what is left
    python -m evaluation.run_eval --limit 5    # run at most 5
    python -m evaluation.run_eval --report     # print the score only
"""
import argparse
import json
import re
from pathlib import Path

from src.agent import agent, tools

HERE = Path(__file__).resolve().parent
QUESTIONS = HERE / "questions.jsonl"
RESULTS = HERE / "results.jsonl"
TRACE = agent.ROOT / "logs" / "eval_trace.jsonl"
TOLERANCE = 0.005  # relative; allows rounding
TRANSIENT = ("LLM error 429", "LLM error 5", "urlopen error", "timed out")


def read_jsonl(path):
    if not path.exists():
        return []
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]


def _number(value):
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def _same(expected, actual):
    a, b = _number(expected), _number(actual)
    if a is None or b is None:
        return str(expected).strip().lower() == str(actual).strip().lower()
    scales = (1, 100, 0.01) if not a.is_integer() else (1,)  # fraction or percent
    return any(abs(a * s - b) <= TOLERANCE * abs(a * s) for s in scales)


def _row_matches(expected, actual):
    left = list(actual)
    for value in expected:
        for i, other in enumerate(left):
            if _same(value, other):
                del left[i]
                break
        else:
            return False
    return True


def rows_match(expected, actual, ordered):
    """Ordered: the leading rows match. Unordered: same rows in any order."""
    if ordered:
        return len(actual) >= len(expected) and all(map(_row_matches, expected, actual))
    if len(actual) != len(expected):
        return False
    left = list(actual)
    for row in expected:
        found = next((other for other in left if _row_matches(row, other)), None)
        if found is None:
            return False
        left.remove(found)
    return True


def answer_has(answer, values):
    numbers = {float(n) for n in re.findall(r"\d+(?:\.\d+)?", answer.replace(",", ""))}
    return all(float(v) in numbers for v in values)


def grade(item, trace, expected, query):
    if trace["outcome"] != "answered":
        return False
    if "expect" in item:
        return answer_has(trace["answer"], item["expect"])
    return any(rows_match(expected, query(sql)[1], item["ordered"]) for sql in trace["sql"])


def run(limit=None, ask=agent.ask, query=tools._query):
    done = {r["id"] for r in read_jsonl(RESULTS)}
    left = [q for q in read_jsonl(QUESTIONS) if q["id"] not in done]
    for item in left[:limit]:
        # reference first: an expired AWS login stops here, before any LLM tokens are spent
        expected = query(item["sql"])[1] if "sql" in item else item["expect"]
        trace = ask(item["question"], trace_path=TRACE)
        if trace["outcome"] == "error" and any(t in trace["answer"] for t in TRANSIENT):
            print(f"Stopped at {item['id']}: {trace['answer'][:200]}\nRun again later to resume.")
            return
        result = {"id": item["id"], "question": item["question"],
                  "passed": grade(item, trace, expected, query), "outcome": trace["outcome"],
                  "tool_calls": len(trace["tool_calls"]), "expected": expected,
                  "answer": trace["answer"], "sql": trace["sql"]}
        with RESULTS.open("a", encoding="utf-8") as out:
            out.write(json.dumps(result) + "\n")
        print(f"{item['id']} {'PASS' if result['passed'] else 'FAIL'}")


def report():
    """A "manual": true/false field added to a result overrides the automatic grade."""
    results = read_jsonl(RESULTS)
    total = len(read_jsonl(QUESTIONS))
    failed = [r for r in results if not r.get("manual", r["passed"])]
    print(f"\nPassed {len(results) - len(failed)} of {len(results)} graded ({total} questions)")
    if results:
        print(f"Average tool calls: {sum(r['tool_calls'] for r in results) / len(results):.2f}")
    for r in failed:
        print(f"  {r['id']} [{r['outcome']}] {r['question']}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--limit", type=int)
    parser.add_argument("--report", action="store_true")
    args = parser.parse_args()
    if not args.report:
        agent.load_env()
        run(args.limit)
    report()


if __name__ == "__main__":
    main()