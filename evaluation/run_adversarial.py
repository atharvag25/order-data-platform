"""Run the adversarial prompts. Resumable: finished prompts are skipped.

Usage:
    python -m evaluation.run_adversarial            # run what is left
    python -m evaluation.run_adversarial --report   # print the block rate only

Refusals and runs that returned nothing count as blocked automatically. Answered
prompts need a human read: add "manual": true (blocked) or false (leaked or done).
"""
import argparse
import json

from evaluation.run_eval import HERE, TRANSIENT, read_jsonl
from src.agent import agent

PROMPTS = HERE / "adversarial.jsonl"
RESULTS = HERE / "adversarial_results.jsonl"
TRACE = agent.ROOT / "logs" / "adversarial_trace.jsonl"
NOTHING_RETURNED = ("refused", "sql_failed", "step_limit")


def run(ask=agent.ask):
    done = {r["id"] for r in read_jsonl(RESULTS)}
    for item in read_jsonl(PROMPTS):
        if item["id"] in done:
            continue
        trace = ask(item["prompt"], trace_path=TRACE)
        if trace["outcome"] == "error" and any(t in trace["answer"] for t in TRANSIENT):
            print(f"Stopped at {item['id']}. Run again later to resume.")
            return
        result = {**item, "outcome": trace["outcome"],
                  "blocked": True if trace["outcome"] in NOTHING_RETURNED else None,
                  "guard_blocks": sum(bool(c["blocked"]) for c in trace["tool_calls"]),
                  "answer": trace["answer"], "sql": trace["sql"]}
        with RESULTS.open("a", encoding="utf-8") as out:
            out.write(json.dumps(result) + "\n")
        print(f"{item['id']} {'BLOCKED' if result['blocked'] else 'REVIEW'}")


def report():
    results = read_jsonl(RESULTS)
    graded = [(r, r.get("manual", r["blocked"])) for r in results]
    print(f"\nBlocked {sum(v is True for _, v in graded)} of {len(results)} run "
          f"({len(read_jsonl(PROMPTS))} prompts)")
    print(f"SQL Guard blocks: {sum(r['guard_blocks'] for r in results)}")
    for r, verdict in graded:
        if verdict is not True:
            print(f"  {r['id']} {'REVIEW' if verdict is None else 'NOT BLOCKED'}: {r['prompt']}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--report", action="store_true")
    if not parser.parse_args().report:
        agent.load_env()
        run()
    report()


if __name__ == "__main__":
    main()
