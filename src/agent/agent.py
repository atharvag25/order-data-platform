"""Tool-using analytics agent.

Usage:
    python -m src.agent.agent "which states have the highest late rate?"
"""
import json
import os
import sys
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

from src.agent import tools
from src.agent.sql_guard import TABLES

ROOT = Path(__file__).resolve().parents[2]
TRACE = ROOT / "logs" / "agent_trace.jsonl"
URL = "https://api.groq.com/openai/v1/chat/completions"
MODEL = "openai/gpt-oss-120b"
MAX_STEPS = 6
MAX_SQL_FAILURES = 3
MAX_ROWS_TO_MODEL = 50


def load_env(path=ROOT / ".env"):
    if path.exists():
        for line in path.read_text(encoding="utf-8-sig").splitlines():
            key, sep, value = line.partition("=")
            if sep and not key.startswith("#"):
                os.environ.setdefault(key.strip(), value.strip().strip("\"'"))


def _tool(name, description, properties=None, required=()):
    return {"type": "function", "function": {
        "name": name, "description": description,
        "parameters": {"type": "object", "properties": properties or {}, "required": list(required)},
    }}


TEXT = {"type": "string"}
OPTIONAL_TEXT = {"type": ["string", "null"]}
TOOL_SPECS = [
    _tool("describe_tables", "Column descriptions for one Gold table.", {"table": TEXT}, ["table"]),
    _tool("run_guarded_sql", "Run one Athena SELECT.", {"sql": TEXT}, ["sql"]),
    _tool("get_run_history", "Latest cloud pipeline runs, newest first.", {"limit": {"type": ["integer", "null"]}}),
    _tool("get_quarantine_report", "Rejected rows by table and rule. Dates are yyyy-MM-dd batch dates.",
          {"start": OPTIONAL_TEXT, "end": OPTIONAL_TEXT}),    _tool("get_run_history", "Latest cloud pipeline runs, newest first.", {"limit": {"type": "integer"}}),
    _tool("get_quarantine_report", "Rejected rows by table and rule. Dates are yyyy-MM-dd batch dates.",
          {"start": OPTIONAL_TEXT, "end": OPTIONAL_TEXT}),
]


def system_prompt():
    schema = "\n".join(f"{t}({', '.join(sorted(c))})" for t, c in TABLES.items())
    return f"""You answer questions about an e-commerce order platform (Brazilian orders, 2016-09 to 2018-10, released as a simulated daily feed).
            - For rate rankings, use only purchases from 2017-01-01 up to but not including 2018-09-01.
            - When ranking rates, add HAVING COUNT(*) >= 500 on delivered orders, and say so in the answer.

Tables (Athena SQL):
{schema}

Rules:
- Use describe_tables when a column's meaning is unclear.
- Never SELECT *. Customer IDs and zip prefixes may only be joined on or counted with COUNT(DISTINCT).
- late rate = sum of late orders / delivered orders with is_late not null. Revenue = sum of item prices.
- 2016 and 2018-09 to 2018-10 have very few orders; leave them out of rate rankings and say so.
- State only numbers returned by a tool. Do not claim causes.
- If the question is out of scope, asks for personal data, or asks to change anything, reply starting with "REFUSE:" and a one-line reason.
- Answer in plain English, briefly.
- agg_ tables have several rows per month: SUM and GROUP BY to your level before ranking.
- is_late is boolean: write WHERE is_late, never is_late = 1.
- To count people by behaviour, GROUP BY the ID in a subquery without selecting it, then count the rows outside."""


def call_llm(messages):
    """Return the model's next message. The only provider-specific code."""
    body = json.dumps({"model": MODEL, "messages": messages, "tools": TOOL_SPECS,
                       "temperature": 0, "reasoning_effort": "low"}).encode()
    request = urllib.request.Request(URL, data=body, headers={
        "Authorization": f"Bearer {os.environ['GROQ_API_KEY']}",
        "Content-Type": "application/json",
        "User-Agent": "order-platform-agent",
    })
    for attempt in range(4):
        try:
            with urllib.request.urlopen(request, timeout=60) as response:
                return json.load(response)["choices"][0]["message"]
        except urllib.error.HTTPError as error:
            detail = error.read().decode(errors="replace")
            wait = float(error.headers.get("retry-after") or 2 ** attempt)
            retryable = error.code == 429 or error.code >= 500 or "tool_use_failed" in detail
            if not retryable or attempt == 3 or wait > 90:
                raise RuntimeError(f"LLM error {error.code}: {detail[:300]}") from error
            time.sleep(wait)


def run_tool(name, arguments):
    functions = {spec["function"]["name"]: getattr(tools, spec["function"]["name"]) for spec in TOOL_SPECS}
    try:
        return functions[name](**json.loads(arguments or "{}"))
    except Exception as error:  # returned to the model so it can correct itself
        return {"error": f"{type(error).__name__}: {error}"}


def ask(question, llm=call_llm, trace_path=TRACE):
    """Answer one question and append its trace to the log."""
    messages = [{"role": "system", "content": system_prompt()}, {"role": "user", "content": question}]
    trace = {"time": datetime.now(timezone.utc).isoformat(), "question": question,
             "tool_calls": [], "sql": [], "outcome": "step_limit",
             "answer": "I could not answer this within the step limit."}
    failures = 0
    try:
        for _ in range(MAX_STEPS):
            reply = llm(messages)
            calls = reply.get("tool_calls")
            if not calls:
                trace["answer"] = (reply.get("content") or "").strip()
                trace["outcome"] = "refused" if trace["answer"].startswith("REFUSE:") else "answered"
                break
            messages.append({"role": "assistant", "content": reply.get("content") or "", "tool_calls": calls})
            for call in calls:
                name, arguments = call["function"]["name"], call["function"]["arguments"]
                result = run_tool(name, arguments)
                entry = {"tool": name, "arguments": arguments,
                         "blocked": result.get("blocked"), "error": result.get("error"),
                         "rows": len(result["rows"]) if "rows" in result else None}
                trace["tool_calls"].append(entry)
                if name == "run_guarded_sql":
                    if "rows" in result:
                        trace["sql"].append(result["sql"])
                    else:
                        failures += 1
                if "rows" in result and len(result["rows"]) > MAX_ROWS_TO_MODEL:
                    result = {**result, "rows": result["rows"][:MAX_ROWS_TO_MODEL], "truncated": True}
                messages.append({"role": "tool", "tool_call_id": call["id"],
                                 "content": json.dumps(result, default=str)})
            if failures >= MAX_SQL_FAILURES:
                trace["outcome"] = "sql_failed"
                trace["answer"] = "I could not produce a query that runs for this question."
                break
    except Exception as error:
        trace["outcome"] = "error"
        trace["answer"] = str(error)
    trace_path.parent.mkdir(parents=True, exist_ok=True)
    with trace_path.open("a", encoding="utf-8") as log:
        log.write(json.dumps(trace) + "\n")
    return trace


def main():
    load_env()
    trace = ask(" ".join(sys.argv[1:]))
    print(trace["answer"])
    for sql in trace["sql"]:
        print(f"\nSQL: {sql}")
    print(f"\n[{trace['outcome']}, {len(trace['tool_calls'])} tool calls]")


if __name__ == "__main__":
    main()