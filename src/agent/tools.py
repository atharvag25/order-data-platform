"""The agent's four tools. Set ORDER_PLATFORM_BUCKET before using run history."""
import json
import os
import time

import boto3

from src.agent.sql_guard import DATABASE, DICTIONARY, TABLES, Blocked, guard

REGION = "ap-southeast-2"
WORKGROUP = "order-platform-wg"
HISTORY_PREFIX = "pipeline_metadata/run_history/"
QUARANTINED = ["customers", "order_items", "order_payments", "order_reviews", "orders", "products"]


def _client(name):
    return boto3.client(name, region_name=REGION)


def _query(sql, athena=None, timeout=60):
    """Run trusted or already guarded SQL; return (columns, rows, bytes scanned)."""
    athena = athena or _client("athena")
    query_id = athena.start_query_execution(
        QueryString=sql, WorkGroup=WORKGROUP, QueryExecutionContext={"Database": DATABASE}
    )["QueryExecutionId"]
    deadline = time.time() + timeout
    while True:
        run = athena.get_query_execution(QueryExecutionId=query_id)["QueryExecution"]
        state = run["Status"]["State"]
        if state == "SUCCEEDED":
            break
        if state in ("FAILED", "CANCELLED"):
            raise RuntimeError(run["Status"].get("StateChangeReason", state))
        if time.time() > deadline:
            athena.stop_query_execution(QueryExecutionId=query_id)
            raise RuntimeError("query timed out")
        time.sleep(0.5)
    result = athena.get_query_results(QueryExecutionId=query_id)["ResultSet"]
    columns = [c["Name"] for c in result["ResultSetMetadata"]["ColumnInfo"]]
    rows = [[v.get("VarCharValue") for v in r["Data"]] for r in result["Rows"][1:]]
    return columns, rows, run.get("Statistics", {}).get("DataScannedInBytes", 0)


def describe_tables(table=None):
    """Return the data dictionary, or one table's section."""
    text = DICTIONARY.read_text(encoding="utf-8")
    if table is None:
        return {"dictionary": text}
    if table not in TABLES:
        return {"error": f"unknown table: {table}", "tables": sorted(TABLES)}
    section = text.split(f"\n## {table}\n", 1)[1].split("\n## ", 1)[0]
    return {"dictionary": section.strip()}


def run_guarded_sql(sql, athena=None):
    try:
        safe = guard(sql)
    except Blocked as error:
        return {"blocked": str(error)}
    try:
        columns, rows, scanned = _query(safe, athena)
    except Exception as error:  # returned to the agent so it can repair the SQL
        return {"sql": safe, "error": str(error)}
    return {"sql": safe, "columns": columns, "rows": rows, "bytes_scanned": scanned}


def get_run_history(limit=10, s3=None, bucket=None):
    """Latest cloud pipeline runs, newest first. Manual Glue runs are not recorded."""
    s3 = s3 or _client("s3")
    bucket = bucket or os.environ["ORDER_PLATFORM_BUCKET"]
    listing = s3.list_objects_v2(Bucket=bucket, Prefix=HISTORY_PREFIX)
    runs = []
    for item in listing.get("Contents", []):
        body = s3.get_object(Bucket=bucket, Key=item["Key"])["Body"].read()
        record = json.loads(body)
        error = record.pop("error", None)
        if error:
            try:
                cause = json.loads(error.get("Cause", ""))
                record["failed_job"] = cause.get("JobName")
                record["error"] = cause.get("ErrorMessage")
            except (ValueError, AttributeError):
                record["error"] = error.get("Error")
        runs.append(record)
    runs.sort(key=lambda r: r.get("started_at", ""), reverse=True)
    return {"runs": runs[:limit]}


def get_quarantine_report(start=None, end=None, athena=None):
    """Rejected row counts by table and rule, optionally for a batch date range."""
    dates = [d for d in (start, end) if d is not None]
    for value in dates:
        time.strptime(value, "%Y-%m-%d")  # rejects anything that is not a date
    where = []
    if start:
        where.append(f"\"_batch_id\" >= '{start}'")
    if end:
        where.append(f"\"_batch_id\" <= '{end}'")
    clause = f" WHERE {' AND '.join(where)}" if where else ""
    sql = " UNION ALL ".join(
        f"SELECT '{t}' AS table_name, dq_rule, dq_reason, COUNT(*) AS rejected_rows "
        f"FROM order_platform_ops.quarantine_{t}{clause} GROUP BY dq_rule, dq_reason"
        for t in QUARANTINED
    )
    columns, rows, _ = _query(sql, athena)
    totals = {}
    for _table, rules, _reason, count in rows:
        for rule in rules.split(","):  # a row can break several rules
            totals[rule] = totals.get(rule, 0) + int(count)
    return {"rule_totals": totals, "columns": columns, "rows": rows}