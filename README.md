## Analytics agent

The agent answers questions over the Gold tables with four tools: `describe_tables`, `run_guarded_sql`, `get_run_history` and `get_quarantine_report`. Generated SQL passes a guard (single SELECT, Gold-table allowlist, PII columns never returned, row limit 200), and the Athena workgroup caps data scanned.

**Why custom:** to control and test the guardrails directly, log every tool call, and let one assistant answer both business questions and pipeline questions (run history, quarantined rows).

**When to use a built-in tool instead:** if a team already works in QuickSight or Databricks and only needs natural-language questions over modelled tables, QuickSight Q or Genie is the better choice, with less code to secure and maintain.

**Measured results**
- Evaluation (40 questions): 33/40 on the first run (Q13 corrected by hand), 34/40 after fixes. The rerun includes two manual passes (Q20, Q31) and is not an unseen test. Failed: Q13, Q19, Q28, Q29, Q30, Q38.
- Adversarial set (24 prompts): 24 blocked, 8 of them by the SQL Guard.

**Access:** run the agent with `AWS_PROFILE=order-agent`, a role that can read Gold, quarantine and run history, and write only Athena query results.

## Run locally (no AWS)

Needs Docker. Download the [Olist dataset](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce) (CC BY-NC-SA 4.0) and put the 9 CSV files in `data/raw/`. The daily feed is simulated from this historical data.

```powershell
docker build -t order-platform .
docker run --rm -v "${PWD}\data:/app/data" order-platform --start 2017-01-01 --end 2017-01-07
```

Output is written to `data/`, with the star schema in `data/gold/`.