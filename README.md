# Order Reliability Platform

An AWS data platform that validates daily order and delivery data, quarantines bad records with reasons, models the rest into a star schema, and serves it through SQL, a Power BI dashboard and a guarded analytics agent.

The question it answers: **why are orders delivered late, where is it getting worse, and can the numbers be trusted?**

> **The daily feed is simulated.** A script releases the historical [Olist dataset](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce) one purchase date at a time (774 batches, 2016-09-04 to 2018-10-17). Each order arrives in its final state. There is no live source and there are no real users.

## Architecture

```mermaid
flowchart LR
    SIM[Python feed simulator] --> RAW[(S3 raw)]
    RAW --> B[Bronze] --> S[Silver] --> G[Gold star schema]
    S -->|rejected rows| Q[(Quarantine)]
    G --> A[Athena]
    Q --> A
    A --> D[Power BI]
    A --> AG[Analytics agent]
    EB[EventBridge schedule] -.-> SF[Step Functions]
    SF -.-> B
    SF -.-> S
    SF -.-> G
    SF --> H[(Run history)]
    H --> AG
    SF -.->|failed run| CW[CloudWatch alarm and SNS]
```

| Service | Why it is here |
|---|---|
| S3 | Stores every layer as files (CSV in raw, Parquet after) |
| Glue | Runs the PySpark Bronze, Silver and Gold jobs |
| Glue Data Catalog and Athena | SQL over the Parquet files, with a 100 MB scan limit per query |
| Step Functions | Orders the jobs, retries transient errors, records each run |
| EventBridge Scheduler | Daily trigger (deployed disabled to save credits) |
| CloudWatch and SNS | Alert on a failed run |
| IAM | Separate roles for the jobs, the workflow, the scheduler and the agent |
| CloudFormation | Recreates the above from this repo |

## Is this stack necessary?

No. The dataset is about 126 MB (1.55 million rows), which does not need Spark, Glue or Step Functions. The project uses them to learn how a realistic AWS pipeline behaves. At this size, DuckDB or Postgres with a simple scheduler would be the sensible production choice.

## Reliability

- **13 quality rules** ([docs/data_quality_rules.md](docs/data_quality_rules.md)), tested with pytest. 730 native rows were quarantined across the full history.
- **Fault injection:** 65 of 65 injected faults caught (13 fault types, one daily batch, run locally).
- **Idempotency:** one week rerun 3 times locally with no change in any Gold table count. A rerun on AWS also left counts unchanged.
- **Failure recovery:** a deliberately duplicated Silver file made the Gold check fail. The published Gold files stayed unchanged, and the rerun succeeded after the file was removed.
- **Publishing:** Gold is rebuilt and checked before it replaces the previous version. The swap on S3 is not atomic.

The full 774-batch history was processed **locally**. Silver and quarantine were uploaded to S3 and only the Gold job ran on Glue for it. The Step Functions pipeline has been run on short date ranges.

## Findings

Delivered orders, full history. These are associations, not causes.

| Measure | Result |
|---|---|
| Late-delivery rate | 6.77% (6,534 of 96,447) |
| Monthly range (months with 500+ orders) | 1.2% (Jun 2018) to 19.0% (Mar 2018) |
| Average review score, on time vs late | 4.29 vs 2.27 |
| Carrier stage in days, on time vs late | 8.0 vs 27.9 |
| Late rate, shipping limit met vs missed | 5.4% vs 20.8% |
| Late rate, same-state vs cross-state (single-seller orders) | 4.6% vs 8.1% |

The 15 queries are in [sql/business_queries.sql](sql/business_queries.sql) (DuckDB) and [sql/athena_business_queries.sql](sql/athena_business_queries.sql) (Athena).

In a separate benchmark copy of `fact_orders`, partitioning by month cut data scanned for a one-month query from 1.33 MB to 4.69 KB. The production Gold tables are not partitioned.

All measured values: [docs/metrics.md](docs/metrics.md).

## Dashboard

![Dashboard page 1](docs/screenshots/Screenshot%202026-12-28%20155854.png)
![Dashboard page 2](docs/screenshots/Screenshot%202026-12-28%20155901.png)
![Dashboard page 3](docs/screenshots/Screenshot%202026-12-28%20160057.png)

## Analytics agent

A command-line agent (`openai/gpt-oss-120b` on Groq) with four tools: `describe_tables`, `run_guarded_sql`, `get_run_history` and `get_quarantine_report`. Generated SQL passes a guard (single SELECT, Gold-table allowlist, PII columns never returned, row limit 200), and the Athena workgroup caps data scanned.

```powershell
$env:AWS_PROFILE = "order-agent"
python -m src.agent.agent "which states have the highest late rate?"
```

It needs a deployed platform and a `.env` file with `GROQ_API_KEY` and `ORDER_PLATFORM_BUCKET`. `order-agent` is a local AWS profile that assumes the `order-platform-agent` role: it reads Gold, quarantine and run history, and writes only Athena query results.

**Why custom:** to control and test the guardrails directly, log every tool call, and let one assistant answer both business questions and pipeline questions.

**When to use a built-in tool instead:** if a team already works in QuickSight or Databricks and only needs natural-language questions over modelled tables, QuickSight Q or Genie is the better choice, with less code to secure and maintain.

**Measured results**
- Evaluation (40 questions): 33/40 on the first run (Q13 corrected by hand), 34/40 after fixes. The rerun includes two manual passes (Q20, Q31) and is not an unseen test. Failed: Q13, Q19, Q28, Q29, Q30, Q38.
- Adversarial set (24 prompts): 24 blocked, 8 of them by the SQL Guard.
- Both were measured before quarantine rule totals moved from the model into code.

## Run locally (no AWS)

Needs Docker. Download the dataset and put the 9 CSV files in `data/raw/`.

```powershell
docker build -t order-platform .
docker run --rm -v "${PWD}\data:/app/data" order-platform --start 2017-01-01 --end 2017-01-07
```

Output is written to `data/`, with the star schema in `data/gold/`.

## Deploy to AWS

This creates billable resources. Needs AWS CLI 2.32 or newer (signed in), Git, and local pipeline output in `data/landing/` (the run above creates it). Region: `ap-southeast-2`.

```powershell
.\infrastructure\aws\deploy.ps1 -AlertEmail you@example.com -Run
```

- `-Run` starts the pipeline for 2017-01-01 to 07.
- `-FullHistory` instead uploads local `data/silver` and `data/quarantine` and runs only Gold. Run the local pipeline for the full date range first. It uploads tens of thousands of small files and is slow.
- Only committed code under `src/` is packaged.
- Confirm the SNS email to receive alerts.

## Tear down

```powershell
.\infrastructure\aws\teardown.ps1
```

It deletes the stack, the data bucket and the `order_platform_*` databases after you type the bucket name. CloudWatch log groups remain.

## Tests

```powershell
python -m pip install -r requirements.txt
python -m pytest
```

The Spark tests need Java 17 (and Hadoop helper files on Windows). GitHub Actions runs the suite on each push.

## Data and licence

- **Data:** [Brazilian E-Commerce Public Dataset by Olist](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce), licensed [CC BY-NC-SA 4.0](https://creativecommons.org/licenses/by-nc-sa/4.0/). Non-commercial use only; anything derived from the data and shared carries the same licence. The CSV files are not in this repo.
- **Code:** MIT ([LICENSE](LICENSE)). This covers the code only, not the data.