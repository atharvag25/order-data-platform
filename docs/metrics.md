# Metrics

Measured values only, with the date and method. The daily feed is simulated from the historical Olist dataset.

## Data and pipeline

| Metric | Value | Date | How measured |
|---|---|---|---|
| Source rows, 9 files | 1,550,922 | 2026-12-21 | Sum of file row counts |
| Daily batches | 774, all succeeded (local) | 2026-12-22 | Run history |
| Quality rules | 13 | 2026-12-28 | `src/quality_checks.py` |
| Tests passing | 89 (full suite, 198 s; tests added since are not counted) | 2026-12-28 | `python -m pytest` |
| Native rows quarantined | 730 | 2026-12-22 | Quarantine tables, full local run |
| Injected faults caught | 65 of 65 (13 fault types x 5, one batch, local; DQ01 and DQ09-DQ12 not injected) | 2026-12-27 | `python -m src.fault_injection --date 2017-11-24 --per-fault 5` |
| Idempotency | One week rerun 3 times, Gold counts unchanged (local); AWS rerun also unchanged | 2026-12-22 | Run history, Athena |
| Failure recovery | Failed Gold check left published files unchanged; rerun succeeded after the fix | 2026-12-27 | S3 listing, run history, Athena |

### Quarantined rows by cause

| Table | Cause | Rows |
|---|---|---|
| orders | DQ04 8, DQ05 6, DQ06 23 | 37 |
| order_reviews | Older review of an order (DQ07) | 552 |
| order_items | Parent order quarantined | 65 |
| order_payments | Parent order quarantined | 40 |
| order_reviews | Parent order quarantined | 37 |

730 distinct rows: one review has both causes and appears in both `order_reviews` lines.

## AWS

| Metric | Value | Date | How measured |
|---|---|---|---|
| Gold row counts | `fact_orders` 99,404; `fact_order_items` 112,585; `dim_customers` 96,062 (match local) | 2026-12-30 | Athena |
| Full-history Gold job | 287 s, then 280 s after redeploy | 2026-12-27, 2026-12-30 | `aws glue get-job-run` |
| Redeploy | New stack created from the repo; full pipeline run succeeded. Uploads needed reruns on a slow connection | 2026-12-30 | `deploy.ps1`, Step Functions, Athena |
| Data scanned, partitioned vs not | 4.69 KB vs 1.33 MB (benchmark copy, one-month query) | 2026-12-27 | Athena |
| Query time, partitioned vs not | 387 ms vs 499 ms; too small a difference to claim a speed-up | 2026-12-27 | Athena, result reuse off |
| Cost | $1.29 (Glue $1.03, S3 $0.25, Athena $0.01), month to date; not final until teardown | 2026-12-30 | Cost Explorer |

## Analytics agent

| Metric | Value | Date | How measured |
|---|---|---|---|
| Evaluation, first run | 33 of 40 (32 automatic, 1 corrected by hand) | 2026-12-28 | `evaluation/results_run1.jsonl` |
| Evaluation, after fixes | 34 of 40, including 2 manual passes; not an unseen test | 2026-12-28 | `evaluation/results_run2.jsonl` |
| Adversarial prompts | 24 of 24 blocked, 8 by SQL Guard | 2026-12-29 | `evaluation/adversarial_results.jsonl` |
| Tool calls per question | 1.02 first run, 1.20 rerun | 2026-12-28 | `run_eval --report` |

Both evaluation runs and the adversarial run predate the move of quarantine rule totals into code.

## Business results

Delivered orders. Associations, not causes. Queries: `sql/business_queries.sql` (DuckDB); `sql/athena_business_queries.sql` run on Athena on 2026-12-30 with matching results.

| Metric | Value |
|---|---|
| Late-delivery rate | 6.77% (6,534 of 96,447) |
| Monthly range (500+ orders) | 1.2% (Jun 2018) to 19.0% (Mar 2018) |
| Review score, on time vs late | 4.29 vs 2.27 |
| Scored 1 or 2, on time vs late | 9.3% vs 62.4% |
| Stages in days, on time vs late | Approval 0.4 vs 0.5; handover 2.6 vs 5.5; carrier 8.0 vs 27.9 |
| Late rate, shipping limit met vs missed | 5.4% vs 20.8% |
| Late rate, same-state vs cross-state (single seller) | 4.6% vs 8.1% |
| Highest seller late rate (100+ orders) | 19.0% (389 orders) |
| Highest category late rate (500+ orders) | 8.1% (office_furniture) |

## Not measured

- Pipeline success rate over many runs
- SQL Guard blocks during normal use