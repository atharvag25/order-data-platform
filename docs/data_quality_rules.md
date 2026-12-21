# Data Quality Rules

Found during exploration (`notebooks/01_explore_data.ipynb`, 2026-12-21).
Each rule becomes one function in `src/quality_checks.py` and one pytest test.

**Actions:** `quarantine` = move the row to quarantine with the reason; `flag` = keep the row but log a warning; `fix` = correct it in the clean layer.

| ID | Table | Rule (what must be true) | Found | Action |
|---|---|---|---|---|
| DQ01 | geolocation | No exact duplicate rows; one lat/lng per zip prefix | 261,831 duplicates | fix: dedupe, average lat/lng per prefix |
| DQ02 | orders | Delivered orders have `order_approved_at` | 14 | flag |
| DQ03 | orders | Delivered orders have a carrier date | 2 | flag |
| DQ04 | orders | Delivered orders have a customer delivery date | 8 | quarantine |
| DQ05 | orders | Non-delivered orders have no customer delivery date | 6 | quarantine |
| DQ06 | orders | Customer delivery is not before carrier pickup | 23 | quarantine |
| DQ07 | order_reviews | One review per `review_id` and per order | 814 duplicate IDs, 551 orders | fix: keep latest review per order |
| DQ08 | orders | Invoiced or shipped orders have at least one item | 3 | flag |
| DQ09 | products | Category, name length, description length, photos present | 610 | fix: category = "unknown" |
| DQ10 | products | Weight and dimensions present | 2 | flag, exclude from model |
| DQ11 | products | Column names spelled correctly | 2 columns | fix: rename `lenght` to `length` |
| DQ12 | translation | Every product category has an English name | 2 missing | fix: add mapping manually |
| DQ13 | customers | A `customer_unique_id` maps to one state | 39 | flag, use `customer_id` as the per-order key |

## Rules that always hold (checked every run)
- Delivery before purchase: 0 found. Keep as a check.
- Approval before purchase: 0 found. Keep as a check.
- Items with no matching order: 0 found. Keep as a check.

## Expected, not errors
- Canceled and unavailable orders have no delivery dates or items.
- Empty review titles and messages (88% and 59% empty).

## Modelling exclusions
- Sparse months (2016, Sep-Oct 2018) are excluded from the model and from rate comparisons.
- Only delivered orders with a customer delivery date are used to compute lateness.

## Dataset licence
Olist data is CC BY-NC-SA 4.0. Credit Olist, link the Kaggle dataset, never commit the raw CSVs.