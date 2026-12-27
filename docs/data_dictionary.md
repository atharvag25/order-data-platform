# Gold data dictionary

Database: `order_platform_gold`. These eight tables are the only ones the analytics agent may query.

**PII = yes:** the column may be used in joins and `COUNT(DISTINCT ...)`, but is never returned in results. `SELECT *` is rejected.

## fact_orders
Grain: one row per order (quarantined orders are excluded).

| Column | Type | PII | Description |
|---|---|---|---|
| order_id | string | no | Order key |
| customer_id | string | yes | Per-order customer key; do not use to count people |
| customer_unique_id | string | yes | Person key; joins to dim_customers |
| customer_state | string | no | Customer state for this order |
| order_status | string | no | delivered, shipped, canceled, unavailable, invoiced, processing, created, approved |
| purchase_date_key | int | no | yyyyMMdd; joins to dim_date.date_key |
| order_purchase_timestamp | timestamp | no | Purchase time |
| order_approved_at | timestamp | no | Approval time |
| order_delivered_carrier_date | timestamp | no | Handover to carrier |
| order_delivered_customer_date | timestamp | no | Delivery to customer |
| order_estimated_delivery_date | timestamp | no | Promised delivery date |
| delivery_days | int | no | Calendar days from purchase to delivery; null unless delivered with a delivery date |
| days_late | int | no | Delivery day minus estimated day; negative means early; null as above |
| is_late | boolean | no | days_late > 0; null as above |
| item_count | bigint | no | Number of items; 0 if none |
| items_value | decimal(20,2) | no | Sum of item prices, without freight |
| freight_value | decimal(20,2) | no | Sum of item freight |
| payment_value | decimal(20,2) | no | Sum of all payments for the order |
| review_score | int | no | 1 to 5, from the latest review; null if none |
| dq_flags | string | no | Data quality flags carried from Silver |

## fact_order_items
Grain: one row per order item (`order_id`, `order_item_id`).

| Column | Type | PII | Description |
|---|---|---|---|
| order_id | string | no | Joins to fact_orders |
| order_item_id | int | no | Item number within the order |
| product_id | string | no | Joins to dim_products |
| seller_id | string | no | Joins to dim_sellers |
| customer_unique_id | string | yes | Person key |
| order_status | string | no | Status of the order |
| purchase_date_key | int | no | yyyyMMdd |
| shipping_limit_date | timestamp | no | Seller's deadline to hand over to the carrier |
| price | decimal(10,2) | no | Item price |
| freight_value | decimal(10,2) | no | Item freight |

## dim_customers
Grain: one row per person, with the location from their latest order.

| Column | Type | PII | Description |
|---|---|---|---|
| customer_unique_id | string | yes | Person key |
| customer_zip_code_prefix | string | yes | Zip code prefix |
| customer_city | string | no | City |
| customer_state | string | no | Latest state; for order analysis use fact_orders.customer_state |
| has_multiple_states | boolean | no | Person has ordered from more than one state |

## dim_products
Grain: one row per product.

| Column | Type | PII | Description |
|---|---|---|---|
| product_id | string | no | Product key |
| product_category_name | string | no | Category in Portuguese; may be null |
| product_category_name_english | string | no | Category in English; may be null |
| product_name_length | int | no | Characters in the product name |
| product_description_length | int | no | Characters in the description |
| product_photos_qty | int | no | Number of photos |
| product_weight_g | int | no | Weight in grams |
| product_length_cm | int | no | Length in cm |
| product_height_cm | int | no | Height in cm |
| product_width_cm | int | no | Width in cm |

## dim_sellers
Grain: one row per seller.

| Column | Type | PII | Description |
|---|---|---|---|
| seller_id | string | no | Seller key |
| seller_zip_code_prefix | string | yes | Zip code prefix |
| seller_city | string | no | City |
| seller_state | string | no | State |

## dim_date
Grain: one row per day from the first to the last purchase date.

| Column | Type | PII | Description |
|---|---|---|---|
| date_key | int | no | yyyyMMdd |
| date | date | no | Calendar date |
| year | int | no | Year |
| quarter | int | no | 1 to 4 |
| month | int | no | 1 to 12 |
| month_name | string | no | Month name |
| day | int | no | Day of month |
| day_name | string | no | Weekday name |
| is_weekend | boolean | no | Saturday or Sunday |

## agg_delivery_performance
Grain: one row per purchase month and customer state; delivered orders only.

| Column | Type | PII | Description |
|---|---|---|---|
| month | string | no | yyyy-MM |
| customer_state | string | no | State |
| delivered_orders | bigint | no | Delivered orders with a delivery date |
| late_orders | bigint | no | Late orders |
| late_rate | double | no | Fraction from 0 to 1; to combine rows use sum(late_orders) / sum(delivered_orders) |
| avg_delivery_days | double | no | Average delivery_days; do not average across rows without weighting |

## agg_sales_performance
Grain: one row per purchase year, month and category. Excludes canceled and unavailable orders.

| Column | Type | PII | Description |
|---|---|---|---|
| year | int | no | Year |
| month | int | no | 1 to 12 |
| product_category_name_english | string | no | Category; may be null |
| orders | bigint | no | Distinct orders in this category; do not sum across categories to count orders |
| items | bigint | no | Items sold |
| revenue | decimal(20,2) | no | Sum of item prices, without freight |
| freight | decimal(20,2) | no | Sum of freight |

## Caveats
- 2016 and September to October 2018 have very few orders; exclude them from rate comparisons.
- Differences in late rate are associations, not proven causes.