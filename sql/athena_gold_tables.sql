-- Gold tables in the Glue Data Catalog. Run one statement at a time in Athena.
-- Replace <bucket> in the console only; do not commit the real name.

CREATE DATABASE IF NOT EXISTS order_platform_gold;

CREATE EXTERNAL TABLE IF NOT EXISTS order_platform_gold.fact_orders (
    `order_id` string,
    `customer_id` string,
    `customer_unique_id` string,
    `customer_state` string,
    `order_status` string,
    `purchase_date_key` int,
    `order_purchase_timestamp` timestamp,
    `order_approved_at` timestamp,
    `order_delivered_carrier_date` timestamp,
    `order_delivered_customer_date` timestamp,
    `order_estimated_delivery_date` timestamp,
    `delivery_days` int,
    `days_late` int,
    `is_late` boolean,
    `item_count` bigint,
    `items_value` decimal(20,2),
    `freight_value` decimal(20,2),
    `payment_value` decimal(20,2),
    `review_score` int,
    `dq_flags` string
)
STORED AS PARQUET
LOCATION 's3://<bucket>/gold/fact_orders/';

CREATE EXTERNAL TABLE IF NOT EXISTS order_platform_gold.fact_order_items (
    `order_id` string,
    `order_item_id` int,
    `product_id` string,
    `seller_id` string,
    `customer_unique_id` string,
    `order_status` string,
    `purchase_date_key` int,
    `shipping_limit_date` timestamp,
    `price` decimal(10,2),
    `freight_value` decimal(10,2)
)
STORED AS PARQUET
LOCATION 's3://<bucket>/gold/fact_order_items/';

CREATE EXTERNAL TABLE IF NOT EXISTS order_platform_gold.dim_customers (
    `customer_unique_id` string,
    `customer_zip_code_prefix` string,
    `customer_city` string,
    `customer_state` string,
    `has_multiple_states` boolean
)
STORED AS PARQUET
LOCATION 's3://<bucket>/gold/dim_customers/';

CREATE EXTERNAL TABLE IF NOT EXISTS order_platform_gold.dim_products (
    `product_id` string,
    `product_category_name` string,
    `product_category_name_english` string,
    `product_name_length` int,
    `product_description_length` int,
    `product_photos_qty` int,
    `product_weight_g` int,
    `product_length_cm` int,
    `product_height_cm` int,
    `product_width_cm` int
)
STORED AS PARQUET
LOCATION 's3://<bucket>/gold/dim_products/';

CREATE EXTERNAL TABLE IF NOT EXISTS order_platform_gold.dim_sellers (
    `seller_id` string,
    `seller_zip_code_prefix` string,
    `seller_city` string,
    `seller_state` string
)
STORED AS PARQUET
LOCATION 's3://<bucket>/gold/dim_sellers/';

CREATE EXTERNAL TABLE IF NOT EXISTS order_platform_gold.dim_date (
    `date_key` int,
    `date` date,
    `year` int,
    `quarter` int,
    `month` int,
    `month_name` string,
    `day` int,
    `day_name` string,
    `is_weekend` boolean
)
STORED AS PARQUET
LOCATION 's3://<bucket>/gold/dim_date/';

CREATE EXTERNAL TABLE IF NOT EXISTS order_platform_gold.agg_delivery_performance (
    `month` string,
    `customer_state` string,
    `delivered_orders` bigint,
    `late_orders` bigint,
    `late_rate` double,
    `avg_delivery_days` double
)
STORED AS PARQUET
LOCATION 's3://<bucket>/gold/agg_delivery_performance/';

CREATE EXTERNAL TABLE IF NOT EXISTS order_platform_gold.agg_sales_performance (
    `year` int,
    `month` int,
    `product_category_name_english` string,
    `orders` bigint,
    `items` bigint,
    `revenue` decimal(20,2),
    `freight` decimal(20,2)
)
STORED AS PARQUET
LOCATION 's3://<bucket>/gold/agg_sales_performance/';