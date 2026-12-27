-- Run one statement at a time. Replace <bucket> in the console only.
CREATE DATABASE IF NOT EXISTS order_platform_ops;

CREATE EXTERNAL TABLE IF NOT EXISTS order_platform_ops.quarantine_customers (
    `_batch_id` string,
    `dq_rule` string,
    `dq_reason` string
)
STORED AS PARQUET
LOCATION 's3://<bucket>/quarantine/customers/';

CREATE EXTERNAL TABLE IF NOT EXISTS order_platform_ops.quarantine_order_items (
    `_batch_id` string,
    `dq_rule` string,
    `dq_reason` string
)
STORED AS PARQUET
LOCATION 's3://<bucket>/quarantine/order_items/';

CREATE EXTERNAL TABLE IF NOT EXISTS order_platform_ops.quarantine_order_payments (
    `_batch_id` string,
    `dq_rule` string,
    `dq_reason` string
)
STORED AS PARQUET
LOCATION 's3://<bucket>/quarantine/order_payments/';

CREATE EXTERNAL TABLE IF NOT EXISTS order_platform_ops.quarantine_order_reviews (
    `_batch_id` string,
    `dq_rule` string,
    `dq_reason` string
)
STORED AS PARQUET
LOCATION 's3://<bucket>/quarantine/order_reviews/';

CREATE EXTERNAL TABLE IF NOT EXISTS order_platform_ops.quarantine_orders (
    `_batch_id` string,
    `dq_rule` string,
    `dq_reason` string
)
STORED AS PARQUET
LOCATION 's3://<bucket>/quarantine/orders/';

CREATE EXTERNAL TABLE IF NOT EXISTS order_platform_ops.quarantine_products (
    `_batch_id` string,
    `dq_rule` string,
    `dq_reason` string
)
STORED AS PARQUET
LOCATION 's3://<bucket>/quarantine/products/';

