-- Partitioned vs unpartitioned scan benchmark (Athena, workgroup order-platform-wg).
-- Athena runs one statement at a time. Result reuse must be OFF when measuring.
-- Data: the .parquet files of the local full-history gold/fact_orders (99,404 rows),
-- uploaded to s3://<bucket>/benchmark/fact_orders_flat/.
--
-- Result, 2026-12-27:
--   unpartitioned         1.33 MB scanned, median 499 ms (3 runs)
--   partitioned by month  4.69 KB scanned, median 387 ms (4 runs)

CREATE DATABASE IF NOT EXISTS order_platform_bench;

CREATE EXTERNAL TABLE order_platform_bench.fact_orders_flat (
  order_id string,
  customer_state string,
  order_status string,
  order_purchase_timestamp timestamp,
  is_late boolean
)
STORED AS PARQUET
LOCATION 's3://<bucket>/benchmark/fact_orders_flat/';

CREATE TABLE order_platform_bench.fact_orders_part
WITH (format = 'PARQUET', partitioned_by = ARRAY['month']) AS
SELECT order_id, customer_state, order_status, order_purchase_timestamp, is_late,
       date_format(order_purchase_timestamp, '%Y-%m') AS month
FROM order_platform_bench.fact_orders_flat;

-- Both counts must match.
SELECT (SELECT COUNT(*) FROM order_platform_bench.fact_orders_flat) AS flat_rows,
       (SELECT COUNT(*) FROM order_platform_bench.fact_orders_part) AS part_rows;

-- Unpartitioned
SELECT customer_state, COUNT(*) AS delivered, COUNT_IF(is_late) AS late
FROM order_platform_bench.fact_orders_flat
WHERE order_purchase_timestamp >= TIMESTAMP '2018-03-01 00:00:00'
  AND order_purchase_timestamp <  TIMESTAMP '2018-04-01 00:00:00'
  AND is_late IS NOT NULL
GROUP BY customer_state
ORDER BY customer_state;

-- Partitioned
SELECT customer_state, COUNT(*) AS delivered, COUNT_IF(is_late) AS late
FROM order_platform_bench.fact_orders_part
WHERE month = '2018-03'
  AND is_late IS NOT NULL
GROUP BY customer_state
ORDER BY customer_state;