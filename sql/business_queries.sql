-- Business queries over the local gold layer (DuckDB). Run from the repo root.

CREATE OR REPLACE VIEW fact_orders AS
SELECT * FROM read_parquet('data/gold/fact_orders/*.parquet');
CREATE OR REPLACE VIEW fact_order_items AS
SELECT * FROM read_parquet('data/gold/fact_order_items/*.parquet');
CREATE OR REPLACE VIEW dim_products AS
SELECT * FROM read_parquet('data/gold/dim_products/*.parquet');
CREATE OR REPLACE VIEW dim_date AS
SELECT * FROM read_parquet('data/gold/dim_date/*.parquet');

-- Q01: Overall late-delivery rate (delivered orders with a delivery date).
SELECT
    COUNT(*) AS delivered_orders,
    COUNT(*) FILTER (WHERE is_late) AS late_orders,
    ROUND(100.0 * COUNT(*) FILTER (WHERE is_late) / COUNT(*), 2) AS late_pct
FROM fact_orders
WHERE is_late IS NOT NULL;

-- Q02: Monthly late rate and change from the previous listed month (500+ orders).
WITH monthly AS (
    SELECT d.year, d.month, COUNT(*) AS delivered_orders,
           100.0 * COUNT(*) FILTER (WHERE f.is_late) / COUNT(*) AS late_pct
    FROM fact_orders f
    JOIN dim_date d ON d.date_key = f.purchase_date_key
    WHERE f.is_late IS NOT NULL
    GROUP BY d.year, d.month
    HAVING COUNT(*) >= 500
)
SELECT year, month, delivered_orders,
       ROUND(late_pct, 1) AS late_pct,
       ROUND(late_pct - LAG(late_pct) OVER (ORDER BY year, month), 1) AS change_points
FROM monthly
ORDER BY year, month;

-- Q03: Late rate by customer state, ranked (500+ orders).
SELECT customer_state,
       COUNT(*) AS delivered_orders,
       ROUND(100.0 * COUNT(*) FILTER (WHERE is_late) / COUNT(*), 1) AS late_pct,
       RANK() OVER (ORDER BY COUNT(*) FILTER (WHERE is_late) * 1.0 / COUNT(*) DESC) AS late_rank
FROM fact_orders
WHERE is_late IS NOT NULL
GROUP BY customer_state
HAVING COUNT(*) >= 500
ORDER BY late_rank;

-- Q04: Monthly orders, item revenue and running total.
WITH monthly AS (
    SELECT d.year, d.month, COUNT(DISTINCT i.order_id) AS orders, SUM(i.price) AS revenue
    FROM fact_order_items i
    JOIN dim_date d ON d.date_key = i.purchase_date_key
    WHERE i.order_status NOT IN ('canceled', 'unavailable')
    GROUP BY d.year, d.month
)
SELECT year, month, orders, revenue,
       SUM(revenue) OVER (ORDER BY year, month) AS running_revenue
FROM monthly
ORDER BY year, month;

-- Q05: Top 10 product categories by item revenue.
SELECT COALESCE(p.product_category_name_english, p.product_category_name, 'unknown') AS category,
       COUNT(*) AS items,
       SUM(i.price) AS revenue
FROM fact_order_items i
LEFT JOIN dim_products p ON p.product_id = i.product_id
WHERE i.order_status NOT IN ('canceled', 'unavailable')
GROUP BY category
ORDER BY revenue DESC
LIMIT 10;