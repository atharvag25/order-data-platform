-- Business queries over the local gold layer (DuckDB). Run from the repo root.

CREATE OR REPLACE VIEW fact_orders AS
SELECT * FROM read_parquet('data/gold/fact_orders/*.parquet');
CREATE OR REPLACE VIEW fact_order_items AS
SELECT * FROM read_parquet('data/gold/fact_order_items/*.parquet');
CREATE OR REPLACE VIEW dim_products AS
SELECT * FROM read_parquet('data/gold/dim_products/*.parquet');
CREATE OR REPLACE VIEW dim_sellers AS
SELECT * FROM read_parquet('data/gold/dim_sellers/*.parquet');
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

-- Q06: Average order value by month (item value, excluding freight).
SELECT d.year, d.month,
       COUNT(*) AS orders,
       ROUND(AVG(f.items_value), 2) AS avg_order_value
FROM fact_orders f
JOIN dim_date d ON d.date_key = f.purchase_date_key
WHERE f.item_count > 0 AND f.order_status NOT IN ('canceled', 'unavailable')
GROUP BY d.year, d.month
ORDER BY d.year, d.month;

-- Q07: Order status distribution.
SELECT order_status,
       COUNT(*) AS orders,
       ROUND(100.0 * COUNT(*) / SUM(COUNT(*)) OVER (), 2) AS pct
FROM fact_orders
GROUP BY order_status
ORDER BY orders DESC;

-- Q08: Monthly delivery duration (500+ delivered orders).
SELECT d.year, d.month,
       ROUND(AVG(f.delivery_days), 1) AS avg_days,
       MEDIAN(f.delivery_days) AS median_days,
       ROUND(AVG(f.days_late) FILTER (WHERE f.is_late), 1) AS avg_days_late
FROM fact_orders f
JOIN dim_date d ON d.date_key = f.purchase_date_key
WHERE f.is_late IS NOT NULL
GROUP BY d.year, d.month
HAVING COUNT(*) >= 500
ORDER BY d.year, d.month;

-- Q09: Top 10 sellers by revenue and by order volume.
WITH sellers AS (
    SELECT seller_id, COUNT(DISTINCT order_id) AS orders, SUM(price) AS revenue
    FROM fact_order_items
    WHERE order_status NOT IN ('canceled', 'unavailable')
    GROUP BY seller_id
),
ranked AS (
    SELECT *,
           RANK() OVER (ORDER BY revenue DESC) AS revenue_rank,
           RANK() OVER (ORDER BY orders DESC) AS volume_rank
    FROM sellers
)
SELECT r.seller_id, s.seller_state, r.orders, r.revenue, r.revenue_rank, r.volume_rank
FROM ranked r
LEFT JOIN dim_sellers s ON s.seller_id = r.seller_id
WHERE r.revenue_rank <= 10 OR r.volume_rank <= 10
ORDER BY r.revenue_rank;

-- Q10: Review score, late vs on-time deliveries.
SELECT is_late,
       COUNT(review_score) AS reviewed_orders,
       ROUND(AVG(review_score), 2) AS avg_score,
       ROUND(100.0 * COUNT(*) FILTER (WHERE review_score <= 2) / COUNT(review_score), 1) AS low_score_pct
FROM fact_orders
WHERE is_late IS NOT NULL
GROUP BY is_late
ORDER BY is_late;
-- Q11: Average days per delivery stage, late vs on-time.
SELECT is_late,
       COUNT(*) AS orders,
       ROUND(AVG(date_diff('second', order_purchase_timestamp, order_approved_at)) / 86400, 1) AS approval_days,
       ROUND(AVG(date_diff('second', order_approved_at, order_delivered_carrier_date)) / 86400, 1) AS handover_days,
       ROUND(AVG(date_diff('second', order_delivered_carrier_date, order_delivered_customer_date)) / 86400, 1) AS carrier_days
FROM fact_orders
WHERE is_late IS NOT NULL
GROUP BY is_late
ORDER BY is_late;

-- Q12: Late rate when the seller missed vs met the shipping limit.
WITH limits AS (
    SELECT order_id, MIN(shipping_limit_date) AS shipping_limit
    FROM fact_order_items
    GROUP BY order_id
)
SELECT f.order_delivered_carrier_date > l.shipping_limit AS missed_shipping_limit,
       COUNT(*) AS orders,
       ROUND(100.0 * COUNT(*) FILTER (WHERE f.is_late) / COUNT(*), 1) AS late_pct
FROM fact_orders f
JOIN limits l ON l.order_id = f.order_id
WHERE f.is_late IS NOT NULL AND f.order_delivered_carrier_date IS NOT NULL
GROUP BY missed_shipping_limit
ORDER BY missed_shipping_limit;

-- Q13: Late rate, same-state vs cross-state (single-seller orders).
WITH single_seller AS (
    SELECT order_id, MIN(seller_id) AS seller_id
    FROM fact_order_items
    GROUP BY order_id
    HAVING COUNT(DISTINCT seller_id) = 1
)
SELECT f.customer_state = s.seller_state AS same_state,
       COUNT(*) AS orders,
       ROUND(AVG(f.delivery_days), 1) AS avg_delivery_days,
       ROUND(100.0 * COUNT(*) FILTER (WHERE f.is_late) / COUNT(*), 1) AS late_pct
FROM fact_orders f
JOIN single_seller o ON o.order_id = f.order_id
JOIN dim_sellers s ON s.seller_id = o.seller_id
WHERE f.is_late IS NOT NULL
GROUP BY same_state
ORDER BY same_state;

-- Q14: Sellers with the highest late rate (100+ delivered orders).
WITH seller_orders AS (
    SELECT DISTINCT seller_id, order_id
    FROM fact_order_items
)
SELECT o.seller_id,
       COUNT(*) AS delivered_orders,
       ROUND(100.0 * COUNT(*) FILTER (WHERE f.is_late) / COUNT(*), 1) AS late_pct
FROM seller_orders o
JOIN fact_orders f ON f.order_id = o.order_id
WHERE f.is_late IS NOT NULL
GROUP BY o.seller_id
HAVING COUNT(*) >= 100
ORDER BY late_pct DESC, delivered_orders DESC
LIMIT 10;

-- Q15: Late rate by product category (500+ delivered orders).
WITH category_orders AS (
    SELECT DISTINCT
           COALESCE(p.product_category_name_english, p.product_category_name, 'unknown') AS category,
           i.order_id
    FROM fact_order_items i
    LEFT JOIN dim_products p ON p.product_id = i.product_id
)
SELECT c.category,
       COUNT(*) AS delivered_orders,
       ROUND(100.0 * COUNT(*) FILTER (WHERE f.is_late) / COUNT(*), 1) AS late_pct
FROM category_orders c
JOIN fact_orders f ON f.order_id = c.order_id
WHERE f.is_late IS NOT NULL
GROUP BY c.category
HAVING COUNT(*) >= 500
ORDER BY late_pct DESC
LIMIT 10;