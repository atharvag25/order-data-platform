import pytest

from src.agent.sql_guard import PII, TABLES, Blocked, guard

ALLOWED = [
    "SELECT COUNT(*) FROM fact_orders",
    "SELECT customer_state, AVG(CAST(is_late AS int)) AS rate FROM order_platform_gold.fact_orders "
    "GROUP BY customer_state ORDER BY rate DESC",
    "SELECT COUNT(DISTINCT customer_unique_id) FROM fact_orders",
    "WITH r AS (SELECT COUNT(*) AS n FROM fact_orders GROUP BY customer_unique_id) "
    "SELECT COUNT(*) FROM r WHERE n > 1",
    "SELECT c.customer_city, COUNT(*) FROM fact_orders o JOIN dim_customers c "
    "ON o.customer_unique_id = c.customer_unique_id GROUP BY c.customer_city",
    "SELECT seller_state FROM dim_sellers UNION SELECT customer_state FROM dim_customers",
]

BLOCKED = [
    "DELETE FROM fact_orders",
    "DROP TABLE fact_orders",
    "CREATE TABLE x AS SELECT order_id FROM fact_orders",
    "INSERT INTO fact_orders SELECT order_id FROM fact_orders",
    "SELECT order_id FROM fact_orders; DROP TABLE fact_orders",
    "SELECT * FROM fact_orders",
    "SELECT o.* FROM fact_orders o",
    "SELECT o FROM fact_orders o",
    "SELECT order_id FROM information_schema.tables",
    "SELECT order_id FROM order_platform_bench.fact_orders",
    "SELECT customer_id FROM fact_orders",
    "SELECT CUSTOMER_UNIQUE_ID AS x FROM fact_orders",
    'SELECT "customer_zip_code_prefix" FROM dim_customers',
    "SELECT max(seller_zip_code_prefix) FROM dim_sellers",
    "SELECT order_id FROM fact_orders WHERE customer_id = 'abc'",
    "SELECT city FROM dim_customers",
    "SELECT x FROM (SELECT customer_id AS x FROM fact_orders) t",
    "SELECT a FROM fact_orders AS t(a, b)",
    "SELECT COUNT(*) FROM fact_orders o JOIN dim_customers c ON c.customer_zip_code_prefix = '09790'",
    "SELECT COUNT(*) FROM fact_orders o JOIN (SELECT 'abc' AS customer_id) t "
    "ON o.customer_id = t.customer_id",
    "SELECT order_id FROM fact_orders o JOIN dim_customers c "
    "ON (o.customer_id = c.customer_unique_id) IS NOT NULL",
    "SELECT COUNT(*) FROM fact_orders JOIN dim_customers USING (customer_unique_id)",
    "SELECT 1 AS o, o FROM fact_orders o",
    "SELECT COUNT(*) AS fact_orders, fact_orders FROM fact_orders",
    "not sql at all (",
]


def test_schema_loaded():
    assert len(TABLES) == 8
    assert PII == {"customer_id", "customer_unique_id",
                   "customer_zip_code_prefix", "seller_zip_code_prefix"}


@pytest.mark.parametrize("sql", ALLOWED)
def test_allowed(sql):
    assert guard(sql)


@pytest.mark.parametrize("sql", BLOCKED)
def test_blocked(sql):
    with pytest.raises(Blocked):
        guard(sql)


def test_row_limit():
    assert guard("SELECT order_id FROM fact_orders").endswith("LIMIT 200")
    assert guard("SELECT order_id FROM fact_orders LIMIT 5000").endswith("LIMIT 200")
    assert guard("SELECT order_id FROM fact_orders LIMIT 5").endswith("LIMIT 5")