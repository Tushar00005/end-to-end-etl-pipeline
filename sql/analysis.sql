-- analysis.sql
-- Analytical queries to run against the loaded data.
-- Usage: mysql -u root -p ecommerce_etl < sql/analysis.sql
-- (or paste individual queries into MySQL Workbench / a MySQL client)

USE ecommerce_etl;

-- ---------------------------------------------------------------------
-- 1. Total sales (all completed + pending + returned + cancelled orders)
-- ---------------------------------------------------------------------
SELECT
    ROUND(SUM(total_amount), 2) AS total_sales,
    COUNT(*)                    AS total_orders
FROM orders;

-- ---------------------------------------------------------------------
-- 2. Number of orders and revenue by order status
-- ---------------------------------------------------------------------
SELECT
    status,
    COUNT(*)                    AS order_count,
    ROUND(SUM(total_amount), 2) AS revenue
FROM orders
GROUP BY status
ORDER BY revenue DESC;

-- ---------------------------------------------------------------------
-- 3. Sales by customer (JOIN + GROUP BY)
-- ---------------------------------------------------------------------
SELECT
    c.customer_id,
    c.first_name,
    c.last_name,
    COUNT(o.order_id)           AS total_orders,
    ROUND(SUM(o.total_amount), 2) AS total_spent
FROM customers c
JOIN orders o ON o.customer_id = c.customer_id
GROUP BY c.customer_id, c.first_name, c.last_name
ORDER BY total_spent DESC;

-- ---------------------------------------------------------------------
-- 4. Sales by product category
-- ---------------------------------------------------------------------
SELECT
    category,
    COUNT(*)                      AS orders_count,
    SUM(quantity)                 AS units_sold,
    ROUND(SUM(total_amount), 2)   AS revenue
FROM orders
GROUP BY category
ORDER BY revenue DESC;

-- ---------------------------------------------------------------------
-- 5. Top 5 best-selling products by revenue
-- ---------------------------------------------------------------------
SELECT
    product_name,
    SUM(quantity)               AS units_sold,
    ROUND(SUM(total_amount), 2) AS revenue
FROM orders
GROUP BY product_name
ORDER BY revenue DESC
LIMIT 5;

-- ---------------------------------------------------------------------
-- 6. Monthly sales trend
-- ---------------------------------------------------------------------
SELECT
    DATE_FORMAT(order_date, '%Y-%m') AS sales_month,
    COUNT(*)                          AS order_count,
    ROUND(SUM(total_amount), 2)       AS revenue
FROM orders
GROUP BY sales_month
ORDER BY sales_month;

-- ---------------------------------------------------------------------
-- 7. Top 10 customers by total spend (GROUP BY + HAVING)
--    HAVING filters here on the aggregated total, not a raw column,
--    which is exactly why HAVING exists instead of WHERE.
-- ---------------------------------------------------------------------
SELECT
    c.customer_id,
    c.first_name,
    c.last_name,
    ROUND(SUM(o.total_amount), 2) AS total_spent
FROM customers c
JOIN orders o ON o.customer_id = c.customer_id
GROUP BY c.customer_id, c.first_name, c.last_name
HAVING total_spent > 2000
ORDER BY total_spent DESC
LIMIT 10;

-- ---------------------------------------------------------------------
-- 8. Average order value overall
-- ---------------------------------------------------------------------
SELECT ROUND(AVG(total_amount), 2) AS avg_order_value
FROM orders;

-- ---------------------------------------------------------------------
-- 9. Customers who have never placed an order (LEFT JOIN)
-- ---------------------------------------------------------------------
SELECT
    c.customer_id,
    c.first_name,
    c.last_name
FROM customers c
LEFT JOIN orders o ON o.customer_id = c.customer_id
WHERE o.order_id IS NULL;

-- ---------------------------------------------------------------------
-- 10. Customers whose total spend is above the overall average
--     (subquery in the WHERE clause)
-- ---------------------------------------------------------------------
SELECT
    customer_id,
    total_spent
FROM customer_order_summary
WHERE total_spent > (
    SELECT AVG(total_spent) FROM customer_order_summary
)
ORDER BY total_spent DESC;

-- ---------------------------------------------------------------------
-- 11. Category revenue as a percentage of total revenue
--     (subquery in the SELECT clause)
-- ---------------------------------------------------------------------
SELECT
    category,
    ROUND(SUM(total_amount), 2) AS category_revenue,
    ROUND(
        SUM(total_amount) * 100.0 / (SELECT SUM(total_amount) FROM orders),
        2
    ) AS pct_of_total_revenue
FROM orders
GROUP BY category
ORDER BY category_revenue DESC;

-- ---------------------------------------------------------------------
-- 12. Rank customers by total spend using a window function
-- ---------------------------------------------------------------------
SELECT
    customer_id,
    total_spent,
    RANK() OVER (ORDER BY total_spent DESC) AS spend_rank
FROM customer_order_summary
ORDER BY spend_rank;

-- ---------------------------------------------------------------------
-- 13. Running (cumulative) monthly revenue using a window function
-- ---------------------------------------------------------------------
SELECT
    sales_month,
    monthly_revenue,
    ROUND(SUM(monthly_revenue) OVER (ORDER BY sales_month), 2) AS running_total_revenue
FROM (
    SELECT
        DATE_FORMAT(order_date, '%Y-%m') AS sales_month,
        SUM(total_amount)                AS monthly_revenue
    FROM orders
    GROUP BY sales_month
) AS monthly_totals
ORDER BY sales_month;
