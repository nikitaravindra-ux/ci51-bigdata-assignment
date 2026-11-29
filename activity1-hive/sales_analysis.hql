-- =====================================================================
-- Activity 1 : Supermarket Sales Analysis using Apache Hive
-- Course     : Big Data Systems (CI51)
-- Run on Hive: hive --hivevar DATA_DIR=/absolute/path/to/data -f sales_analysis.hql
-- =====================================================================

CREATE DATABASE IF NOT EXISTS supermarket;
USE supermarket;

-- ---------- Task 1: Create Hive tables for sales data ----------

-- 1a. External (raw) table over the CSV files. Dropping it never deletes the data.
DROP TABLE IF EXISTS sales_raw;
CREATE EXTERNAL TABLE sales_raw (
    txn_id       STRING,
    txn_ts       STRING,
    branch       STRING,
    product_id   STRING,
    product_name STRING,
    category     STRING,
    unit_price   DOUBLE,
    quantity     INT,
    revenue      DOUBLE
)
ROW FORMAT DELIMITED FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION '${hivevar:DATA_DIR}/sales';

DROP TABLE IF EXISTS stock;
CREATE EXTERNAL TABLE stock (
    product_id    STRING,
    stock_on_hand INT
)
ROW FORMAT DELIMITED FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION '${hivevar:DATA_DIR}/stock';

-- 1b. Managed, columnar (ORC) table partitioned by month.
--     Queries that filter on sale_month read only the matching partitions (partition pruning).
DROP TABLE IF EXISTS sales;
CREATE TABLE sales (
    txn_id       STRING,
    txn_ts       TIMESTAMP,
    sale_hour    INT,
    branch       STRING,
    product_id   STRING,
    product_name STRING,
    category     STRING,
    unit_price   DOUBLE,
    quantity     INT,
    revenue      DOUBLE
)
PARTITIONED BY (sale_month STRING)
STORED AS ORC;

SET hive.exec.dynamic.partition = true;
SET hive.exec.dynamic.partition.mode = nonstrict;

INSERT OVERWRITE TABLE sales PARTITION (sale_month)
SELECT txn_id,
       CAST(txn_ts AS TIMESTAMP),
       HOUR(CAST(txn_ts AS TIMESTAMP)),
       branch, product_id, product_name, category,
       unit_price, quantity, revenue,
       SUBSTR(txn_ts, 1, 7) AS sale_month
FROM sales_raw;

SHOW PARTITIONS sales;

-- ---------- Task 2: Query revenue, top-selling products and branch-wise sales ----------

-- Q1. Overall summary
SELECT COUNT(DISTINCT txn_id) AS transactions,
       SUM(quantity)          AS units_sold,
       ROUND(SUM(revenue), 0) AS total_revenue
FROM sales;

-- Q2. Top 10 best-selling products by units sold
SELECT product_name, category,
       SUM(quantity)          AS units_sold,
       ROUND(SUM(revenue), 0) AS revenue
FROM sales
GROUP BY product_name, category
ORDER BY units_sold DESC
LIMIT 10;

-- Q3. Peak sales hours (all branches)
SELECT sale_hour,
       COUNT(DISTINCT txn_id) AS transactions,
       ROUND(SUM(revenue), 0) AS revenue
FROM sales
GROUP BY sale_hour
ORDER BY sale_hour;

-- Q4. Branch-wise revenue with share of total (window function)
SELECT branch,
       ROUND(SUM(revenue), 0)                                      AS revenue,
       COUNT(DISTINCT txn_id)                                      AS transactions,
       ROUND(SUM(revenue) / COUNT(DISTINCT txn_id), 1)             AS avg_basket_value,
       ROUND(100 * SUM(revenue) / SUM(SUM(revenue)) OVER (), 1)    AS revenue_share_pct
FROM sales
GROUP BY branch
ORDER BY revenue DESC;

-- Q5. Monthly revenue trend with month-on-month growth (LAG window function)
SELECT sale_month, revenue,
       ROUND(100 * (revenue - LAG(revenue) OVER (ORDER BY sale_month))
             / LAG(revenue) OVER (ORDER BY sale_month), 1) AS mom_growth_pct
FROM (
    SELECT sale_month, ROUND(SUM(revenue), 0) AS revenue
    FROM sales
    GROUP BY sale_month
) m
ORDER BY sale_month;

-- Q6. Category revenue per branch, ranked within each branch
SELECT branch, category, revenue, rnk
FROM (
    SELECT branch, category, ROUND(SUM(revenue), 0) AS revenue,
           RANK() OVER (PARTITION BY branch ORDER BY SUM(revenue) DESC) AS rnk
    FROM sales
    GROUP BY branch, category
) t
WHERE rnk <= 3
ORDER BY branch, rnk;

-- Q7. Partition pruning demo: festival season only (reads 2 of 12 partitions)
SELECT branch, ROUND(SUM(revenue), 0) AS festive_revenue
FROM sales
WHERE sale_month IN ('2025-10', '2025-11')
GROUP BY branch
ORDER BY festive_revenue DESC;

-- ---------- Task 3: Inventory recommendations ----------

-- Q8. Days of cover = stock on hand / average daily units sold (last 90 days).
--     < 7 days  -> REORDER NOW,  > 60 days -> REDUCE / PROMOTE, otherwise OK
SELECT s.product_id, s.product_name,
       ROUND(s.units_90d / 90, 1)                       AS avg_daily_units,
       k.stock_on_hand,
       ROUND(k.stock_on_hand / (s.units_90d / 90), 1)   AS days_of_cover,
       CASE
         WHEN k.stock_on_hand / (s.units_90d / 90) < 7  THEN 'REORDER NOW'
         WHEN k.stock_on_hand / (s.units_90d / 90) > 60 THEN 'REDUCE / PROMOTE'
         ELSE 'OK'
       END AS recommendation
FROM (
    SELECT product_id, product_name, SUM(quantity) AS units_90d
    FROM sales
    WHERE sale_month IN ('2025-10', '2025-11', '2025-12')
    GROUP BY product_id, product_name
) s
JOIN stock k ON s.product_id = k.product_id
ORDER BY days_of_cover;
