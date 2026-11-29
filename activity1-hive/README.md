# Activity 1: Supermarket Sales Analysis using Apache Hive

**Topic:** Apache Hive - data warehousing and SQL analytics on large data

## Problem statement

A supermarket wants to analyze sales data to identify best selling products, peak sales hours, branch-wise revenue, and monthly trends. Implementation tasks: (1) Create Hive tables for sales data. (2) Query revenue, top selling products, and branch-wise sales. (3) Recommend inventory improvements. Expected outcome: a sales analysis report with queries, outputs, and business insights.

## Files

| File | What it does |
|------|--------------|
| `generate_sales.py` | Generates the synthetic dataset (fixed seed): 182,444 line items / 65,755 transactions, 4 Bengaluru branches, 24 products, Jan-Dec 2025, written to `data/sales/sales.csv` and `data/stock/stock.csv`. |
| `sales_analysis.hql` | The HiveQL script: external tables over the CSVs, a managed ORC table partitioned by month, and queries Q1-Q8: overall summary, top 10 products, peak hours, branch revenue share (window function), monthly trend with month-on-month growth (LAG), category ranking per branch, a partition-pruning demo, and inventory days of cover. |
| `run_hql.py` | Optional alternative: runs the same `.hql` statement by statement on Spark SQL with Hive support (embedded Derby metastore) and writes `outputs/hive_results.txt`. |

## How to run (Apache Hive 4.0.0 in Docker)

From the repository root, with Docker (OrbStack) running:

```bash
cd activity1-hive && python generate_sales.py && cd ..

docker run -d --name hive4 -p 10000:10000 -e SERVICE_NAME=hiveserver2 \
  -v "$PWD/activity1-hive/data":/opt/data apache/hive:4.0.0

until docker exec hive4 beeline -u jdbc:hive2://localhost:10000/ -e "select 1;" >/dev/null 2>&1; do sleep 5; done

docker exec -i hive4 beeline -u jdbc:hive2://localhost:10000/ \
  --hivevar DATA_DIR=file:///opt/data -f /dev/stdin < activity1-hive/sales_analysis.hql
```

The container cannot see host files, hence the bind mount at `/opt/data` and `DATA_DIR=file:///opt/data`.
HiveServer2 needs a few seconds after start before it accepts connections (the `until` loop).
Remove the container afterwards with `docker rm -f hive4`.

Alternative without Docker: `python run_hql.py` (Spark SQL engine; needs JDK 17 and `pyspark`).

## Key results

From [`outputs/hive_results_beeline.txt`](outputs/hive_results_beeline.txt) (Apache Hive 4.0.0 via Beeline):

* **Q1 overall:** 65,755 transactions, 291,453 units sold, total revenue 29,169,038 (Beeline prints it as `2.9169038E7`).
* **Q2 best sellers (by units):** Toned Milk 1L (31,198), Bananas 1 dozen (23,989), Tomatoes 1kg (22,620).
* **Q3 peak hours:** the busiest hours are 19:00 (9,407 transactions), 18:00 (8,384) and 20:00 (6,878).
* **Q4 branch revenue:** Malleshwaram 8,948,389 (30.7%), Whitefield 8,100,240 (27.8%), Jayanagar 7,168,729 (24.6%), Yelahanka 4,951,680 (17.0%).
* **Q8 inventory recommendations (days of cover):** *reorder now* for Bread Loaf (5.4 days), Toned Milk 1L (5.6) and Filter Coffee 500g (6.4); *reduce / promote* for Green Tea 100 bags (64.6), Quinoa 500g (96.1) and Imported Olive Oil 1L (99.5).

The Spark SQL run (`outputs/hive_results.txt`) gives identical values. Two cosmetic differences: Beeline prints the table
aliases in column headers (`s.product_id`), and rows that tie on days of cover in Q8 (Potato Chips 100g and Curd 500g, both
7.3) come out in a different order.

`outputs/` also has `peak_hours.png` and `monthly_revenue.png`.

## Screenshots

**Hive table creation and partitions** (Beeline session on Apache Hive 4.0.0)

![Hive table creation and partitions](screenshots/a1_tables.png)

**Q2 (top products) and Q8 (inventory recommendations)**

![Q2 and Q8 query output](screenshots/a1_queries.png)
