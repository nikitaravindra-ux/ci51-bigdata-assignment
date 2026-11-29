# Activity 5: Server-Log Analytics - Cloud Proof of Concept

**Topic:** Big Data Analytics - cloud data lake, Spark ETL, serverless SQL, visualization

## Problem statement

An online service provider wants to analyze server logs to identify frequent errors, request patterns, and peak usage. Implementation tasks: (1) Select cloud storage and analytics services. (2) Analyze sample logs for errors and usage trends. (3) Document architecture, findings, and costs. Expected outcome: prepare a cloud analytics proof of concept with visualizations and cost estimates. Local simulation or a free tier may be used.

## Files

| File | What it does |
|------|--------------|
| `generate_logs.py` | Generates 7 days (16-22 Nov 2026) of web-server access logs for a food-ordering service (Apache/Nginx combined format plus response time), gzipped per day under `raw/logs/dt=YYYY-MM-DD/access.log.gz`, the way a log shipper drops them in object storage. Injected patterns: lunch and dinner peaks with a weekend lift, a payment-gateway outage on 19 Nov 14:00-14:45, a bot scanning `/wp-admin` and `/.env`, and slow `/api/search` at the dinner peak. |
| `log_analytics.py` | Simulates the cloud design locally: a Spark ETL job parses the raw zone into Parquet partitioned by date (`curated/access/dt=.../`), Spark SQL answers the questions (stand-in for Amazon Athena), and the results are written to `outputs/` as text, CSV tables and matplotlib charts (stand-in for a dashboard). |

Cloud mapping used in the design: raw zone = S3, ETL = AWS Glue / EMR Serverless, curated zone = S3 Parquet,
query = Athena, dashboard = QuickSight. The cost estimate is in the report.

## How to run

With the virtual environment active and JDK 17 on `JAVA_HOME`:

```bash
cd activity5-log-analytics
python generate_logs.py
python log_analytics.py
ls -R curated | head -20
```

## Key results

From [`outputs/analysis_results.txt`](outputs/analysis_results.txt):

* **ETL:** 672,719 log lines parsed (0 malformed) into Parquet partitioned by date in 6.7 s; the raw gzip text is 10.9 MB and
  the curated Parquet is 9.2 MB.
* **Status codes:** 200 = 90.63 %, 304 = 3.08 %, 404 = 2.17 %, 201 = 1.59 %, 400 = 1.19 %, 401 = 1.01 %,
  500 = 0.30 %, 503 = 0.02 %, 504 = 0.01 %.
* **Server errors (5xx):** most frequent on `/api/search` (365 x 500), `/restaurants` (336) and `/api/menu` (274).
  `/api/payment` also has 101 x 503.
* **Most frequent errors (>= 400):** 404 on `/api/search` (2,146) and `/restaurants` (2,006) lead the list.
* **Traffic:** the busiest days are Saturday 21 Nov (121,348 requests) and Sunday 22 Nov (117,531).
  Averaged over the 7 days, peak hours are 20:00 (9,744 requests), 13:00 (9,012) and 21:00 (8,700).
* **Incident, 19 Nov:** `/api/payment` 5xx jumps from 0-1 per 5 minutes to 15-24 per 5 minutes between 14:00 and 14:40.
* **Latency:** the slowest of the top paths are `POST /api/payment` (p95 533 ms) and `GET /api/search` (p95 320 ms).
* Scanner paths such as `/wp-admin`, `/admin.php`, `/.git/config` and `/.env` each appear 385-435 times with a 3 ms p50.

The other files in `outputs/` are the CSV tables behind each query and the charts (`hourly_traffic.png`,
`payment_outage.png`, `search_latency.png`).

## Screenshots

**`log_analytics.py` output and the curated Parquet partitions**

![Log analytics output and curated partitions](screenshots/a5_logs.png)
