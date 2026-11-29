"""Activity 5 - Server-log analytics proof of concept (local simulation of a cloud data lake).

Cloud design being simulated (AWS naming; the GCP equivalent is in the report):
  raw zone      s3://foodapp-logs/raw/logs/dt=YYYY-MM-DD/*.log.gz   <- log shipper
  ETL           Spark job (AWS Glue / EMR Serverless)  parse + clean
  curated zone  s3://foodapp-logs/curated/access/dt=.../*.parquet  (columnar, partitioned)
  query         Spark SQL here  ==  Amazon Athena (Presto/Trino SQL) in the cloud
  dashboard     matplotlib charts here == Amazon QuickSight

Usage: python log_analytics.py
"""
import os, time
from pyspark.sql import SparkSession, functions as F

HERE = os.path.dirname(os.path.abspath(__file__))
OUTD = os.path.join(HERE, "outputs"); os.makedirs(OUTD, exist_ok=True)
LOG = open(os.path.join(OUTD, "analysis_results.txt"), "w")
def log(s=""):
    print(s); LOG.write(s + "\n")

spark = (SparkSession.builder.appName("CI51-Activity5-LogAnalytics").master("local[*]")
         .config("spark.sql.shuffle.partitions", "8")
         .config("spark.sql.parquet.compression.codec", "zstd").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

# ---------------------------------------------------------------- ETL: raw -> curated
t0 = time.time()
raw = spark.read.text(os.path.join(HERE, "raw", "logs"))        # picks up dt= partitions
PAT = r'^(\S+) \S+ \S+ \[([^\]]+)\] "(\S+) (\S+) [^"]*" (\d{3}) (\d+) "[^"]*" "([^"]*)" (\d+)$'
parsed = raw.select(
    F.regexp_extract("value", PAT, 1).alias("ip"),
    F.to_timestamp(F.regexp_extract("value", PAT, 2), "dd/MMM/yyyy:HH:mm:ss Z").alias("ts"),
    F.regexp_extract("value", PAT, 3).alias("method"),
    F.regexp_extract("value", PAT, 4).alias("path"),
    F.regexp_extract("value", PAT, 5).cast("int").alias("status"),
    F.regexp_extract("value", PAT, 6).cast("long").alias("bytes"),
    F.regexp_extract("value", PAT, 7).alias("user_agent"),
    F.regexp_extract("value", PAT, 8).cast("int").alias("latency_ms"),
    "dt")
total = parsed.count()
bad = parsed.filter(F.col("ts").isNull()).count()
clean = parsed.filter(F.col("ts").isNotNull()).withColumn("hour", F.hour("ts"))
curated = os.path.join(HERE, "curated", "access")
clean.repartition("dt").write.mode("overwrite").partitionBy("dt").parquet(curated)
raw_mb = sum(os.path.getsize(os.path.join(r, f)) for r, _, fs in os.walk(os.path.join(HERE, "raw")) for f in fs) / 1e6
cur_mb = sum(os.path.getsize(os.path.join(r, f)) for r, _, fs in os.walk(curated) for f in fs if f.endswith(".parquet")) / 1e6
log(f"ETL  parsed {total:,} lines ({bad} malformed) -> Parquet partitioned by dt in {time.time() - t0:.1f} s")
log(f"     raw gzip text {raw_mb:.1f} MB  ->  curated Parquet {cur_mb:.1f} MB")

spark.read.parquet(curated).createOrReplaceTempView("access")
def q(title, sql, fname=None, show=40):
    t = time.time(); df = spark.sql(sql); pdf = df.toPandas()
    log(f"\n-- {title}  ({time.time() - t:.2f} s)")
    log(pdf.head(show).to_string(index=False))
    if fname: pdf.to_csv(os.path.join(OUTD, fname), index=False)
    return pdf

# ---------------------------------------------------------------- analyses
q("Status-code distribution", """
SELECT status, COUNT(*) AS requests, ROUND(100 * COUNT(*) / SUM(COUNT(*)) OVER (), 2) AS pct
FROM access GROUP BY status ORDER BY requests DESC""", "status_dist.csv")

q("Server errors (5xx) by endpoint", """
SELECT path, status, COUNT(*) AS errors
FROM access WHERE status >= 500 GROUP BY path, status ORDER BY errors DESC LIMIT 10""", "server_errors.csv")

q("Most frequent errors (status >= 400) by endpoint", """
SELECT path, status, COUNT(*) AS errors
FROM access WHERE status >= 400 GROUP BY path, status ORDER BY errors DESC LIMIT 10""", "top_errors.csv")

daily = q("Daily traffic and error rate", """
SELECT dt, date_format(MIN(ts), 'EEE') AS day, COUNT(*) AS requests,
       SUM(CASE WHEN status >= 500 THEN 1 ELSE 0 END) AS server_errors,
       ROUND(100 * AVG(CASE WHEN status >= 400 THEN 1.0 ELSE 0 END), 2) AS error_rate_pct
FROM access GROUP BY dt ORDER BY dt""", "daily.csv")

hourly = q("Requests per hour of day (avg over 7 days) - peak usage", """
SELECT hour, ROUND(COUNT(*) / 7.0) AS avg_requests FROM access GROUP BY hour ORDER BY hour""",
  "hourly.csv", show=24)

q("Top request paths", """
SELECT method, path, COUNT(*) AS requests,
       ROUND(percentile_approx(latency_ms, 0.5)) AS p50_ms, ROUND(percentile_approx(latency_ms, 0.95)) AS p95_ms
FROM access GROUP BY method, path ORDER BY requests DESC""", "paths.csv")

outage = q("Incident: 5xx per 5-minute bucket on 2026-11-19, 13:00-16:00", """
SELECT date_format(window(ts, '5 minutes').start, 'HH:mm') AS bucket,
       SUM(CASE WHEN path = '/api/payment' AND status >= 500 THEN 1 ELSE 0 END) AS payment_5xx,
       COUNT(*) AS all_requests
FROM access WHERE dt = '2026-11-19' AND hour BETWEEN 13 AND 15
GROUP BY window(ts, '5 minutes') ORDER BY bucket""", "outage.csv", show=36)

q("Suspicious clients: /24 subnets with most 404s", """
SELECT substring_index(ip, '.', 3) || '.0/24' AS subnet, user_agent,
       COUNT(DISTINCT ip) AS ips, COUNT(*) AS not_found,
       date_format(MIN(ts), 'yyyy-MM-dd HH:mm') AS first_seen, date_format(MAX(ts), 'HH:mm') AS last_seen
FROM access WHERE status = 404 GROUP BY 1, 2 ORDER BY not_found DESC LIMIT 5""", "bots.csv")

lat = q("/api/search latency by hour (slow at dinner peak)", """
SELECT hour, ROUND(percentile_approx(latency_ms, 0.95)) AS p95_ms
FROM access WHERE path = '/api/search' GROUP BY hour ORDER BY hour""", "search_latency.csv", show=24)

q("Client mix", """
SELECT CASE WHEN user_agent LIKE 'FoodApp%' THEN 'Mobile app'
            WHEN user_agent LIKE 'python%' THEN 'Bot/script' ELSE 'Web browser' END AS client,
       COUNT(*) AS requests, ROUND(100 * COUNT(*) / SUM(COUNT(*)) OVER (), 1) AS pct
FROM access GROUP BY 1 ORDER BY requests DESC""", "clients.csv")

# partition pruning: Athena bills per byte scanned, so partitioning cuts cost
t = time.time(); n1 = spark.sql("SELECT COUNT(*) FROM access WHERE dt = '2026-11-19' AND status >= 500").first()[0]
log(f"\nPartition pruning: one-day query read 1 of 7 dt= partitions ({n1} rows matched, {time.time() - t:.2f} s)")
spark.stop()
LOG.close()
