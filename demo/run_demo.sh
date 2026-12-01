#!/usr/bin/env bash
# The live demo:   bash demo/run_demo.sh        (run setup_demo.sh first)
# Optional: start at a later activity, e.g.  bash demo/run_demo.sh 3
source "$(dirname "$0")/common.sh"
cd "$REPO" || exit 1
activate_venv || { echo "Run demo/setup_demo.sh first."; exit 1; }
START=${1:-1}

# ------------------------------------------------------------------ 1 HIVE
if [ "$START" -le 1 ]; then
banner "Activity 1 - Supermarket Sales Analysis on Apache Hive 4.0.0"
echo "Tables: external sales_raw (CSV), managed ORC table 'sales' PARTITIONED BY sale_month."; echo
run beeline -e "USE supermarket; SHOW TABLES; SHOW PARTITIONS sales;"
pause "run the analysis queries (Q2 top products, Q4 branch revenue, Q8 inventory)"
beeline -f /dev/stdin <<'SQL'
USE supermarket;
-- Q2. Top 10 best-selling products
SELECT product_name, category, SUM(quantity) AS units_sold, ROUND(SUM(revenue),0) AS revenue
FROM sales GROUP BY product_name, category ORDER BY units_sold DESC LIMIT 10;
-- Q4. Branch-wise revenue and share
SELECT branch, ROUND(SUM(revenue),0) AS revenue, COUNT(DISTINCT txn_id) AS transactions,
       ROUND(100*SUM(revenue)/SUM(SUM(revenue)) OVER (),1) AS share_pct
FROM sales GROUP BY branch ORDER BY revenue DESC;
SQL
pause "run Q8 (inventory recommendations)"
sed -n '/-- Q8\./,$p' activity1-hive/sales_analysis.hql | (echo "USE supermarket;"; cat) | beeline -f /dev/stdin
echo; echo "${B}Tip:${N} to type your own queries:  docker exec -it hive4 beeline -u jdbc:hive2://localhost:10000/   then  USE supermarket;"
pause "go to Activity 2 (Kafka)"
fi

# ------------------------------------------------------------------ 2 KAFKA
if [ "$START" -le 2 ]; then
banner "Activity 2 - Real-time Traffic Congestion Alerts on Apache Kafka"
run kafka-topics --describe --topic traffic-events --bootstrap-server $BS
pause "start live streaming (opens the consumer + alert monitor windows, then the producer)"
echo "Opening two new Terminal windows: the congestion consumer and the control-room alert monitor..."
ACT="printf '\\\\e[8;34;118t'; cd '$REPO/activity2-kafka'; source '$(find_venv)/bin/activate'; clear"
osascript -e "tell application \"Terminal\" to do script \"$ACT; echo '=== CONGESTION DETECTOR (consumer group: congestion-detector) ==='; python congestion_consumer.py --live\"" >/dev/null
osascript -e "tell application \"Terminal\" to do script \"$ACT; echo 'Control room console - connecting...'; sleep 11; clear; python alert_monitor.py\"" >/dev/null
echo "Waiting for both consumers to join their groups..."; sleep 6
echo; echo "${B}Producer: 12 road sensors at 6 junctions, one reading every 30 s of traffic time (18:00-18:30),${N}"
echo "${B}streamed live at 0.5 s per reading. Watch the detector window: Silk Board slows at 18:08, Hebbal at 18:14.${N}"
(cd activity2-kafka && run python traffic_producer.py --delay 0.5)
echo; echo "${B}Watch the other two windows: CONGESTION / CLEARED alerts for Silk Board and Hebbal Flyover.${N}"
pause "show consumer-group offsets and lag"
run kafka-consumer-groups --describe --group congestion-detector --bootstrap-server $BS
pause "go to Activity 3 (Flink)"
fi

# ------------------------------------------------------------------ 3 FLINK
if [ "$START" -le 3 ]; then
banner "Activity 3 - Patient Vital-Sign Monitoring on Apache Flink"
echo "Event-time stream (watermark 5 s) -> SQL threshold flags -> stateful alerts (3 in a row) -> 1-minute windows."
echo "Demonstration thresholds only - not clinical diagnosis. Starting the Flink job (takes ~30 s)..."; echo
(cd activity3-flink && python vitals_monitor.py 2>&1 | grep -v -E "WARN|SLF4J|^\s*$")
pause "go to Activity 4 (MongoDB)"
fi

# ------------------------------------------------------------------ 4 MONGODB
if [ "$START" -le 4 ]; then
banner "Activity 4 - E-commerce Product Catalog on MongoDB 7.0"
(cd activity4-mongodb && python catalog_mongodb.py | cut -c1-200)
pause "open the live mongosh shell (type 'exit' to come back)"
echo "Try:  db.products.findOne({category:\"Fashion\"})"
echo "      db.products.find({category:\"Electronics\", price:{\$lte:5000}}).explain(\"executionStats\").executionStats"
docker exec -it mongo7 mongosh shopkart --quiet
pause "go to Activity 5 (log analytics)"
fi

# ------------------------------------------------------------------ 5 LOGS
if [ "$START" -le 5 ]; then
banner "Activity 5 - Server-Log Analytics (local simulation of S3 + Glue + Athena)"
(cd activity5-log-analytics && python log_analytics.py 2>&1 | grep -v -E "WARN|SLF4J")
echo; run ls activity5-log-analytics/curated/access
echo; echo "Charts and the cloud cost estimate are in the report (Section 9) and in activity5-log-analytics/outputs/."
fi

banner "Demo complete - all 5 activities"
echo "Stop everything afterwards with:  bash demo/stop_demo.sh"
