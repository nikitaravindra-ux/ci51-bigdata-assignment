#!/usr/bin/env bash
# Run ONCE, ~10 minutes before the demo:   bash demo/setup_demo.sh
# Starts Docker (OrbStack), Hive, MongoDB, Kafka and PostgreSQL, generates all datasets and loads the Hive tables.
source "$(dirname "$0")/common.sh"
cd "$REPO" || exit 1
STATUS=0

say "1/7 Python environment"
if activate_venv; then ok "using $(dirname "$(dirname "$(command -v python)")")"
else
  warn "no virtual environment found - creating $REPO/.venv (takes a few minutes, needs internet)"
  python3.11 -m venv .venv && source .venv/bin/activate && pip install -q "setuptools<70" wheel \
    && pip install -q --no-build-isolation -r requirements.txt && activate_venv && ok "created .venv" \
    || { fail "could not create the venv - check python3.11 is installed (brew install python@3.11)"; exit 1; }
fi
java -version 2>&1 | head -1 | grep -q '"17' && ok "Java 17" || { fail "JDK 17 not found at $JAVA_HOME (brew install openjdk@17)"; STATUS=1; }

say "2/7 Docker (OrbStack)"
if ! docker info >/dev/null 2>&1; then
  open -a OrbStack 2>/dev/null || orbctl start 2>/dev/null
  for i in $(seq 1 30); do docker info >/dev/null 2>&1 && break; sleep 2; done
fi
docker info >/dev/null 2>&1 && ok "Docker is running" || { fail "Docker is not running - open OrbStack and run this script again"; exit 1; }

say "3/7 Generating datasets"
(cd activity1-hive && python generate_sales.py) && ok "sales data"
(cd activity3-flink && mkdir -p outputs && python generate_vitals.py) && ok "patient vitals"
(cd activity5-log-analytics && python generate_logs.py | tail -1) && ok "server logs"

say "4/7 Apache Hive 4.0.0 (HiveServer2 in Docker)"
docker rm -f hive4 >/dev/null 2>&1
docker run -d --name hive4 -p 10000:10000 -e SERVICE_NAME=hiveserver2 \
  -v "$REPO/activity1-hive/data":/opt/data apache/hive:4.0.0 >/dev/null && ok "container hive4 started"
printf "  waiting for HiveServer2"
for i in $(seq 1 60); do
  docker exec hive4 beeline -u jdbc:hive2://localhost:10000/ -e "select 1;" >/dev/null 2>&1 && break; printf "."; sleep 5
done; echo
echo "  loading tables (sales_analysis.hql) ..."
if docker exec -i hive4 beeline -u jdbc:hive2://localhost:10000/ --hivevar DATA_DIR=file:///opt/data \
     -f /dev/stdin < activity1-hive/sales_analysis.hql > demo/hive_setup.log 2>&1; then ok "tables loaded (log: demo/hive_setup.log)"
else fail "Hive load failed - see demo/hive_setup.log"; STATUS=1; fi

say "5/7 MongoDB 7.0 (Docker) and PostgreSQL 16"
docker rm -f mongo7 >/dev/null 2>&1
docker run -d --name mongo7 -p 27017:27017 mongo:7.0 >/dev/null && ok "container mongo7 started"
if pg_isready -q -h 127.0.0.1 2>/dev/null; then ok "PostgreSQL already running"
else
  brew services start postgresql@16 >/dev/null 2>&1 || pg_ctl -D /opt/homebrew/var/postgresql@16 -l demo/postgres.log start >/dev/null 2>&1
  sleep 3; pg_isready -q -h 127.0.0.1 && ok "PostgreSQL started" || { fail "PostgreSQL not running"; STATUS=1; }
fi
createdb postgres 2>/dev/null; true

say "6/7 Apache Kafka (KRaft broker)"
if nc -z localhost 9092 2>/dev/null; then ok "broker already running on 9092"
else
  nohup kafka-server-start /opt/homebrew/etc/kafka/server.properties > demo/kafka.log 2>&1 &
  for i in $(seq 1 30); do nc -z localhost 9092 2>/dev/null && break; sleep 2; done
  nc -z localhost 9092 2>/dev/null && ok "broker started (log: demo/kafka.log)" || { fail "Kafka did not start - see demo/kafka.log"; STATUS=1; }
fi
for t in traffic-events traffic-alerts; do
  kafka-topics --create --if-not-exists --topic $t --partitions 3 --replication-factor 1 --bootstrap-server $BS >/dev/null 2>&1
done
kafka-topics --list --bootstrap-server $BS 2>/dev/null | grep -q traffic-alerts && ok "topics traffic-events, traffic-alerts ready"

say "7/7 Warm-up check"
python -c "import pyflink, pyspark, kafka, pymongo, psycopg2" 2>/dev/null && ok "all Python libraries import" || { fail "a Python library is missing (pip install -r requirements.txt)"; STATUS=1; }

echo
[ $STATUS -eq 0 ] && echo "${G}${B}Everything is ready. Start the demo with:  bash demo/run_demo.sh${N}" \
                  || echo "${R}${B}Some steps failed - fix the ✗ items above before the demo.${N}"
