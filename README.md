# CI51 Big Data Systems - Learning Activity Components

**Nikita Ravindra (1MS24CI079)**
Department of Computer Science and Engineering (AI & ML), Ramaiah Institute of Technology

Five hands-on Big Data activities, each with its code, outputs and screenshots. **All data is synthetic**: every
dataset is produced by a generator script with a fixed random seed, so re-running gives the same numbers as the
outputs in this repository.

## Activities

| # | Technology | Problem statement | Folder |
|---|------------|-------------------|--------|
| 1 | Apache Hive - data warehousing and SQL analytics on large data | A supermarket wants to analyze sales data to identify best selling products, peak sales hours, branch-wise revenue, and monthly trends. | [activity1-hive](activity1-hive/) |
| 2 | Apache Kafka - distributed event streaming (producers, topics, partitions, consumer groups) | A smart city uses traffic sensors to detect road congestion and alert traffic operators. | [activity2-kafka](activity2-kafka/) |
| 3 | Apache Flink - stateful stream processing, event time, watermarks and windows | A hospital monitors patient vital signs and needs to flag potentially abnormal readings in real time. | [activity3-flink](activity3-flink/) |
| 4 | MongoDB - document-oriented NoSQL database | An e-commerce company needs a flexible database to manage product details, prices, ratings, and stock availability. | [activity4-mongodb](activity4-mongodb/) |
| 5 | Big Data Analytics - cloud data lake, Spark ETL, serverless SQL, visualization | An online service provider wants to analyze server logs to identify frequent errors, request patterns, and peak usage. | [activity5-log-analytics](activity5-log-analytics/) |

## Repository layout

```
ci51-bigdata-assignment/
  README.md
  requirements.txt
  .gitignore
  activity1-hive/            generate_sales.py  sales_analysis.hql  run_hql.py
    outputs/                 hive_results_beeline.txt (Apache Hive 4.0.0), hive_results.txt (Spark SQL), charts
    screenshots/
  activity2-kafka/           kafka_io.py  traffic_producer.py  congestion_consumer.py  alert_monitor.py
    outputs/                 producer.txt  consumer.txt  alerts.txt  kafka_describe.txt (real broker), chart
    screenshots/
  activity3-flink/           generate_vitals.py  vitals_monitor.py
    outputs/  screenshots/
  activity4-mongodb/         catalog_mongodb.py
    outputs/  screenshots/
  activity5-log-analytics/   generate_logs.py  log_analytics.py
    outputs/                 analysis_results.txt, CSV tables, charts
    screenshots/
  charts/                    make_charts.py   (redraws the report charts from the outputs)
```

Generated data (`data/`, `raw/`, `curated/`, `warehouse/`, `metastore_db/`, `sim_broker/` ...) is not committed;
each activity's generator script recreates it.

## Setup (macOS, Apple Silicon)

This was developed and run on macOS (arm64) with Python 3.11.

### Tools

```bash
brew install openjdk@17 kafka postgresql@16
```

* **Java:** the Spark and Flink code needs JDK 17. Note that `/usr/libexec/java_home -v 17` can pick a different
  JDK if several are installed, so point at Homebrew's directly:
  ```bash
  export JAVA_HOME=/opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home
  export PATH="$JAVA_HOME/bin:$PATH"
  ```
* **Docker:** [OrbStack](https://orbstack.dev) (or any Docker) provides **Apache Hive 4.0.0** (`apache/hive:4.0.0`)
  and **MongoDB 7.0** (`mongo:7.0`). Start OrbStack first (`orbctl start` or open the app); `docker info` should work.
* **Services:**
  ```bash
  brew services start kafka
  brew services start postgresql@16
  ```
  If `brew services` fails (for example `~/Library/LaunchAgents` is not writable), start them in the foreground
  or with `nohup` instead:
  ```bash
  nohup /opt/homebrew/opt/kafka/bin/kafka-server-start /opt/homebrew/etc/kafka/server.properties > kafka.log 2>&1 &
  /opt/homebrew/opt/postgresql@16/bin/pg_ctl -D /opt/homebrew/var/postgresql@16 start
  ```

### Python environment

```bash
python3.11 -m venv .venv && source .venv/bin/activate
pip install "setuptools<70" wheel
pip install --no-build-isolation -r requirements.txt
```

The two-step install is needed for PyFlink: `apache-flink` pulls in a source package whose `setup.py` imports
`pkg_resources`, which fails with *"No module named 'pkg_resources'"* inside pip's isolated build environment. Pinning
`setuptools<70` and using `--no-build-isolation` fixes it.

PyFlink also needs its embedded Python interpreter (PEMJA, `python.execution-mode = thread`) to see the virtual
environment. Without this, the Flink job fails with `No module named 'pemja'`:

```bash
export PYTHONPATH=$(python -c "import site; print(site.getsitepackages()[0])")
```

### Kafka topics (Activity 2)

```bash
kafka-topics --create --topic traffic-events --partitions 3 --replication-factor 1 --bootstrap-server localhost:9092
kafka-topics --create --topic traffic-alerts --partitions 3 --replication-factor 1 --bootstrap-server localhost:9092
```

## Running the activities

Run the commands from the repository root unless a step says otherwise.

### Activity 1 - Apache Hive 4.0.0 (HiveServer2 + Beeline in Docker)

```bash
cd activity1-hive && python generate_sales.py && cd ..

# the generated CSVs are bind-mounted into the container at /opt/data
docker run -d --name hive4 -p 10000:10000 -e SERVICE_NAME=hiveserver2 \
  -v "$PWD/activity1-hive/data":/opt/data apache/hive:4.0.0

# wait until HiveServer2 accepts connections
until docker exec hive4 beeline -u jdbc:hive2://localhost:10000/ -e "select 1;" >/dev/null 2>&1; do sleep 5; done

# run the HiveQL script unchanged
docker exec -i hive4 beeline -u jdbc:hive2://localhost:10000/ \
  --hivevar DATA_DIR=file:///opt/data -f /dev/stdin < activity1-hive/sales_analysis.hql
```

Optional alternative without Docker (Spark SQL with Hive support and an embedded metastore; writes
`outputs/hive_results.txt`):

```bash
cd activity1-hive && python run_hql.py
```

### Activity 2 - Apache Kafka (real broker)

Open three terminals in `activity2-kafka/` (with the virtual environment active):

```bash
python traffic_producer.py          # terminal 1
python congestion_consumer.py       # terminal 2
python alert_monitor.py             # terminal 3
kafka-consumer-groups --describe --group congestion-detector --bootstrap-server localhost:9092
```

The consumers stop after 10 s without new records. With no broker, add `--sim` to all three scripts to use a
file-backed log (`sim_broker/`) with the same topic/partition/offset/consumer-group semantics.

### Activity 3 - Apache Flink (PyFlink)

```bash
cd activity3-flink && mkdir -p outputs
export PYTHONPATH=$(python -c "import site; print(site.getsitepackages()[0])")
python generate_vitals.py
python vitals_monitor.py
```

### Activity 4 - MongoDB

```bash
docker run -d --name mongo7 -p 27017:27017 mongo:7.0
cd activity4-mongodb && python catalog_mongodb.py
```

PostgreSQL (for the relational comparison) must be running. The script connects as your macOS user
(`os.getlogin()`), which is the superuser of a Homebrew PostgreSQL install; change that one `psycopg2.connect(...)`
line if your setup differs. The `postgres` database must exist (`createdb postgres 2>/dev/null`).

### Activity 5 - Server-log analytics

```bash
cd activity5-log-analytics
python generate_logs.py
python log_analytics.py
```

### Charts

`charts/make_charts.py` redraws the report charts from the outputs. The Activity 2 and Activity 3 charts read
generated data, so create it first:

```bash
python activity3-flink/generate_vitals.py            # data/vitals.csv
(cd activity2-kafka && python traffic_producer.py --sim)   # sim_broker/ event log
python charts/make_charts.py
```

### Clean up

```bash
docker rm -f hive4 mongo7
```
