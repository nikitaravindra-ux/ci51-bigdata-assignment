# Activity 2: Real-time Traffic Congestion Alerts using Apache Kafka

**Topic:** Apache Kafka - distributed event streaming (producers, topics, partitions, consumer groups)

## Problem statement

A smart city uses traffic sensors to detect road congestion and alert traffic operators. Implementation tasks: (1) Simulate traffic data and publish it to Kafka. (2) Develop a consumer to process events. (3) Detect congestion and generate alerts. Expected outcome: build a Kafka producer-consumer prototype for real-time traffic monitoring.

## Files

| File | What it does |
|------|--------------|
| `kafka_io.py` | Connection layer. By default it uses a real broker through `kafka-python` (`localhost:9092`, override with `KAFKA_BOOTSTRAP`). With `--sim` it uses a file-backed partitioned log (`sim_broker/`) that mimics topics, partitions, offsets and consumer groups, for machines without a broker. |
| `traffic_producer.py` | Simulates 30 minutes (18:00-18:30) of sensor readings every 30 s from 12 sensors (vehicle count, average speed, lane occupancy) with two injected jams, and publishes them to the `traffic-events` topic keyed by junction. |
| `congestion_consumer.py` | Consumer group `congestion-detector`. Keeps a sliding window of the last 3 readings per sensor and flags congestion when average speed < 15 km/h **and** occupancy > 70 %. Publishes one `CONGESTION` and one `CLEARED` message per junction to `traffic-alerts`. |
| `alert_monitor.py` | A separate consumer group (`operator-dashboard`) that reads `traffic-alerts` and prints the control-room view. |

## How to run

Prerequisites: a broker on `localhost:9092` and the two 3-partition topics (see the root README):

```bash
brew services start kafka
kafka-topics --create --topic traffic-events --partitions 3 --replication-factor 1 --bootstrap-server localhost:9092
kafka-topics --create --topic traffic-alerts --partitions 3 --replication-factor 1 --bootstrap-server localhost:9092
```

Then, from this folder with the virtual environment active, in three terminals:

```bash
python traffic_producer.py          # terminal 1
python congestion_consumer.py       # terminal 2
python alert_monitor.py             # terminal 3
kafka-consumer-groups --describe --group congestion-detector --bootstrap-server localhost:9092
```

**Live demo:** add `--delay 0.5` to `traffic_producer.py` to stream one reading every 0.5 s, and `--live` to `congestion_consumer.py` to print a coloured status line per time-step (see `demo/`).

The consumers exit after 10 s without new records. No broker? Add `--sim` to all three scripts.

## Key results

Real-broker run (Apache Kafka 4.4.0, KRaft, single broker) - see `outputs/`:

* The producer published **720 events** (12 sensors x 60 readings) and the consumer processed all 720.
* **4 alerts**, one `CONGESTION` and one `CLEARED` for each injected jam; the other four junctions raised none:

  | Junction | Congestion alert | Cleared |
  |----------|------------------|---------|
  | Silk Board | 18:09:00 (9.7 km/h, 85.6 % occupancy) | 18:20:00 (13.0 km/h) |
  | Hebbal Flyover | 18:15:00 (9.4 km/h, 87.5 % occupancy) | 18:24:00 (14.9 km/h) |

* **Partitioning:** keying by junction spreads the six junctions unevenly over the three partitions: partition 0 received 0
  events, partition 1 received 240 and partition 2 received 480. Each junction's events stay in order in one partition,
  which the windowed detector relies on.
* `kafka-consumer-groups --describe` shows the `congestion-detector` group at the log-end offset on every partition
  (lag 0): current offsets 0 / 240 / 480.

Files: `producer.txt`, `consumer.txt`, `alerts.txt`, `kafka_describe.txt` (topic and consumer-group description) and the
chart `junction_speeds.png`. The order in which the consumer prints the two jams can vary between runs (it reads several
partitions).

## Screenshots

**Producer, congestion consumer and alert monitor running against the Kafka broker**

![Producer, consumer and alert monitor](screenshots/a2_pipeline.png)

**`kafka-topics --describe` and `kafka-consumer-groups --describe`**

![Topic and consumer-group description](screenshots/a2_groups.png)
