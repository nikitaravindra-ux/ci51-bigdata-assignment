"""Thin I/O layer so the same producer/consumer code runs on
  (a) a real Apache Kafka broker (default, uses kafka-python), or
  (b) --sim : a tiny file-backed partitioned log that mimics Kafka's
      topic/partition/offset/consumer-group model, for machines without a broker.
"""
import json, os, time, zlib
from collections import namedtuple

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")
PARTITIONS = 3
SIM_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "sim_broker")
Record = namedtuple("Record", "topic partition offset key value timestamp")


# ------------------------------------------------------------------ real Kafka
def _real_producer():
    from kafka import KafkaProducer
    return KafkaProducer(
        bootstrap_servers=BOOTSTRAP,
        key_serializer=lambda k: k.encode(),
        value_serializer=lambda v: json.dumps(v).encode(),
        acks="all", linger_ms=5)


def _real_consumer(topic, group):
    from kafka import KafkaConsumer
    return KafkaConsumer(
        topic, bootstrap_servers=BOOTSTRAP, group_id=group,
        auto_offset_reset="earliest", enable_auto_commit=True,
        key_deserializer=lambda k: k.decode() if k else None,
        value_deserializer=lambda v: json.loads(v.decode()),
        consumer_timeout_ms=10000)


# ------------------------------------------------------------- simulated Kafka
class SimProducer:
    """Appends JSON records to <topic>-<partition>.log; partition = crc32(key) % N."""
    def send(self, topic, key, value):
        p = zlib.crc32(key.encode()) % PARTITIONS
        os.makedirs(SIM_DIR, exist_ok=True)
        with open(os.path.join(SIM_DIR, f"{topic}-{p}.log"), "a") as f:
            f.write(json.dumps({"key": key, "value": value, "ts": int(time.time() * 1000)}) + "\n")

    def flush(self): pass
    def close(self): pass


class SimConsumer:
    """Reads every partition of a topic from the group's committed offset onward,
    committing offsets to <group>.offsets after each record (like auto-commit)."""
    def __init__(self, topic, group, idle_timeout=3.0):
        self.topic, self.idle = topic, idle_timeout
        self.off_file = os.path.join(SIM_DIR, f"{group}.offsets.json")
        self.offsets = json.load(open(self.off_file)) if os.path.exists(self.off_file) else {}

    def __iter__(self):
        last_data = time.time()
        while time.time() - last_data < self.idle:
            got = False
            for p in range(PARTITIONS):
                path = os.path.join(SIM_DIR, f"{self.topic}-{p}.log")
                if not os.path.exists(path):
                    continue
                lines = open(path).read().splitlines()
                k = f"{self.topic}-{p}"
                start = self.offsets.get(k, 0)
                for off in range(start, len(lines)):
                    r = json.loads(lines[off])
                    self.offsets[k] = off + 1
                    got = True
                    yield Record(self.topic, p, off, r["key"], r["value"], r["ts"])
                json.dump(self.offsets, open(self.off_file, "w"))
            if got:
                last_data = time.time()
            else:
                time.sleep(0.2)

    def close(self):
        json.dump(self.offsets, open(self.off_file, "w"))


def producer(sim=False):
    return SimProducer() if sim else _real_producer()


def consumer(topic, group, sim=False):
    return SimConsumer(topic, group) if sim else _real_consumer(topic, group)
