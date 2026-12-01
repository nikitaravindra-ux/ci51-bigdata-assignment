"""Task 1 - Simulate road sensors and publish readings to the Kafka topic 'traffic-events'.

Each of 12 sensors (2 per junction) sends a reading every simulated 30 s:
vehicle_count, avg_speed_kmph and occupancy_pct (share of time the lane is occupied).
Congestion episodes are injected at Silk Board and Hebbal during the evening peak.

Usage: python traffic_producer.py [--sim] [--minutes 30] [--delay 0.5]
  --delay S : wait S seconds between 30-s readings, so the stream plays out in real time for a live demo
"""
import argparse, random, time
from datetime import datetime, timedelta
from kafka_io import producer

JUNCTIONS = ["Silk Board", "Hebbal Flyover", "KR Puram", "Marathahalli",
             "Tin Factory", "Electronic City"]
SENSORS = [(f"S{j:02d}{lane}", name) for j, name in enumerate(JUNCTIONS, 1) for lane in "AB"]
# (junction, start minute, end minute) of injected congestion
INCIDENTS = [("Silk Board", 8, 20), ("Hebbal Flyover", 14, 24)]

ap = argparse.ArgumentParser()
ap.add_argument("--sim", action="store_true", help="use the file-backed simulated broker")
ap.add_argument("--minutes", type=int, default=30, help="simulated duration")
ap.add_argument("--delay", type=float, default=0.0, help="seconds to wait between readings (live demo)")
args = ap.parse_args()

random.seed(7)
prod = producer(args.sim)
t0 = datetime(2026, 11, 27, 18, 0, 0)
sent = 0
for step in range(args.minutes * 2):                     # one reading per 30 s
    ts = t0 + timedelta(seconds=30 * step)
    minute = step / 2
    for sensor_id, junction in SENSORS:
        jam = any(j == junction and a <= minute < b for j, a, b in INCIDENTS)
        if jam:
            speed = random.uniform(4, 13)
            occ = random.uniform(75, 95)
            count = random.randint(8, 18)                 # few vehicles pass when jammed
        else:
            speed = random.uniform(22, 48)
            occ = random.uniform(20, 55)
            count = random.randint(25, 60)
        event = {"sensor_id": sensor_id, "junction": junction,
                 "ts": ts.isoformat(), "vehicle_count": count,
                 "avg_speed_kmph": round(speed, 1), "occupancy_pct": round(occ, 1)}
        prod.send("traffic-events", key=junction, value=event)   # key=junction -> one partition per junction, ordered
        sent += 1
    if args.delay:
        prod.flush()                                      # push this time-step now
        print(f"[producer] {ts:%H:%M:%S} published {len(SENSORS)} readings (total {sent})", flush=True)
        time.sleep(args.delay)
    elif step % 10 == 0:
        print(f"[producer] {ts:%H:%M:%S} published {len(SENSORS)} readings (total {sent})")
prod.flush()
prod.close()
print(f"[producer] done - {sent} events published to topic 'traffic-events'")
