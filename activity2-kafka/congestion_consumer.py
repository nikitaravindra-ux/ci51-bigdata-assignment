"""Tasks 2 & 3 - Consume 'traffic-events', detect congestion and publish alerts.

Rule (per sensor, over a sliding window of the last 3 readings = 90 s):
  CONGESTION if avg speed < 15 km/h AND avg occupancy > 70 %.
An alert is raised once when a junction enters congestion (any of its sensors)
and a CLEARED message once it recovers, so operators are not spammed.
Alerts are published to the topic 'traffic-alerts'.

Usage: python congestion_consumer.py [--sim] [--live]
  --live : also print one status line per time-step with every junction's current speed
"""
import argparse, json, os
from collections import defaultdict, deque
from kafka_io import producer, consumer

WINDOW, SPEED_MAX, OCC_MIN = 3, 15.0, 70.0

ap = argparse.ArgumentParser()
ap.add_argument("--sim", action="store_true")
ap.add_argument("--live", action="store_true", help="print a live status line per time-step")
args = ap.parse_args()

cons = consumer("traffic-events", group="congestion-detector", sim=args.sim)
alert_prod = producer(args.sim)
windows = defaultdict(lambda: deque(maxlen=WINDOW))
jammed_sensors = defaultdict(set)          # junction -> sensors currently congested
per_partition = defaultdict(int)
stats = defaultdict(lambda: {"events": 0, "speed_sum": 0.0})
n = alerts = 0
JUNCTIONS = ["Silk Board", "Hebbal Flyover", "KR Puram", "Marathahalli", "Tin Factory", "Electronic City"]
last_speed = defaultdict(dict)             # junction -> {sensor: latest speed}
cur_ts = None

def print_status(ts):
    parts = []
    for j in JUNCTIONS:
        sp = last_speed[j]
        if not sp:
            continue
        v = sum(sp.values()) / len(sp)
        jam = bool(jammed_sensors[j])
        colour = "\033[41;97m" if jam else ("\033[33m" if v < 20 else "\033[32m")
        parts.append(f"{colour}{j.split()[0][:9]:<9}{v:5.1f}\033[0m")
    print(f"  {ts[11:]}  " + "  ".join(parts), flush=True)

for rec in cons:
    e = rec.value
    n += 1
    if args.live:
        if cur_ts and e["ts"] > cur_ts:
            print_status(cur_ts)
        cur_ts = max(cur_ts or e["ts"], e["ts"])
        last_speed[e["junction"]][e["sensor_id"]] = e["avg_speed_kmph"]
    per_partition[rec.partition] += 1
    s = stats[e["junction"]]; s["events"] += 1; s["speed_sum"] += e["avg_speed_kmph"]
    w = windows[e["sensor_id"]]
    w.append(e)
    if len(w) < WINDOW:
        continue
    avg_speed = sum(x["avg_speed_kmph"] for x in w) / WINDOW
    avg_occ = sum(x["occupancy_pct"] for x in w) / WINDOW
    junction = e["junction"]
    was_jammed = bool(jammed_sensors[junction])
    if avg_speed < SPEED_MAX and avg_occ > OCC_MIN:
        jammed_sensors[junction].add(e["sensor_id"])
    else:
        jammed_sensors[junction].discard(e["sensor_id"])
    now_jammed = bool(jammed_sensors[junction])
    if now_jammed != was_jammed:
        alert = {"type": "CONGESTION" if now_jammed else "CLEARED", "junction": junction,
                 "sensor_id": e["sensor_id"], "ts": e["ts"],
                 "avg_speed_kmph": round(avg_speed, 1), "avg_occupancy_pct": round(avg_occ, 1),
                 "source": f"partition {rec.partition} offset {rec.offset}"}
        alert_prod.send("traffic-alerts", key=junction, value=alert)
        alerts += 1
        icon = "ALERT " if now_jammed else "CLEAR "
        print(f"[consumer] {icon} {e['ts'][11:]}  {junction:<16} speed {avg_speed:5.1f} km/h  "
              f"occupancy {avg_occ:4.1f}%  ({alert['source']})", flush=True)

if args.live and cur_ts:
    print_status(cur_ts)
alert_prod.flush()
print(f"\n[consumer] processed {n} events, published {alerts} alerts")
print("[consumer] events per partition:", dict(sorted(per_partition.items())))
print("\nJunction summary:")
print(f"{'junction':<17}{'events':>7}{'avg speed':>11}")
for j, s in sorted(stats.items()):
    print(f"{j:<17}{s['events']:>7}{s['speed_sum'] / s['events']:>10.1f}")
cons.close()
