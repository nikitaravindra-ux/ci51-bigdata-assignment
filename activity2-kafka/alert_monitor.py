"""Traffic-operator console: reads the 'traffic-alerts' topic (separate consumer group).

Usage: python alert_monitor.py [--sim]
"""
import argparse
from kafka_io import consumer

ap = argparse.ArgumentParser()
ap.add_argument("--sim", action="store_true")
args = ap.parse_args()

print("=== Traffic Control Room - live alerts ===")
cons = consumer("traffic-alerts", group="operator-dashboard", sim=args.sim)
for rec in cons:
    a = rec.value
    tag = "!! CONGESTION" if a["type"] == "CONGESTION" else "   cleared   "
    print(f"{a['ts'][11:]}  {tag}  {a['junction']:<16} "
          f"speed {a['avg_speed_kmph']:>5} km/h  occ {a['avg_occupancy_pct']:>4}%")
cons.close()
