"""Task 1 - Simulate bedside-monitor streams for 6 ward patients.

One reading every 5 s per patient for 10 minutes (720 events), written as a CSV
event log that Flink replays as an event-time stream. Episodes are injected:
  P03 tachycardia (HR 125-145) from 02:00-05:00
  P05 oxygen desaturation (SpO2 85-90) from 04:00-07:00
  P02 fever (38.6-39.4 C) from 06:00-10:00
  P06 one isolated noisy HR spike at 03:00 (should NOT become a sustained alert)
"""
import csv, os, random
from datetime import datetime, timedelta

random.seed(3)
HERE = os.path.dirname(os.path.abspath(__file__))
os.makedirs(os.path.join(HERE, "data"), exist_ok=True)
start = datetime(2026, 11, 27, 9, 0, 0)
rows = []
for i in range(120):                                   # 120 x 5 s = 10 min
    ts = start + timedelta(seconds=5 * i)
    m = i * 5 / 60                                     # minutes since start
    for p in ["P01", "P02", "P03", "P04", "P05", "P06"]:
        hr = random.gauss(80, 6); spo2 = random.gauss(97, 1)
        sbp = random.gauss(122, 8); temp = random.gauss(36.9, 0.2); rr = random.gauss(16, 2)
        if p == "P03" and 2 <= m < 5: hr = random.uniform(125, 145); rr = random.uniform(22, 28)
        if p == "P05" and 4 <= m < 7: spo2 = random.uniform(85, 90)
        if p == "P02" and 6 <= m < 10: temp = random.uniform(38.6, 39.4); hr = random.gauss(98, 4)
        if p == "P06" and i == 36: hr = 131                # single spike (sensor noise)
        rows.append([p, ts.strftime("%Y-%m-%d %H:%M:%S"), round(hr), round(min(spo2, 100), 1),
                     round(sbp), round(temp, 1), round(rr)])

with open(os.path.join(HERE, "data", "vitals.csv"), "w", newline="") as f:
    csv.writer(f).writerows(rows)
print(f"Wrote {len(rows)} readings for 6 patients to data/vitals.csv")
