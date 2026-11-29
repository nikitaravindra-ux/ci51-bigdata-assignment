"""Draw the report charts from each activity's outputs (static PNGs for the Word report)."""
import csv, glob, json, os, re
from collections import defaultdict
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd

BASE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))   # repo root (this file lives in charts/)
BLUE, ORANGE, AQUA, GRAY = "#257de0", "#f47230", "#00b894", "#9c9c9c"
CRIT, INK, INK2 = "#dc3c3d", "#191919", "#666666"
plt.rcParams.update({"font.family": "DejaVu Sans", "font.size": 10, "axes.edgecolor": "#cccccc",
                     "axes.labelcolor": INK2, "xtick.color": INK2, "ytick.color": INK2,
                     "axes.spines.top": False, "axes.spines.right": False, "axes.grid": True,
                     "grid.color": "#eeeeee", "grid.linewidth": 0.8, "axes.axisbelow": True,
                     "axes.titlesize": 11, "axes.titleweight": "bold", "axes.titlecolor": INK,
                     "axes.titlelocation": "left", "savefig.dpi": 200, "savefig.bbox": "tight"})

def save(fig, path):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    fig.savefig(path, facecolor="white"); plt.close(fig); print("wrote", os.path.relpath(path, BASE))

def table_block(text, title):
    """Parse one +---+ table printed by run_hql.py under '-- <title>'."""
    rows = []
    for l in text.split(title, 1)[1].splitlines()[1:]:
        if l.startswith("|"): rows.append(l)
        elif not l.startswith("+"): break
    hdr = [c.strip() for c in rows[0].strip("|").split("|")]
    return pd.DataFrame([[c.strip() for c in r.strip("|").split("|")] for r in rows[1:]], columns=hdr)

# ---------------------------------------------------------------- Activity 1
a1 = open(f"{BASE}/activity1-hive/outputs/hive_results.txt").read()
hours = table_block(a1, "Q3. Peak sales hours").astype(float)
fig, ax = plt.subplots(figsize=(7.2, 3.2))
top = hours["transactions"].nlargest(3).index
ax.bar(hours["sale_hour"], hours["transactions"], width=0.7,
       color=[BLUE if i in top else "#9dc8f7" for i in hours.index])
for i in top:
    ax.text(hours["sale_hour"][i], hours["transactions"][i] + 120, f"{int(hours['transactions'][i]):,}",
            ha="center", fontsize=8, color=INK)
ax.set_xticks(hours["sale_hour"]); ax.set_xticklabels([f"{int(h)}" for h in hours["sale_hour"]])
ax.set_xlabel("Hour of day"); ax.set_ylabel("Transactions (2025)")
ax.set_title("Transactions by hour - evening peak 17:00-20:00 (top 3 hours highlighted)")
save(fig, f"{BASE}/activity1-hive/outputs/peak_hours.png")

months = table_block(a1, "Q5. Monthly revenue trend")
fig, ax = plt.subplots(figsize=(7.2, 3.0))
rev = months["revenue"].astype(float) / 1e5
ax.plot(months["sale_month"].str[5:], rev, color=BLUE, lw=2, marker="o", ms=5)
for m, dx, ha in (("10", -6, "right"), ("11", 6, "left")):
    i = list(months["sale_month"].str[5:]).index(m)
    ax.annotate(f"Rs {rev[i]:.1f} L", (i, rev[i]), textcoords="offset points", xytext=(dx, 8),
                ha=ha, fontsize=8, color=INK)
ax.set_xticks(range(12)); ax.set_xticklabels(["Jan","Feb","Mar","Apr","May","Jun","Jul","Aug","Sep","Oct","Nov","Dec"])
ax.set_ylabel("Revenue (Rs lakh)"); ax.set_ylim(0, rev.max() * 1.18)
ax.set_title("Monthly revenue, all branches - festive Oct-Nov peak")
save(fig, f"{BASE}/activity1-hive/outputs/monthly_revenue.png")

# ---------------------------------------------------------------- Activity 2
speeds = defaultdict(lambda: defaultdict(list))
for f in glob.glob(f"{BASE}/activity2-kafka/sim_broker/traffic-events-*.log"):
    for line in open(f):
        e = json.loads(line)["value"]
        speeds[e["junction"]][e["ts"][11:16]].append(e["avg_speed_kmph"])
times = sorted(next(iter(speeds.values())))
fig, ax = plt.subplots(figsize=(7.2, 3.2))
others = [j for j in speeds if j not in ("Silk Board", "Hebbal Flyover")]
oth = [sum(sum(speeds[j][t]) / len(speeds[j][t]) for j in others) / len(others) for t in times]
x = range(len(times))
ax.plot(x, oth, color=GRAY, lw=2, label="Other 4 junctions (avg)")
for j, c in (("Silk Board", BLUE), ("Hebbal Flyover", ORANGE)):
    ys = [sum(speeds[j][t]) / len(speeds[j][t]) for t in times]
    ax.plot(x, ys, color=c, lw=2, label=j)
ax.axhline(15, color=CRIT, lw=1.2, ls="--"); ax.text(len(times) - 1, 16, "15 km/h congestion threshold",
                                                    ha="right", fontsize=8, color=INK)
ax.set_xticks(list(x)[::5]); ax.set_xticklabels(times[::5])
ax.set_xlabel("Time (27 Nov 2026)"); ax.set_ylabel("Avg speed (km/h)"); ax.set_ylim(0, 50)
ax.legend(frameon=False, fontsize=8, loc="upper left", ncol=3)
ax.set_title("Sensor speed per junction (per-minute average of the 'traffic-events' stream)")
save(fig, f"{BASE}/activity2-kafka/outputs/junction_speeds.png")

# ---------------------------------------------------------------- Activity 3
v = pd.read_csv(f"{BASE}/activity3-flink/data/vitals.csv", header=None,
                names=["pid", "ts", "hr", "spo2", "sbp", "temp", "rr"], parse_dates=["ts"])
fig, axes = plt.subplots(1, 2, figsize=(7.4, 2.9))
for ax, pid, col, thr, lab, above in ((axes[0], "P03", "hr", 120, "Heart rate (bpm)", True),
                                      (axes[1], "P05", "spo2", 92, "SpO2 (%)", False)):
    d = v[v.pid == pid]
    ax.plot(d.ts.dt.strftime("%H:%M:%S"), d[col], color=BLUE, lw=1.5)
    ax.axhline(thr, color=CRIT, lw=1.2, ls="--")
    ax.text(len(d) - 1, thr + (2 if above else -3.2), f"threshold {thr}", ha="right", fontsize=8, color=INK)
    ax.set_xticks(range(0, len(d), 24)); ax.set_xticklabels([d.ts.dt.strftime("%H:%M").iloc[i] for i in range(0, len(d), 24)])
    ax.set_ylabel(lab); ax.set_title(f"Patient {pid} - {lab.split(' (')[0]}")
fig.tight_layout()
save(fig, f"{BASE}/activity3-flink/outputs/vitals_episodes.png")

# ---------------------------------------------------------------- Activity 5
o5 = f"{BASE}/activity5-log-analytics/outputs"
h = pd.read_csv(f"{o5}/hourly.csv")
fig, ax = plt.subplots(figsize=(7.2, 3.1))
peaks = h["avg_requests"].nlargest(4).index
ax.bar(h["hour"], h["avg_requests"], width=0.7, color=[BLUE if i in peaks else "#9dc8f7" for i in h.index])
for i in peaks:
    ax.text(h["hour"][i], h["avg_requests"][i] + 150, f"{int(h['avg_requests'][i]):,}", ha="center", fontsize=8)
ax.set_xticks(h["hour"]); ax.set_xlabel("Hour of day"); ax.set_ylabel("Avg requests / hour")
ax.set_title("Request volume by hour (7-day average) - lunch and dinner peaks")
save(fig, f"{o5}/hourly_traffic.png")

o = pd.read_csv(f"{o5}/outage.csv")
fig, ax = plt.subplots(figsize=(7.2, 2.9))
ax.bar(range(len(o)), o["payment_5xx"], width=0.7, color=[CRIT if v > 5 else GRAY for v in o["payment_5xx"]])
ax.set_xticks(range(0, len(o), 6)); ax.set_xticklabels(o["bucket"][::6])
ax.set_xlabel("5-minute bucket, 19 Nov 2026"); ax.set_ylabel("/api/payment 5xx errors")
ax.text(15, o["payment_5xx"].max() + 1, "payment-gateway outage 14:00-14:45", ha="center", fontsize=8)
ax.set_ylim(0, o["payment_5xx"].max() + 5)
ax.set_title("Incident detection - 5xx errors on /api/payment")
save(fig, f"{o5}/payment_outage.png")

s = pd.read_csv(f"{o5}/search_latency.csv")
fig, ax = plt.subplots(figsize=(7.2, 2.8))
ax.plot(s["hour"], s["p95_ms"], color=BLUE, lw=2, marker="o", ms=4)
ax.axvspan(18.5, 21.5, color="#f2a600", alpha=0.12, lw=0)
ax.text(20, s["p95_ms"].max() * 1.04, "dinner peak", ha="center", fontsize=8)
ax.set_xticks(s["hour"]); ax.set_ylim(0, s["p95_ms"].max() * 1.15)
ax.set_xlabel("Hour of day"); ax.set_ylabel("p95 latency (ms)")
ax.set_title("/api/search 95th-percentile latency by hour")
save(fig, f"{o5}/search_latency.png")
