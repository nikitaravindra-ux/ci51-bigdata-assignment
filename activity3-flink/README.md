# Activity 3: Patient Vital-Sign Monitoring using Apache Flink

**Topic:** Apache Flink - stateful stream processing, event time, watermarks and windows

## Problem statement

A hospital monitors patient vital signs and needs to flag potentially abnormal readings in real time. Implementation tasks: (1) Simulate patient data streams. (2) Detect readings outside demonstration thresholds. (3) Generate alerts and time-window summaries. Expected outcome: develop a real-time monitoring prototype demonstrating synthetic data and educational thresholds, not clinical diagnosis.

## Files

| File | What it does |
|------|--------------|
| `generate_vitals.py` | Task 1. Simulates bedside-monitor streams for 6 ward patients: one reading every 5 s for 10 minutes (720 events), written to `data/vitals.csv`. Injected episodes: P03 tachycardia, P05 oxygen desaturation, P02 fever, and one isolated noisy heart-rate spike for P06 that must *not* become a sustained alert. |
| `vitals_monitor.py` | Tasks 2 and 3. A PyFlink job that replays the CSV as an event-time stream (watermark = timestamp - 5 s). **Stage 1** (Flink SQL) flags every reading outside the demonstration thresholds. **Stage 2** (DataStream, a stateful `KeyedProcessFunction` per patient) raises a *sustained* alert only after 3 consecutive abnormal readings (15 s) and a *recovered* message afterwards. **Stage 3** (Flink SQL) produces 1-minute tumbling-window summaries per patient. |

Demonstration thresholds (educational, **not** clinical diagnosis): heart rate < 50 or > 120 bpm, SpO2 < 92 %,
systolic BP < 90 or > 160 mmHg, temperature > 38.5 C, respiratory rate > 24 /min.

## How to run

With the virtual environment active (see the root README for the PyFlink install fixes) and JDK 17 on `JAVA_HOME`:

```bash
cd activity3-flink && mkdir -p outputs
export PYTHONPATH=$(python -c "import site; print(site.getsitepackages()[0])")
python generate_vitals.py
python vitals_monitor.py
```

`PYTHONPATH` lets the Python interpreter embedded in the Flink JVM (PEMJA, thread execution mode) find the packages in
the virtual environment. Without it the job fails with `No module named 'pemja'`.

## Key results

From [`outputs/flink_results.txt`](outputs/flink_results.txt) (PyFlink / `apache-flink` 2.3.0):

* **Stage 1:** 121 of 720 readings are outside the thresholds.
* **Stage 2:** sustained alerts and recoveries:

  | Time | Event | Patient | Detail |
  |------|-------|---------|--------|
  | 09:02:10 | ALERT | P03 | TACHYCARDIA, HR=127 |
  | 09:04:10 | ALERT | P05 | LOW_SPO2, SpO2=86.7 |
  | 09:05:00 | RECOVERED | P03 | vitals back within thresholds |
  | 09:06:10 | ALERT | P02 | FEVER, T=38.6 |
  | 09:07:00 | RECOVERED | P05 | vitals back within thresholds |

* **Stage 3:** per-patient 1-minute windows of 12 readings each; for example P02's windows from 09:06 show
  12 abnormal readings per minute (average HR 96-98, maximum temperature 39.3-39.4).
* `outputs/vitals_episodes.png` plots the injected episodes against their thresholds.

## Screenshots

**`vitals_monitor.py` output (Stages 1-2 and the start of Stage 3)**

![Flink job output](screenshots/a3_flink.png)
