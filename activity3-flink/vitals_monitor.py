"""Tasks 2 & 3 - Apache Flink (PyFlink) real-time vital-sign monitoring.

Pipeline
  source  : vitals.csv replayed as an event-time stream (watermark = ts - 5 s)
  stage 1 : Flink SQL  - flag every reading outside the demonstration thresholds
  stage 2 : DataStream - stateful KeyedProcessFunction per patient; raises a
            SUSTAINED alert only after 3 consecutive abnormal readings (15 s),
            which filters out one-off sensor noise, and a RECOVERED message after
  stage 3 : Flink SQL  - 1-minute tumbling-window summary per patient

Demonstration thresholds (educational, NOT clinical diagnosis):
  heart rate < 50 or > 120 bpm, SpO2 < 92 %, systolic BP < 90 or > 160 mmHg,
  temperature > 38.5 C, respiratory rate > 24 /min
"""
import os
from pyflink.common import Types, Configuration
from pyflink.datastream import StreamExecutionEnvironment, RuntimeExecutionMode
from pyflink.datastream.functions import KeyedProcessFunction
from pyflink.datastream.state import ValueStateDescriptor
from pyflink.table import StreamTableEnvironment

HERE = os.path.dirname(os.path.abspath(__file__))
OUT = open(os.path.join(HERE, "outputs", "flink_results.txt"), "w")
def log(s=""):
    print(s); OUT.write(s + "\n")

conf = Configuration()
conf.set_string("python.execution-mode", "thread")   # run Python UDFs embedded in the JVM (PEMJA)
env = StreamExecutionEnvironment.get_execution_environment(conf)
env.set_runtime_mode(RuntimeExecutionMode.STREAMING)
env.set_parallelism(2)
t_env = StreamTableEnvironment.create(env)

t_env.execute_sql(f"""
CREATE TABLE vitals (
    patient_id STRING, ts TIMESTAMP(3), heart_rate INT, spo2 DOUBLE,
    sys_bp INT, temp_c DOUBLE, resp_rate INT,
    WATERMARK FOR ts AS ts - INTERVAL '5' SECOND
) WITH ('connector' = 'filesystem',
        'path' = 'file://{HERE}/data/vitals.csv', 'format' = 'csv')
""")

# ---------------- stage 1: threshold check (Flink SQL) ----------------
t_env.create_temporary_view("checked", t_env.sql_query("""
SELECT patient_id, ts, heart_rate, spo2, sys_bp, temp_c, resp_rate,
  CONCAT_WS(',',
    CASE WHEN heart_rate > 120 THEN 'TACHYCARDIA'  WHEN heart_rate < 50 THEN 'BRADYCARDIA' END,
    CASE WHEN spo2 < 92        THEN 'LOW_SPO2' END,
    CASE WHEN sys_bp > 160     THEN 'HYPERTENSION' WHEN sys_bp < 90 THEN 'HYPOTENSION' END,
    CASE WHEN temp_c > 38.5    THEN 'FEVER' END,
    CASE WHEN resp_rate > 24   THEN 'TACHYPNOEA' END) AS flags
FROM vitals"""))

abnormal = t_env.sql_query("SELECT COUNT(*) AS c FROM checked WHERE flags <> ''")
with abnormal.execute().collect() as res:
    counts = [r[0] for r in res]
log(f"Stage 1  readings outside thresholds: {counts[-1] if counts else 0} of 720")

# ---------------- stage 2: stateful sustained-alert detection ----------------
class SustainedAlert(KeyedProcessFunction):
    N = 3                                           # consecutive abnormal readings

    def open(self, ctx):
        self.run = ctx.get_state(ValueStateDescriptor("run", Types.INT()))
        self.alerting = ctx.get_state(ValueStateDescriptor("alerting", Types.BOOLEAN()))

    def process_element(self, row, ctx):
        pid, flags = str(row[0]), str(row[7] or "")
        ts = (str(row[1]).replace("T", " ")[11:19] + ":00")[:8]   # HH:MM:SS
        run = (self.run.value() or 0) + 1 if flags else 0
        self.run.update(run)
        alerting = bool(self.alerting.value())
        if run >= self.N and not alerting:
            self.alerting.update(True)
            yield f"{ts}  ALERT      {pid}  {flags:<22} HR={row[2]} SpO2={row[3]} T={row[5]}"
        elif run == 0 and alerting:
            self.alerting.update(False)
            yield f"{ts}  RECOVERED  {pid}  vitals back within thresholds"

stream = t_env.to_data_stream(t_env.from_path("checked"))
alerts = (stream.key_by(lambda r: r[0], key_type=Types.STRING())
                .process(SustainedAlert(), output_type=Types.STRING()))
log("\nStage 2  sustained alerts (>= 3 consecutive abnormal readings):")
with alerts.execute_and_collect() as res:
    for a in sorted(res):                          # sort by time for readability
        log("  " + a)

# ---------------- stage 3: 1-minute tumbling-window summaries ----------------
summary = t_env.sql_query("""
SELECT patient_id,
       DATE_FORMAT(window_start, 'HH:mm') AS win_start,
       COUNT(*)                     AS n,
       ROUND(AVG(heart_rate), 0)    AS avg_hr,
       MIN(spo2)                    AS min_spo2,
       MAX(temp_c)                  AS max_temp,
       SUM(CASE WHEN flags <> '' THEN 1 ELSE 0 END) AS abnormal
FROM TABLE(TUMBLE(TABLE checked, DESCRIPTOR(ts), INTERVAL '1' MINUTE))
GROUP BY patient_id, window_start, window_end""")
with summary.execute().collect() as res:
    rows = sorted([list(r) for r in res], key=lambda r: (r[0], r[1]))
log("\nStage 3  1-minute tumbling-window summary (windows with abnormal readings marked *):")
log(f"  {'patient':<8}{'window':<8}{'n':>4}{'avgHR':>7}{'minSpO2':>9}{'maxTemp':>9}{'abnormal':>10}")
for r in rows:
    mark = " *" if r[6] else ""
    log(f"  {r[0]:<8}{r[1]:<8}{r[2]:>4}{int(r[3]):>7}{r[4]:>9}{r[5]:>9}{r[6]:>10}{mark}")
OUT.close()
