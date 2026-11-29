"""Execute sales_analysis.hql statement by statement on Spark SQL's Hive engine
(SparkSession with Hive support + local Derby metastore), and log each result.

Usage: python run_hql.py            (results -> outputs/hive_results.txt)
On a machine with Apache Hive installed you can instead run the .hql directly:
    hive --hivevar DATA_DIR=$PWD/data -f sales_analysis.hql
"""
import os, re, sys, time
from pyspark.sql import SparkSession

HERE = os.path.dirname(os.path.abspath(__file__))
os.makedirs(os.path.join(HERE, "outputs"), exist_ok=True)

spark = (SparkSession.builder.appName("CI51-Activity1-Hive")
         .master("local[*]")
         .config("spark.sql.warehouse.dir", os.path.join(HERE, "warehouse"))
         .config("spark.driver.extraJavaOptions", f"-Dderby.system.home={HERE}")
         .config("hive.exec.dynamic.partition.mode", "nonstrict")
         .enableHiveSupport().getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

hql = open(os.path.join(HERE, "sales_analysis.hql")).read()
hql = hql.replace("${hivevar:DATA_DIR}", os.path.join(HERE, "data"))
# Drop comment lines, then split on semicolons at end of line
body = "\n".join(l for l in hql.splitlines() if not l.strip().startswith("--"))
stmts = [s.strip() for s in re.split(r";\s*\n", body) if s.strip()]

# Map each SELECT back to its "-- Qn." heading for readable output
titles = re.findall(r"^-- (Q\d+\..*)$", hql, flags=re.M)

out = open(os.path.join(HERE, "outputs", "hive_results.txt"), "w")
def log(s=""):
    print(s); out.write(s + "\n")

q = 0
for stmt in stmts:
    first = stmt.split()[0].upper()
    t0 = time.time()
    df = spark.sql(stmt.rstrip(";"))
    if first in ("SELECT", "SHOW"):
        title = "SHOW PARTITIONS sales" if first == "SHOW" else titles[q]
        if first == "SELECT":
            q += 1
        rows = df.collect()
        log(f"\nhive> -- {title}")
        cols = df.columns
        table = [cols] + [["NULL" if v is None else str(v) for v in r] for r in rows]
        w = [max(len(r[i]) for r in table) for i in range(len(cols))]
        sep = "+" + "+".join("-" * (x + 2) for x in w) + "+"
        log(sep); log("| " + " | ".join(c.ljust(w[i]) for i, c in enumerate(cols)) + " |"); log(sep)
        for r in table[1:]:
            log("| " + " | ".join(v.ljust(w[i]) for i, v in enumerate(r)) + " |")
        log(sep); log(f"{len(rows)} row(s) in {time.time() - t0:.2f} s")
    else:
        log(f"hive> {' '.join(stmt.split()[:6])} ...  OK ({time.time() - t0:.2f} s)")

out.close()
spark.stop()
