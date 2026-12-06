#!/usr/bin/env python3
"""CDE version of base/iceberg_check.sh: Iceberg and Hive table writes and reads with RAPIDS.

A CDE 1.27 virtual cluster with `icebergEnabled: true` loads Iceberg into every Spark 3 session:
`spark.sql.extensions` gets IcebergSparkSessionExtensions, `spark_catalog` becomes Iceberg's
SparkSessionCatalog, and the jars from /opt/spark/optional-lib go on both class paths. On Base, the
same situation made RAPIDS fail DataSource V2 queries (README-719-base.md §5). This job runs the
same steps as the Base check and prints, for each one, the Gpu* operators of its final plan and an
exact checksum to compare with the same rows read straight from Parquet.

Submit it like the smoke test, once per spark.rapids.sql.suppressPlanningFailure value:

    JOB_FILE=jobs/rapids_iceberg_check.py CDE_PROFILE=<profile> RUNTIME_RESOURCE=<resource> \\
      ./scripts/submit_rapids_smoke_test.sh --conf spark.rapids.sql.suppressPlanningFailure=true

Without the RAPIDS settings (the VC's default runtime), the same job is the CPU control: it shows
whether the steps work at all for this user, before RAPIDS is involved.

Env-free on purpose; the database and its location are fixed below. Only the two tables are
dropped, the database is kept.
"""

import sys
import time

from py4j.protocol import Py4JJavaError
from pyspark.java_gateway import ensure_callback_server_started
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

DB = "rapids_test"
ROOT = "hdfs:///tmp/rapids_cde"
ROWS = 30_000_000


class PlanListener:
    """Keeps the executed plan of the last query, as the Base check's QueryExecutionListener does.

    Needed because a write (`writeTo(...).create()`, `saveAsTable`) returns no DataFrame whose plan
    could be read afterwards. It is called on the listener bus, so read it after a short wait.
    """

    def __init__(self):
        self.last = ""

    def onSuccess(self, func_name, qe, duration_ns):  # noqa: N802 - Java interface method
        self.last = qe.executedPlan().toString()

    def onFailure(self, func_name, qe, exception):  # noqa: N802 - Java interface method
        self.last = "FAILED " + exception.toString()

    class Java:
        implements = ["org.apache.spark.sql.util.QueryExecutionListener"]


def main() -> int:
    spark = SparkSession.builder.appName("rapids-iceberg-check").getOrCreate()
    conf = spark.sparkContext.getConf()
    rapids = "com.nvidia.spark.SQLPlugin" in (conf.get("spark.plugins") or "")
    suppress = conf.get("spark.rapids.sql.suppressPlanningFailure", "false")
    print(f"PROBE rapids={rapids} suppress={suppress}")
    for key in ("spark.sql.extensions", "spark.sql.catalog.spark_catalog",
                "spark.driver.extraClassPath"):
        print(f"PROBE {key} = {conf.get(key, '<unset>')}")

    ensure_callback_server_started(spark.sparkContext._gateway)
    listener = PlanListener()
    spark._jsparkSession.listenerManager().register(listener)

    results = {}

    def step(name, body):
        listener.last = ""
        t0 = time.time()
        try:
            r = body()
        except Py4JJavaError as e:
            msg = e.java_exception.toString().splitlines()[0]
            print(f"ICE step={name} FAILED {msg[:300]}")
            results[name] = "FAILED"
            return
        except Exception as e:  # noqa: BLE001 - want the reason, whatever it is
            print(f"ICE step={name} FAILED {type(e).__name__}: {str(e).splitlines()[0][:300]}")
            results[name] = "FAILED"
            return
        wall = time.time() - t0
        time.sleep(3)  # the listener bus is asynchronous
        plan = listener.last
        ops = sorted({t.strip("(),*+[ ") for t in plan.replace("\n", " ").split()
                      if t.strip("(),*+[ ").startswith("Gpu")})
        results[name] = r
        print(f"ICE step={name} wall={wall:.1f}s result={str(r)[:120]} gpuOps={','.join(ops)}")
        print(f"PLAN {name}\n{plan[:4000]}\nENDPLAN")

    def checksum(df):
        # Row count and sum of the long key, through a shuffle, so both sides do real work.
        row = (df.groupBy("s").agg(F.count("*").alias("n"), F.sum("k").alias("sk"))
               .agg(F.sum("n"), F.sum("sk")).collect()[0])
        return f"n={row[0]} sum_k={row[1]}"

    def write_facts():
        (spark.range(0, ROWS, 1, 24)
         .select(F.col("id").alias("k"), (F.col("id") % 1000).cast("int").alias("s"),
                 (F.col("id") * 7 % 99991).cast("double").alias("v"))
         .write.mode("overwrite").parquet(f"{ROOT}/facts"))
        return "ok"

    def facts():
        return spark.read.parquet(f"{ROOT}/facts")

    spark.sql(f"CREATE DATABASE IF NOT EXISTS {DB} LOCATION '{ROOT}/{DB}.db'")

    step("parquet-write", write_facts)
    step("parquet-read-agg", lambda: checksum(facts()))
    step("noop-write", lambda: facts().write.format("noop").mode("overwrite").save() or "ok")

    def ice_create():
        spark.sql(f"DROP TABLE IF EXISTS {DB}.ice PURGE")
        facts().writeTo(f"{DB}.ice").using("iceberg").create()
        return "ok"

    def provider(t):
        rows = spark.sql(f"DESCRIBE TABLE EXTENDED {DB}.{t}").where("col_name = 'Provider'").collect()
        return rows[0][1] if rows else "<none>"

    step("iceberg-create", ice_create)
    step("iceberg-provider", lambda: provider("ice"))
    step("iceberg-read-agg", lambda: checksum(spark.table(f"{DB}.ice")))
    step("iceberg-append", lambda: facts().limit(1000).writeTo(f"{DB}.ice").append() or "ok")
    step("iceberg-count", lambda: spark.table(f"{DB}.ice").count())

    def hive_create():
        spark.sql(f"DROP TABLE IF EXISTS {DB}.hv PURGE")
        facts().write.format("parquet").saveAsTable(f"{DB}.hv")
        return "ok"

    step("hive-create", hive_create)
    step("hive-provider", lambda: provider("hv"))
    step("hive-read-agg", lambda: checksum(spark.table(f"{DB}.hv")))
    step("hive-insert", lambda: facts().limit(1000).write.insertInto(f"{DB}.hv") or "ok")
    step("hive-count", lambda: spark.table(f"{DB}.hv").count())

    print("=" * 78)
    print("SUMMARY")
    failed = [k for k, v in results.items() if v == "FAILED"]
    ref = results.get("parquet-read-agg")
    for name in ("iceberg-read-agg", "hive-read-agg"):
        v = results.get(name)
        match = "n/a" if v in (None, "FAILED") or ref in (None, "FAILED") else v == ref
        print(f"  {name:18s} {v}  matches parquet: {match}")
    for name, want in (("iceberg-count", ROWS + 1000), ("hive-count", ROWS + 1000)):
        print(f"  {name:18s} {results.get(name)}  expected {want}")
    print(f"  failed steps      : {failed or 'none'}")
    spark.stop()
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
