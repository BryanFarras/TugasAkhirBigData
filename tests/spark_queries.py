"""Jalankan ``storage/schema/analytics.sql`` dengan Spark SQL (dipanggil gerbang batch)."""
import json
import time

from pyspark.sql import SparkSession

from tests.sql_file import load_queries

spark = SparkSession.builder.appName("spark-queries").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
for table, path in (
    ("hotspot_silver", "silver/hotspot"),
    ("gold_province_daily", "gold/province_daily"),
    ("ref_provinsi", "gold/ref_provinsi"),
):
    spark.read.parquet(f"hdfs://namenode:8020/data/{path}").createOrReplaceTempView(table)

results = {}
for name, sql in load_queries().items():
    frame = spark.sql(sql)
    started = time.time()
    rows = [[None if v is None else str(v) for v in row] for row in frame.collect()]
    results[name] = {"rows": rows, "seconds": round(time.time() - started, 2)}
    if name == "satu_minggu":
        plan = frame._jdf.queryExecution().executedPlan().toString()
        start = plan.find("PartitionFilters")
        results[name]["partition_filters"] = plan[start:plan.find("]", start) + 1]
print("QUERY_JSON=" + json.dumps(results))
spark.stop()
