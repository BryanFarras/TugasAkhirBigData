"""Hitung baris dan hotspot_id unik di bronze (dipanggil oleh ``tests.streaming_gate``)."""
import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("count-bronze").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
row = spark.read.parquet(sys.argv[1]).agg(
    F.count("*").alias("total"), F.countDistinct("hotspot_id").alias("unique")
).first()
print(f"BRONZE {row['total']} {row['unique']}")
spark.stop()
