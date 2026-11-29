"""Uji sambungan Spark -> Kafka, HDFS, dan HBase di dalam jaringan compose.

Menulis pesan ke Kafka, membacanya dengan Structured Streaming, lalu menyimpan ke
Parquet (HDFS) dan HBase. Query dijalankan dua kali dengan checkpoint yang sama
untuk memastikan restart melanjutkan offset tanpa kehilangan atau menggandakan data.

    docker exec spark spark-submit tests/smoke/spark_connectivity.py

Data uji dibiarkan di ``hdfs:///smoke/parquet`` untuk uji Hive, topic dan tabel
HBase uji dihapus oleh ``tests/smoke/run.sh``.
"""
import sys

import happybase
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

KAFKA = "kafka:29092"
TOPIC = "smoke-connectivity"
TABLE = "smoke_connectivity"
BASE = "hdfs://namenode:8020/smoke"


def produce(spark, start: int, end: int) -> None:
    (spark.range(start, end)
        .select(F.col("id").cast("string").alias("key"), F.col("id").cast("string").alias("value"))
        .write.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA)
        .option("topic", TOPIC)
        .save())


def write_hbase(rows) -> None:
    connection = happybase.Connection("hbase", 9090)
    try:
        with connection.table(TABLE).batch(batch_size=500) as batch:
            for row in rows:
                batch.put(row["value"].encode(), {b"d:value": row["value"].encode()})
    finally:
        connection.close()


def sink(frame, batch_id: int) -> None:
    frame.persist()
    frame.write.mode("append").parquet(f"{BASE}/parquet")
    frame.foreachPartition(write_hbase)
    frame.unpersist()


def consume(spark) -> None:
    query = (spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA)
        .option("subscribe", TOPIC)
        .option("startingOffsets", "earliest")
        .load()
        .select(F.col("value").cast("string").alias("value"))
        .writeStream.foreachBatch(sink)
        .option("checkpointLocation", f"{BASE}/checkpoint")
        .trigger(availableNow=True)
        .start())
    query.awaitTermination()


def verify(spark, expected: int) -> None:
    stored = spark.read.parquet(f"{BASE}/parquet")
    total, distinct = stored.count(), stored.distinct().count()
    connection = happybase.Connection("hbase", 9090)
    try:
        in_hbase = sum(1 for _ in connection.table(TABLE).scan(batch_size=500))
    finally:
        connection.close()
    print(f"SMOKE expected={expected} parquet={total} distinct={distinct} hbase={in_hbase}")
    if not total == distinct == in_hbase == expected:
        sys.exit("SMOKE FAIL")


def main() -> None:
    spark = SparkSession.builder.appName("smoke-connectivity").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    connection = happybase.Connection("hbase", 9090)
    connection.create_table(TABLE, {"d": {}})
    connection.close()

    produce(spark, 0, 1000)
    consume(spark)
    verify(spark, 1000)

    produce(spark, 1000, 1500)
    consume(spark)
    verify(spark, 1500)
    print("SMOKE PASS spark<->kafka,hdfs,hbase")
    spark.stop()


if __name__ == "__main__":
    main()
