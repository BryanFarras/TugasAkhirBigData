#!/usr/bin/env python3
"""
streaming/spark_streaming.py
Big Data Final Project — Milestone 1 (Feature 4, 5, 6, 7)

PySpark Structured Streaming Engine for Karhutla Speed Layer.
Features:
- Consumes real-time telemetry from Kafka topic 'hotspot-stream'
- Applies 10-minute watermarking & sliding window aggregations (10 min window, 2 min slide)
- In-memory broadcast spatial join against ref_grid_provinsi.csv (239 grid cells)
- Real-time anomaly detection: confidence == 'high' & frp >= 20.0 MW
- Operational sink: writes micro-batches to Apache HBase table 'hotspot' via foreachBatch
"""

import os
import sys
import argparse
import signal
import time
from typing import Optional

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import (
    col, from_json, to_timestamp, concat_ws, lpad,
    when, coalesce, current_timestamp, window,
    count, max as _max, avg as _avg, sum as _sum, lit
)
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, IntegerType, TimestampType
)

# Relative imports from project root
PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)

from streaming.broadcast_lookup import load_reference_grid_df, join_with_reference
from storage.hbase_sink import write_to_hbase_batch, HBaseSink


# Kafka Inbound Telemetry Schema
HOTSPOT_KAFKA_SCHEMA = StructType([
    StructField("hotspot_id", StringType(), False),
    StructField("grid_id", StringType(), False),
    StructField("latitude", DoubleType(), True),
    StructField("longitude", DoubleType(), True),
    StructField("bright_ti4", DoubleType(), True),
    StructField("scan", DoubleType(), True),
    StructField("track", DoubleType(), True),
    StructField("acq_date", StringType(), True),
    StructField("acq_time", StringType(), True),
    StructField("satellite", StringType(), True),
    StructField("confidence", StringType(), True),
    StructField("bright_ti5", DoubleType(), True),
    StructField("frp", DoubleType(), True),
    StructField("daynight", StringType(), True),
])


def build_spark_session(app_name: str = "KarhutlaSpeedLayer", master: str = "local[*]") -> SparkSession:
    """
    Initializes SparkSession configured for PySpark 4.2.0, Scala 2.13, and Kafka integration.
    """
    os.environ["SPARK_LOCAL_IP"] = "127.0.0.1"
    
    return (
        SparkSession.builder
        .appName(app_name)
        .master(master)
        .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.0")
        .config("spark.sql.streaming.forceDeleteTempCheckpointLocation", "true")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.driver.memory", "2g")
        .config("spark.sql.adaptive.enabled", "true")
        .getOrCreate()
    )


def create_kafka_stream(
    spark: SparkSession,
    bootstrap_servers: str = "localhost:9092",
    topic: str = "hotspot-stream",
    starting_offsets: str = "earliest"
) -> DataFrame:
    """
    Creates a streaming DataFrame reading from Apache Kafka.
    """
    return (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", bootstrap_servers)
        .option("subscribe", topic)
        .option("startingOffsets", starting_offsets)
        .option("failOnDataLoss", "false")
        .load()
    )


def parse_and_enrich_stream(
    raw_kafka_df: DataFrame,
    ref_df: DataFrame,
    watermark_delay: str = "10 minutes"
) -> DataFrame:
    """
    Parses Kafka JSON values, computes event timestamp, attaches watermark,
    performs broadcast join with ref_grid, and classifies fire anomalies.
    """
    # 1. Parse JSON payload and drop invalid empty records
    parsed_df = (
        raw_kafka_df
        .selectExpr("CAST(key AS STRING) as kafka_key", "CAST(value AS STRING) as json_val")
        .select(from_json(col("json_val"), HOTSPOT_KAFKA_SCHEMA).alias("d"))
        .select("d.*")
        .filter(col("grid_id").isNotNull() & col("hotspot_id").isNotNull())
    )

    # 2. Pad acq_time to 4 digits (e.g. '631' -> '0631')
    formatted_df = parsed_df.withColumn(
        "acq_time_padded",
        lpad(col("acq_time").cast("string"), 4, "0")
    )

    # 3. Construct event timestamp and watermark
    valid_ts_cond = (
        col("acq_date").rlike(r"^\d{4}-\d{2}-\d{2}$") &
        col("acq_time_padded").rlike(r"^\d{4}$")
    )
    timestamped_df = formatted_df.withColumn(
        "event_timestamp",
        when(
            valid_ts_cond,
            to_timestamp(concat_ws(" ", col("acq_date"), col("acq_time_padded")), "yyyy-MM-dd HHmm")
        ).otherwise(current_timestamp())
    ).withWatermark("event_timestamp", watermark_delay)

    # 4. In-Memory Broadcast Spatial Join with 239 cells
    enriched_df = join_with_reference(timestamped_df, ref_df)

    # 5. Anomaly Detection Filter & Alert Level Classification
    # Danger extreme: confidence == 'high' & frp >= 20.0 MW
    classified_df = (
        enriched_df
        .withColumn(
            "is_critical",
            (col("confidence") == "high") & (col("frp") >= 20.0)
        )
        .withColumn(
            "alert_level",
            when(col("frp") >= 50.0, "EXTREME")
            .when((col("confidence") == "high") & (col("frp") >= 20.0), "HIGH")
            .when(col("frp") >= 10.0, "WARNING")
            .otherwise("NORMAL")
        )
    )

    # 6. Ensure composite RowKey: {grid_id}#{99999999-YYYYMMDD}#{acq_time}#{id}
    # Note: viirs_hotspot_100k already provides formatted hotspot_id. If missing, compute dynamically.
    final_df = classified_df.withColumn(
        "rowkey",
        when(
            col("hotspot_id").contains("#"),
            col("hotspot_id")
        ).otherwise(
            concat_ws(
                "#",
                col("grid_id"),
                (99999999 - col("acq_date").substr(1, 4).cast("int") * 10000 
                 - col("acq_date").substr(6, 2).cast("int") * 100 
                 - col("acq_date").substr(9, 2).cast("int")).cast("string"),
                col("acq_time_padded"),
                col("hotspot_id")
            )
        )
    )

    return final_df


def build_windowed_aggregates(enriched_df: DataFrame) -> DataFrame:
    """
    Constructs a sliding window aggregation: 10-minute window with 2-minute slide.
    Computes hotspot counts, peak FRP, and average FRP per grid cell.
    """
    return (
        enriched_df
        .groupBy(
            window(col("event_timestamp"), "10 minutes", "2 minutes"),
            col("grid_id"),
            col("provinsi"),
            col("tingkat_rawan")
        )
        .agg(
            count("*").alias("hotspot_count"),
            _max("frp").alias("max_frp"),
            _avg("frp").alias("avg_frp"),
            _sum("frp").alias("total_frp")
        )
    )


def make_hbase_batch_writer(hbase_host: str = "localhost", hbase_port: int = 9090, table_name: str = "hotspot"):
    """
    Higher-order function returning a foreachBatch sink processor for Apache HBase.
    Instantiates HBase connection inside each micro-batch to prevent socket pickling issues.
    """
    def write_to_hbase(batch_df: DataFrame, batch_id: int):
        records = batch_df.collect()
        if not records:
            return

        try:
            with HBaseSink(host=hbase_host, port=hbase_port, table_name=table_name, autoconnect=True) as sink:
                sink.write_spark_batch(batch_df, batch_id)
        except Exception as e:
            print(f"[Batch {batch_id}] Error writing to HBase: {e}", file=sys.stderr)

    return write_to_hbase


def main():
    parser = argparse.ArgumentParser(description="PySpark Structured Streaming Karhutla Pipeline")
    parser.add_argument("--bootstrap-servers", default="localhost:9092", help="Kafka broker host:port")
    parser.add_argument("--topic", default="hotspot-stream", help="Kafka topic name")
    parser.add_argument("--starting-offsets", default="earliest", help="Kafka starting offsets (earliest/latest)")
    parser.add_argument("--hbase-host", default="localhost", help="HBase Thrift host")
    parser.add_argument("--hbase-port", type=int, default=9090, help="HBase Thrift port")
    parser.add_argument("--hbase-table", default="hotspot", help="HBase table name")
    parser.add_argument("--watermark", default="10 minutes", help="Event time watermark delay")
    parser.add_argument("--checkpoint-dir", default="/tmp/spark-checkpoints-karhutla", help="Checkpoint directory")
    parser.add_argument("--console-output", action="store_true", help="Also print stream to console")
    parser.add_argument("--available-now", action="store_true", help="Process all available data in Kafka and terminate")
    parser.add_argument("--timeout", type=int, default=None, help="Stop streaming query after N seconds")
    parser.add_argument("--max-batches", type=int, default=None, help="Stop after N micro-batches (for tests)")
    args = parser.parse_args()

    print("==================================================================")
    print(" [SPARK STREAMING] Starting Karhutla Speed Layer")
    print(f" Kafka Broker    : {args.bootstrap_servers}")
    print(f" Inbound Topic   : {args.topic}")
    print(f" Starting Offsets: {args.starting_offsets}")
    print(f" HBase Thrift    : {args.hbase_host}:{args.hbase_port} (Table: {args.hbase_table})")
    print(f" Watermark       : {args.watermark}")
    print("==================================================================")

    spark = build_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    # Load reference grid
    print("[INFO] Loading static reference grid for broadcast spatial join...")
    ref_df = load_reference_grid_df(spark)
    print(f"[INFO] Loaded reference grid ({ref_df.count()} cells cached in executor memory)")

    # Create Kafka Stream
    print(f"[INFO] Subscribing to Kafka topic '{args.topic}'...")
    raw_kafka_df = create_kafka_stream(
        spark=spark,
        bootstrap_servers=args.bootstrap_servers,
        topic=args.topic,
        starting_offsets=args.starting_offsets,
    )

    # Parse and enrich stream
    enriched_df = parse_and_enrich_stream(
        raw_kafka_df=raw_kafka_df,
        ref_df=ref_df,
        watermark_delay=args.watermark,
    )

    # Sinks: HBase foreachBatch
    hbase_writer = make_hbase_batch_writer(
        hbase_host=args.hbase_host,
        hbase_port=args.hbase_port,
        table_name=args.hbase_table,
    )

    writer = (
        enriched_df.writeStream
        .foreachBatch(hbase_writer)
        .option("checkpointLocation", os.path.join(args.checkpoint_dir, "hbase"))
    )
    if args.available_now:
        writer = writer.trigger(availableNow=True)

    query = writer.start()

    console_query = None
    if args.console_output:
        c_writer = (
            enriched_df.select("hotspot_id", "grid_id", "provinsi", "frp", "confidence", "alert_level", "is_critical")
            .writeStream
            .outputMode("append")
            .format("console")
            .option("truncate", "false")
            .option("checkpointLocation", os.path.join(args.checkpoint_dir, "console"))
        )
        if args.available_now:
            c_writer = c_writer.trigger(availableNow=True)
        console_query = c_writer.start()

    print("[SUCCESS] Streaming query active. Ingesting from Kafka -> Enriching -> Sinking to HBase...")
    
    try:
        if args.timeout:
            print(f"[INFO] Running stream for {args.timeout} seconds...")
            query.awaitTermination(timeout=args.timeout)
            query.stop()
        else:
            query.awaitTermination()
        if console_query:
            if args.timeout:
                console_query.stop()
            else:
                console_query.awaitTermination()
        spark.stop()
        print("[SUCCESS] Speed layer streaming completed cleanly.")
    except KeyboardInterrupt:
        print("\n[INFO] Interrupt signal received. Stopping streaming query gracefully...")
        query.stop()
        if console_query:
            console_query.stop()
        spark.stop()
        print("[SUCCESS] Speed layer streaming stopped cleanly.")


if __name__ == "__main__":
    main()
