"""Speed layer: Kafka -> Spark Structured Streaming -> HBase, HDFS bronze, dan DLQ.

Dijalankan oleh service ``streaming`` di docker compose. Tiga query independen:

``events``   Deteksi valid, diberi provinsi lewat broadcast join, ditulis ke HDFS bronze
             dan HBase. Folder bronze dipisah per ``batch_id`` dan rowkey HBase
             deterministik, sehingga batch yang diulang setelah crash tidak menggandakan data.
``cluster``  Sliding window 10 menit (geser 2 menit) per grid atas waktu akuisisi, dengan
             watermark; klaster dengan total FRP > 100 MW ditulis sebagai alert.
``dlq``      Pesan yang gagal validasi dikirim ke topic dead letter beserta alasannya
             (at-least-once: bisa terkirim ulang setelah crash).

Duplikat yang datang di batch berbeda tidak mengubah HBase maupun alert klaster; di
bronze keduanya tersimpan dan dibuang oleh batch layer.

Watermark tersimpan di checkpoint: memutar ulang periode yang lebih tua lebih dari satu
hari daripada yang sudah diproses tetap masuk HBase, tetapi tidak menghasilkan alert
klaster. Untuk memulai dari nol pakai ``streaming/reset_pipeline.sh``.
"""
import argparse
import json
import time

import happybase
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from storage.firms import RAW_COLUMNS, normalize, with_province
from storage.hbase_sink import (
    CLUSTER_MIN_FRP, CLUSTER_SLIDE, CLUSTER_WINDOW, VEGETATION_FIRE, ensure_tables,
    write_cluster_alerts, write_hotspots,
)

KAFKA = "kafka:29092"
HBASE_HOST = "hbase"
CELLS_PATH = "file:///app/data/ref_province_cells.csv"
PROVINCES_PATH = "file:///app/data/ref_provinsi.csv"
# Cukup longgar supaya partisi Kafka yang tertinggal saat mengejar backlog tidak dibuang.
WATERMARK = "1 day"
MESSAGE_SCHEMA = ", ".join(f"{c} STRING" for c in RAW_COLUMNS) + ", produced_at BIGINT"


def parse(messages: DataFrame) -> DataFrame:
    """Pesan Kafka -> kolom mentah FIRMS plus jejak asalnya."""
    return (messages
        .select(
            F.col("value").cast("string").alias("payload"),
            F.concat_ws("-", "topic", "partition", "offset").alias("source_file"),
        )
        .withColumn("message", F.from_json("payload", MESSAGE_SCHEMA))
        .select("message.*", "payload", "source_file"))


def with_event_time(valid: DataFrame) -> DataFrame:
    """Waktu akuisisi satelit (UTC) sebagai event time."""
    stamp = F.concat_ws(" ", F.date_format("acq_date", "yyyy-MM-dd"), "acq_time")
    return valid.withColumn("event_time", F.to_timestamp(stamp, "yyyy-MM-dd HHmm"))


def write_hbase(rows, writer, prefix: str) -> None:
    """Tulis dari driver: batch dibatasi ``--max-per-trigger``, jadi muat di memori."""
    if not rows:
        return
    connection = happybase.Connection(HBASE_HOST, 9090, timeout=60_000)
    try:
        writer(connection, (row.asDict() for row in rows), prefix=prefix)
    finally:
        connection.close()


def checkpoint_id(spark: SparkSession, checkpoint: str) -> str:
    """Id query yang disimpan Spark di checkpoint; baru hanya jika checkpoint-nya baru."""
    return json.loads(spark.read.text(f"{checkpoint}/metadata").first()[0])["id"]


def events_sink(bronze_path: str, checkpoint: str, prefix: str):
    run = None

    def sink(batch: DataFrame, batch_id: int) -> None:
        nonlocal run
        # Tanpa id ini, checkpoint baru mengulang batch 0 dan menimpa bronze lama.
        run = run or checkpoint_id(batch.sparkSession, checkpoint)
        started = time.time()
        unique = batch.dropDuplicates(["hotspot_id"]).persist()
        rows = unique.collect()
        if rows:
            # HBase lebih dulu karena itu yang dibaca dashboard.
            write_hbase(rows, write_hotspots, prefix)
            visible = time.time()
            # Overwrite per batch_id membuat pengulangan batch idempoten.
            (unique.drop("event_time").coalesce(1)
                .write.mode("overwrite").partitionBy("acq_date")
                .parquet(f"{bronze_path}/run={run}/batch_id={batch_id}"))
            sent = sorted(r["produced_at"] for r in rows if r["produced_at"] is not None)
            print("METRIC " + json.dumps({
                "batch_id": batch_id,
                "rows": len(rows),
                # Dari pesan dikirim sampai sudah bisa dibaca di HBase.
                "latency_ms_median": round(visible * 1000 - sent[len(sent) // 2]) if sent else None,
                "latency_ms_max": round(visible * 1000 - sent[0]) if sent else None,
                "hbase_visible_ms": round((visible - started) * 1000),
                "batch_ms": round((time.time() - started) * 1000),
            }), flush=True)
        unique.unpersist()

    return sink


def cluster_windows(valid: DataFrame) -> DataFrame:
    detection = F.struct("frp", "hotspot_id", "provinsi")
    return (valid.where(F.col("source_type") == VEGETATION_FIRE)
        .withWatermark("event_time", WATERMARK)
        .groupBy(F.window("event_time", CLUSTER_WINDOW, CLUSTER_SLIDE), "grid_id")
        # Himpunan, bukan sum langsung: pesan ganda tidak menaikkan total FRP.
        .agg(F.collect_set(detection).alias("detections")))


def cluster_sink(prefix: str):
    def sink(batch: DataFrame, _batch_id: int) -> None:
        total = F.aggregate("detections", F.lit(0.0), lambda acc, d: acc + d["frp"])
        alerts = batch.select(
            "grid_id",
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            F.size("detections").alias("hotspot_count"),
            F.round(total, 2).alias("total_frp"),
            F.array_max("detections").alias("peak"),
        ).where(F.col("total_frp") > CLUSTER_MIN_FRP)
        rows = alerts.select(
            "*", F.col("peak.frp").alias("max_frp"), F.col("peak.provinsi").alias("provinsi")
        ).drop("peak").collect()
        write_hbase(rows, write_cluster_alerts, prefix)

    return sink


def start(spark: SparkSession, args) -> list:
    messages = (spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA)
        .option("subscribe", args.topic)
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", args.max_per_trigger)
        .load())
    valid, rejected = normalize(parse(messages))
    reference = [spark.read.option("header", True).csv(p) for p in (CELLS_PATH, PROVINCES_PATH)]
    enriched = with_event_time(with_province(valid, *reference))
    checkpoints = f"{args.data_root}/checkpoints"

    def query(frame, name):
        return (frame.writeStream.queryName(name)
            .option("checkpointLocation", f"{checkpoints}/{name}")
            .trigger(processingTime=args.trigger))

    events = query(enriched.drop("payload", "source_file"), "events").foreachBatch(
        events_sink(
            f"{args.data_root}/bronze/hotspot", f"{checkpoints}/events", args.table_prefix
        )
    )
    cluster = (query(cluster_windows(enriched), "cluster")
        .outputMode("update")
        .foreachBatch(cluster_sink(args.table_prefix)))
    dead_letters = rejected.select(
        F.to_json(F.struct(
            F.col("reject_reason").alias("reason"),
            F.col("source_file").alias("source"),
            F.col("payload"),
        )).alias("value")
    )
    dlq = (query(dead_letters, "dlq").format("kafka")
        .option("kafka.bootstrap.servers", KAFKA)
        .option("topic", args.dlq_topic))
    return [events.start(), cluster.start(), dlq.start()]


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--topic", default="hotspot-stream")
    parser.add_argument("--dlq-topic", default="hotspot-dlq")
    parser.add_argument("--table-prefix", default="")
    parser.add_argument("--data-root", default="hdfs://namenode:8020/pipeline")
    parser.add_argument("--trigger", default="1 second")
    parser.add_argument("--max-per-trigger", type=int, default=5000)
    args = parser.parse_args()

    spark = (SparkSession.builder.appName(f"hotspot-streaming{args.table_prefix}")
        # Volume per micro-batch kecil; partisi sedikit mengurangi overhead state store.
        # Nilai ini terkunci di checkpoint sejak query pertama kali dijalankan.
        .config("spark.sql.shuffle.partitions", "3")
        .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    connection = happybase.Connection(HBASE_HOST, 9090, timeout=60_000)
    ensure_tables(connection, args.table_prefix)
    connection.close()

    start(spark, args)
    print("READY", flush=True)
    # Satu query gagal berarti proses keluar dengan error, lalu compose menyalakannya lagi.
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
