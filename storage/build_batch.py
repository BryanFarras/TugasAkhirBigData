"""Job batch layer: silver dan gold di HDFS, lalu salinan serving di HBase.

    docker exec spark spark-submit storage/build_batch.py [--as-of 2023-10-07]

``--as-of`` menentukan akhir periode prioritas (bawaan: tanggal data terbaru).
Silver dibangun ulang dari arsip ditambah bronze yang ada saat itu, jadi setelah
``streaming/reset_pipeline.sh`` deteksi yang hanya ada di bronze ikut hilang.

API menyimpan tabel gold di memori selama beberapa menit. Supaya hasil baru langsung
tampil (misalnya saat demo), jalankan ``docker restart api`` setelah job selesai.

Baris terakhir keluarannya ``BATCH_JSON=...`` dipakai oleh gerbang batch.
"""
import argparse
import datetime as dt
import json
import time

import happybase
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from storage import serving_tables
from storage.gold import (
    PRIORITY_DAYS, build_silver, grid_priority, grid_risk, province_daily,
)

HDFS = "hdfs://namenode:8020"
ARCHIVE = f"{HDFS}/data/normalized/firms"
STREAM = f"{HDFS}/pipeline/bronze/hotspot"
SILVER = f"{HDFS}/data/silver/hotspot"
GOLD = f"{HDFS}/data/gold"
PROVINCES_PATH = "file:///app/data/ref_provinsi.csv"


def filesystem(spark, path: str):
    jvm_path = spark._jvm.org.apache.hadoop.fs.Path(path)
    return jvm_path.getFileSystem(spark._jsc.hadoopConfiguration()), jvm_path


def has_data(spark, path: str) -> bool:
    """Ada file Parquet yang sudah di-commit (bukan sisa tulisan di folder _temporary)."""
    system, location = filesystem(spark, path)
    if not system.exists(location):
        return False
    files = system.listFiles(location, True)
    while files.hasNext():
        name = files.next().getPath().toString()
        if name.endswith(".parquet") and "/_" not in name:
            return True
    return False


def publish(spark, writer_for, path: str) -> None:
    """Tulis ke folder sementara dulu, supaya job yang gagal tidak merusak hasil lama."""
    staging = f"{path}__staging"
    writer_for(staging)
    system, target = filesystem(spark, path)
    new_path = spark._jvm.org.apache.hadoop.fs.Path
    previous = new_path(f"{path}__previous")
    system.delete(previous, True)
    # Hasil lama disisihkan dulu dan baru dibuang setelah yang baru terpasang.
    if system.exists(target) and not system.rename(target, previous):
        raise IOError(f"Gagal menyisihkan {path}")
    if not system.rename(new_path(staging), target):
        system.rename(previous, target)
        raise IOError(f"Gagal memindahkan {staging} ke {path}")
    system.delete(previous, True)


def load_serving(frames: dict[str, DataFrame]) -> dict[str, int]:
    connection = happybase.Connection("hbase", 9090, timeout=300_000)
    try:
        return {
            name: serving_tables.replace_table(
                connection, name, (row.asDict() for row in frame.toLocalIterator())
            )
            for name, frame in frames.items()
        }
    finally:
        connection.close()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--as-of", type=dt.date.fromisoformat)
    parser.add_argument("--days", type=int, default=PRIORITY_DAYS)
    args = parser.parse_args()

    spark = SparkSession.builder.appName("build-batch").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    timings, started = {}, time.time()

    def lap(name: str) -> None:
        nonlocal started
        timings[name] = round(time.time() - started, 1)
        started = time.time()

    archive = spark.read.parquet(ARCHIVE)
    stream = spark.read.parquet(STREAM) if has_data(spark, STREAM) else None
    silver_plan = build_silver(archive, stream)
    # Satu file per tanggal: partisi per acq_date tanpa pecahan kecil tambahan.
    publish(spark, lambda path: silver_plan.repartition("acq_date")
            .sortWithinPartitions("acq_date", "grid_id")
            .write.mode("overwrite").partitionBy("acq_date").parquet(path), SILVER)
    lap("silver")

    silver = spark.read.parquet(SILVER).cache()
    provinces = spark.read.option("header", True).csv(PROVINCES_PATH)
    summary = silver.agg(
        F.count("*").alias("rows"),
        F.countDistinct("hotspot_id").alias("distinct_ids"),
        F.countDistinct("acq_date").alias("dates"),
        F.min("acq_date").cast("string").alias("first_date"),
        F.max("acq_date").cast("string").alias("last_date"),
    ).first().asDict()
    as_of = args.as_of or dt.date.fromisoformat(summary["last_date"])
    # Dihitung langsung dari sumber, sebagai pembanding independen untuk jumlah silver.
    ids = archive.select("hotspot_id")
    stream_rows = 0
    if stream is not None:
        stream_rows = stream.count()
        ids = ids.unionByName(stream.select("hotspot_id"))
    sources = {
        "archive_rows": archive.count(),
        "stream_rows": stream_rows,
        "expected_ids": ids.distinct().count(),
    }

    gold = {
        "province_daily": province_daily(silver),
        "grid_risk": grid_risk(silver),
        "grid_priority": grid_priority(silver, provinces, as_of, args.days),
        # Atribut provinsi bertipe, supaya bisa di-join dari Hive.
        "ref_provinsi": provinces.withColumn(
            "luas_gambut_ha", F.col("luas_gambut_ha").cast("double")),
    }
    for name, frame in gold.items():
        publish(spark, lambda path: frame.coalesce(1).write.mode("overwrite").parquet(path),
                f"{GOLD}/{name}")
    lap("gold")

    stored = {name: spark.read.parquet(f"{GOLD}/{name}") for name in gold}
    serving = load_serving({
        serving_tables.PROVINCE_DAILY: stored["province_daily"],
        serving_tables.GRID_RISK: stored["grid_risk"],
        serving_tables.GRID_PRIORITY: stored["grid_priority"].orderBy("priority_rank"),
    })
    lap("hbase")

    top = [
        {k: str(v) if isinstance(v, dt.date) else v for k, v in row.asDict().items()}
        for row in stored["grid_priority"].orderBy("priority_rank").limit(10).collect()
    ]
    print("BATCH_JSON=" + json.dumps({
        "silver": summary, "sources": sources, "as_of": str(as_of), "days": args.days,
        "gold_rows": {name: frame.count() for name, frame in stored.items()},
        "serving_rows": serving, "top_priority": top, "seconds": timings,
    }))
    spark.stop()


if __name__ == "__main__":
    main()
