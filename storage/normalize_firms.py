"""Job batch: arsip mentah di HDFS -> Parquet ternormalisasi, plus metrik kualitas.

    docker exec spark spark-submit storage/normalize_firms.py

Baris terakhir keluarannya ``QUALITY_JSON=...`` dibaca oleh ``storage.quality_report``.
"""
import json

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from storage.firms import DETECTION_KEY, deduplicate, normalize, read_raw, with_province
from storage.geo import UNMAPPED
from storage.hbase_sink import ALERT_CONFIDENCE, ALERT_MIN_FRP

RAW_PATH = "hdfs://namenode:8020/data/raw/firms/*.csv"
OUTPUT_PATH = "hdfs://namenode:8020/data/normalized/firms"
REJECTED_PATH = "hdfs://namenode:8020/data/rejected/firms"
CELLS_PATH = "file:///app/data/ref_province_cells.csv"
PROVINCES_PATH = "file:///app/data/ref_provinsi.csv"


def counts(frame, *columns) -> list[dict]:
    return [row.asDict() for row in frame.groupBy(*columns).count().orderBy(*columns).collect()]


def by_province(vegetation) -> list[dict]:
    critical = (F.col("confidence") == ALERT_CONFIDENCE) & (F.col("frp") >= ALERT_MIN_FRP)
    summary = vegetation.groupBy("provinsi").agg(
        F.count("*").alias("count"),
        F.count_if(critical).alias("critical"),
        F.round(F.sum("frp"), 1).alias("total_frp"),
    )
    return [row.asDict() for row in summary.orderBy(F.col("count").desc(), "provinsi").collect()]


def quality(raw, rejected, valid, stored) -> dict:
    vegetation = stored.where("source_type = 0")
    totals = stored.agg(
        F.count("*").alias("rows"),
        F.countDistinct("hotspot_id").alias("distinct_ids"),
        F.countDistinct("acq_date").alias("distinct_dates"),
        F.min("acq_date").cast("string").alias("first_date"),
        F.max("acq_date").cast("string").alias("last_date"),
    ).first().asDict()
    frp = vegetation.agg(
        F.percentile_approx("frp", [0.0, 0.25, 0.5, 0.75, 0.95, 0.99, 1.0], 100000).alias("q"),
        F.avg("frp").alias("mean"),
    ).first()
    return {
        "raw_rows_by_file": {r["source_file"]: r["count"] for r in counts(raw, "source_file")},
        "rejected_by_reason": counts(rejected, "reject_reason"),
        "valid_rows": valid.count(),
        # Dihitung terpisah dari hasil tersimpan, supaya baris yang hilang tidak dianggap duplikat.
        "distinct_detections": valid.select(*DETECTION_KEY).distinct().count(),
        "normalized": totals,
        "by_year_satellite": counts(stored, "acq_year", "satellite"),
        "by_source_type": counts(stored, "source_type"),
        "by_confidence": counts(vegetation, "confidence"),
        "vegetation_rows": vegetation.count(),
        "critical_rows": vegetation.where(
            (F.col("confidence") == ALERT_CONFIDENCE) & (F.col("frp") >= ALERT_MIN_FRP)
        ).count(),
        "frp_quantiles": frp["q"],
        "frp_mean": frp["mean"],
        "unmapped_rows": vegetation.where(F.col("provinsi") == UNMAPPED).count(),
        "by_province": by_province(vegetation),
        "vegetation_cells": vegetation.select("grid_id").distinct().count(),
    }


def main() -> None:
    spark = SparkSession.builder.appName("normalize-firms").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    raw = read_raw(spark, RAW_PATH).cache()
    valid, rejected = normalize(raw)
    rejected.write.mode("overwrite").parquet(REJECTED_PATH)
    cells = spark.read.option("header", True).csv(CELLS_PATH)
    provinces = spark.read.option("header", True).csv(PROVINCES_PATH)
    (with_province(deduplicate(valid), cells, provinces)
        .repartition("acq_year")
        .sortWithinPartitions("acq_date", "grid_id")
        .write.mode("overwrite").partitionBy("acq_year").parquet(OUTPUT_PATH))

    # Metrik dihitung dari file yang benar-benar tersimpan.
    stored = spark.read.parquet(OUTPUT_PATH).cache()
    print("QUALITY_JSON=" + json.dumps(quality(raw, rejected, valid, stored)))
    spark.stop()


if __name__ == "__main__":
    main()
