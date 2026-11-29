"""Transformasi batch layer: silver dan tabel gold (dipakai di dalam Spark).

Silver   satu baris per deteksi: arsip ternormalisasi ditambah deteksi dari streaming
         yang belum ada di arsip.
Gold     ringkasan kebakaran vegetasi: harian per provinsi dan satelit, tingkat
         kerawanan historis per grid, dan prioritas penanganan per grid.

Kerawanan dan prioritas adalah heuristik buatan kelompok, bukan standar operasional
BNPB atau Manggala Agni.
"""
import datetime as dt

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

from storage.hbase_sink import (
    ALERT_CONFIDENCE, ALERT_MIN_FRP, VEGETATION_FIRE,
)

SILVER_COLUMNS = (
    "hotspot_id", "grid_id", "latitude", "longitude", "bright_ti4", "bright_ti5", "scan",
    "track", "acq_date", "acq_time", "satellite", "confidence", "frp", "daynight",
    "source_type", "provinsi", "pulau",
)

# Bobot indeks prioritas.
WEIGHT_DENSITY, WEIGHT_PEAK_FRP, WEIGHT_PEAT = 0.40, 0.35, 0.25
# (nama, skor minimum, helikopter water bombing, regu darat, liter air)
PRIORITY_LEVELS = (
    ("DARURAT TINGKAT 1", 0.70, 3, 6, 60_000),
    ("DARURAT TINGKAT 2", 0.40, 2, 4, 35_000),
    ("SIAGA", 0.0, 1, 2, 15_000),
)
PRIORITY_DAYS = 7
# (nama, persentil minimum jumlah deteksi historis di antara grid yang pernah terbakar)
RISK_LEVELS = (("SANGAT_TINGGI", 0.90), ("TINGGI", 0.70), ("SEDANG", 0.40), ("RENDAH", 0.0))


def build_silver(archive: DataFrame, stream: DataFrame | None) -> DataFrame:
    """Gabungkan arsip dan streaming; jika sebuah deteksi ada di keduanya, arsip menang."""
    archive = archive.select(*SILVER_COLUMNS)
    if stream is None:
        return archive
    new = (stream.select(*SILVER_COLUMNS)
        .dropDuplicates(["hotspot_id"])
        .join(archive.select("hotspot_id"), "hotspot_id", "left_anti"))
    return archive.unionByName(new.select(*SILVER_COLUMNS))


def critical() -> Column:
    return (F.col("confidence") == ALERT_CONFIDENCE) & (F.col("frp") >= ALERT_MIN_FRP)


def vegetation(silver: DataFrame) -> DataFrame:
    return silver.where(F.col("source_type") == VEGETATION_FIRE)


def _measures() -> list[Column]:
    return [
        F.count("*").alias("hotspot_count"),
        F.count_if(critical()).alias("critical_count"),
        F.round(F.sum("frp"), 2).alias("total_frp"),
        F.round(F.max("frp"), 2).alias("max_frp"),
    ]


def province_daily(silver: DataFrame) -> DataFrame:
    """Satelit dipisah karena NOAA-20 baru ada sejak 2018; tren panjang pakai satu satelit."""
    return (vegetation(silver)
        .groupBy("acq_date", "provinsi", "pulau", "satellite")
        .agg(*_measures()))


def grid_risk(silver: DataFrame) -> DataFrame:
    """Kerawanan tiap grid dari seluruh riwayat, relatif terhadap grid lain."""
    totals = vegetation(silver).groupBy("grid_id").agg(
        *_measures(), F.countDistinct(F.year("acq_date")).alias("active_years")
    )
    ranked = totals.withColumn(
        "percentile", F.percent_rank().over(Window.orderBy("hotspot_count"))
    )
    name, minimum = RISK_LEVELS[0]
    level = F.when(F.col("percentile") >= minimum, name)
    for name, minimum in RISK_LEVELS[1:]:
        level = level.when(F.col("percentile") >= minimum, name)
    return ranked.withColumn("tingkat_rawan", level).withColumn(
        "percentile", F.round("percentile", 4)
    )


def grid_priority(
    silver: DataFrame, provinces: DataFrame, as_of: dt.date, days: int = PRIORITY_DAYS
) -> DataFrame:
    """Peringkat grid untuk ``days`` hari yang berakhir pada ``as_of`` (inklusif).

    skor = 0,40 x kepadatan + 0,35 x FRP puncak + 0,25 x gambut, masing-masing dibagi
    nilai terbesar di antara grid pada periode itu. Gambut adalah luas wilayah gambut
    provinsi dominan di grid; provinsi tanpa data dihitung 0 dan ditandai. Tingkat
    darurat hanya diberikan jika grid punya minimal satu deteksi darurat, supaya masa
    sepi tidak otomatis menghasilkan pengerahan besar.
    """
    start = as_of - dt.timedelta(days=days - 1)
    recent = vegetation(silver).where(F.col("acq_date").between(F.lit(start), F.lit(as_of)))
    stats = recent.groupBy("grid_id").agg(*_measures())
    # Provinsi dengan deteksi terbanyak di grid; seri diputus menurut abjad.
    dominant = (recent.groupBy("grid_id", "provinsi").count()
        .withColumn("_rank", F.row_number().over(
            Window.partitionBy("grid_id").orderBy(F.col("count").desc(), "provinsi")))
        .where("_rank = 1")
        .select("grid_id", "provinsi"))
    peat = provinces.select(
        "provinsi", "wilayah_gambut", F.col("luas_gambut_ha").cast("double").alias("luas_gambut_ha")
    )
    joined = stats.join(dominant, "grid_id").join(F.broadcast(peat), "provinsi", "left")

    everything = Window.partitionBy()

    def share(column: Column) -> Column:
        largest = F.max(column).over(everything)
        return F.when(largest > 0, column / largest).otherwise(F.lit(0.0))

    score = (
        WEIGHT_DENSITY * share(F.col("hotspot_count"))
        + WEIGHT_PEAK_FRP * share(F.col("max_frp"))
        + WEIGHT_PEAT * share(F.coalesce("luas_gambut_ha", F.lit(0.0)))
    )
    scored = joined.withColumn("score", F.round(score, 4)).withColumn(
        "has_peat_data", F.col("luas_gambut_ha").isNotNull()
    )

    escalate = F.col("critical_count") > 0
    *emergencies, standby = PRIORITY_LEVELS

    def pick(index: int) -> Column:
        chosen = None
        for level in emergencies:
            condition = escalate & (F.col("score") >= level[1])
            value = F.lit(level[index])
            chosen = F.when(condition, value) if chosen is None else chosen.when(condition, value)
        return chosen.otherwise(F.lit(standby[index]))

    order = Window.orderBy(F.col("score").desc(), F.col("total_frp").desc(), "grid_id")
    return (scored
        .withColumn("priority_rank", F.row_number().over(order))
        .withColumn("alert_level", pick(0))
        .withColumn("helicopters", pick(2))
        .withColumn("ground_crews", pick(3))
        .withColumn("water_liters", pick(4))
        .withColumn("window_start", F.lit(start))
        .withColumn("window_end", F.lit(as_of)))
