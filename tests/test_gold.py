"""Tes transformasi silver dan gold dengan data kecil yang jawabannya dihitung tangan.

    docker exec spark spark-submit tests/test_gold.py
"""
import datetime as dt

from pyspark.sql import SparkSession

from storage.gold import SILVER_COLUMNS, build_silver, grid_priority, grid_risk, province_daily

DAY = dt.date(2023, 10, 7)
BASE = dict(
    latitude=0.5, longitude=101.4, bright_ti4=330.0, bright_ti5=290.0, scan=0.4, track=0.4,
    acq_time="0600", satellite="N20", daynight="D", source_type=0, pulau="Sumatera",
)


def hotspot(identifier, grid, province, frp, confidence="nominal", day=DAY, **changes):
    values = dict(BASE, hotspot_id=identifier, grid_id=grid, provinsi=province, frp=float(frp),
                  confidence=confidence, acq_date=day, **changes)
    return tuple(values[c] for c in SILVER_COLUMNS)


def main() -> None:
    spark = SparkSession.builder.appName("test-gold").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    schema = (
        "hotspot_id string, grid_id string, latitude double, longitude double, bright_ti4 double,"
        " bright_ti5 double, scan double, track double, acq_date date, acq_time string,"
        " satellite string, confidence string, frp double, daynight string, source_type int,"
        " provinsi string, pulau string"
    )
    archive = spark.createDataFrame([
        # Grid A: 4 deteksi, puncak 100 MW (darurat), Riau.
        hotspot("a1", "gA", "Riau", 100, "high"), hotspot("a2", "gA", "Riau", 10),
        hotspot("a3", "gA", "Riau", 10), hotspot("a4", "gA", "Jambi", 5),
        # Grid B: 2 deteksi, puncak 50 MW tanpa darurat, provinsi tanpa data gambut.
        hotspot("b1", "gB", "Bali", 50), hotspot("b2", "gB", "Bali", 1),
        # Sumber panas statis: tidak boleh ikut gold.
        hotspot("c1", "gC", "Riau", 900, "high", source_type=2),
        # Di luar periode prioritas 7 hari.
        hotspot("d1", "gD", "Riau", 500, "high", day=DAY - dt.timedelta(days=7)),
    ], schema)
    stream = spark.createDataFrame([
        hotspot("a1", "gA", "Riau", 999, "high"),  # sudah ada di arsip: arsip menang
        hotspot("s1", "gB", "Bali", 2), hotspot("s1", "gB", "Bali", 2),  # baru, terkirim dua kali
    ], schema)

    silver = build_silver(archive, stream)
    rows = {r["hotspot_id"]: r["frp"] for r in silver.collect()}
    assert silver.count() == 9 and len(rows) == 9, silver.count()
    assert rows["a1"] == 100.0 and "s1" in rows
    assert build_silver(archive, None).count() == 8

    daily = {(r["acq_date"], r["provinsi"]): r for r in province_daily(silver).collect()}
    riau = daily[(DAY, "Riau")]
    assert (riau["hotspot_count"], riau["critical_count"], riau["total_frp"], riau["max_frp"]) == (
        3, 1, 120.0, 100.0), riau

    provinces = spark.createDataFrame(
        [("Riau", "Riau", "1000"), ("Jambi", "Jambi", "500"), ("Bali", None, None)],
        "provinsi string, wilayah_gambut string, luas_gambut_ha string",
    )
    ranked = grid_priority(silver, provinces, DAY).orderBy("priority_rank").collect()
    assert [r["grid_id"] for r in ranked] == ["gA", "gB"], ranked
    first, second = ranked
    # A: 0,40*4/4 + 0,35*100/100 + 0,25*1000/1000 = 1,0 dan punya deteksi darurat.
    assert (first["score"], first["alert_level"], first["helicopters"], first["ground_crews"],
            first["water_liters"], first["provinsi"]) == (
        1.0, "DARURAT TINGKAT 1", 3, 6, 60000, "Riau"), first
    # B: 0,40*3/4 + 0,35*50/100 + 0 = 0,475, tetapi tanpa deteksi darurat tetap SIAGA.
    assert (second["score"], second["alert_level"], second["helicopters"],
            second["has_peat_data"]) == (0.475, "SIAGA", 1, False), second
    assert first["window_start"] == DAY - dt.timedelta(days=6)

    risk = {r["grid_id"]: r for r in grid_risk(silver).collect()}
    assert set(risk) == {"gA", "gB", "gD"}, set(risk)
    assert risk["gA"]["tingkat_rawan"] == "SANGAT_TINGGI", risk["gA"]
    assert risk["gD"]["tingkat_rawan"] == "RENDAH", risk["gD"]

    assert grid_priority(silver, provinces, dt.date(2000, 1, 1)).count() == 0

    print("TEST PASS gold")
    spark.stop()


if __name__ == "__main__":
    main()
