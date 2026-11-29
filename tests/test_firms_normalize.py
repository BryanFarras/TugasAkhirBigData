"""Tes aturan normalisasi FIRMS. Dijalankan di dalam container Spark:

    docker exec spark spark-submit tests/test_firms_normalize.py
"""
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from storage.firms import (
    RAW_COLUMNS, deduplicate, grid_id, normalize, province_cell_id, with_province,
)
from storage.geo import UNMAPPED, cell_id

GOOD = dict(zip(RAW_COLUMNS, (
    "-3.47306", "111.92799", "327.38", "0.39", "0.36", "2026-09-21", "631", "N20",
    "VIIRS", "h", "2", "292.95", "25.5", "D", "0",
)))


def row(**changes):
    values = {**GOOD, **changes}
    return (*[values[c] for c in RAW_COLUMNS], "test.csv")


def main() -> None:
    spark = SparkSession.builder.appName("test-firms-normalize").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    schema = ", ".join(f"{c} STRING" for c in (*RAW_COLUMNS, "source_file"))
    bad = {
        "kolom kosong atau tidak terbaca": [
            row(frp=None), row(frp="abc"), row(frp="NaN"), row(latitude="Infinity"),
            row(acq_date="2026-13-40"), row(acq_time=None), row(confidence="x")],
        "jam tidak valid": [row(acq_time="2460"), row(acq_time="12a0")],
        "di luar wilayah Indonesia": [row(latitude="20.0"), row(longitude="10.0")],
        "frp negatif": [row(frp="-1")],
    }
    # Dua baris identik (duplikat) dan satu deteksi berbeda dari satelit lain.
    good = [row(), row(), row(satellite="N", confidence="n")]
    raw = spark.createDataFrame([*good, *[r for rows in bad.values() for r in rows]], schema)

    valid, rejected = normalize(raw)
    reasons = {r["reject_reason"]: r["count"] for r in rejected.groupBy("reject_reason").count().collect()}
    assert reasons == {reason: len(rows) for reason, rows in bad.items()}, reasons

    kept = sorted(deduplicate(valid).collect(), key=lambda r: r["satellite"])
    assert valid.count() == 3 and len(kept) == 2, (valid.count(), len(kept))
    first = kept[1]
    assert first["grid_id"] == "g086111", first["grid_id"]
    assert first["hotspot_id"].startswith("g086111#79739078#0631#N20-"), first["hotspot_id"]
    assert (first["acq_time"], first["confidence"], first["source_type"]) == ("0631", "high", 0)
    assert kept[0]["hotspot_id"] != first["hotspot_id"]

    # Rumus grid harus sama dengan grid_id pada dataset contoh bawaan.
    sample = spark.read.option("header", True).csv("file:///app/data/viirs_hotspot_100k.csv")
    mismatches = sample.where(
        grid_id(F.col("latitude").cast("double"), F.col("longitude").cast("double"))
        != F.col("grid_id")
    ).count()
    assert mismatches == 0, f"{mismatches} grid_id berbeda"

    # Id sel provinsi di Spark harus identik dengan versi Python yang dipakai API.
    cells_of = sample.select(
        F.col("latitude").cast("double").alias("lat"), F.col("longitude").cast("double").alias("lon")
    ).limit(10000)
    different = [
        r for r in cells_of.select("lat", "lon", province_cell_id(F.col("lat"), F.col("lon")).alias("c"))
            .collect()
        if r["c"] != cell_id(r["lat"], r["lon"])
    ]
    assert not different, different[:3]

    reference = lambda name: spark.read.option("header", True).csv(f"file:///app/data/{name}")
    points = spark.createDataFrame(
        [(0.507, 101.448), (-8.493, 140.404), (0.0, 96.0)], "latitude double, longitude double"
    )
    named = with_province(points, reference("ref_province_cells.csv"), reference("ref_provinsi.csv"))
    result = {(r["latitude"], r["provinsi"], r["pulau"]) for r in named.collect()}
    assert result == {
        (0.507, "Riau", "Sumatera"), (-8.493, "Papua Selatan", "Papua"), (0.0, UNMAPPED, UNMAPPED)
    }, result

    print("TEST PASS firms normalize")
    spark.stop()


if __name__ == "__main__":
    main()
