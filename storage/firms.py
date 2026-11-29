"""Transformasi arsip FIRMS ke skema hotspot proyek (dipakai di dalam Spark)."""
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from storage.geo import CELLS_PER_DEGREE, LAT_OFFSET, LAT_RANGE, LON_RANGE, UNMAPPED

RAW_COLUMNS = (
    "latitude", "longitude", "bright_ti4", "scan", "track", "acq_date", "acq_time",
    "satellite", "instrument", "confidence", "version", "bright_ti5", "frp", "daynight", "type",
)
NUMERIC = ("latitude", "longitude", "bright_ti4", "scan", "track", "bright_ti5", "frp")
CONFIDENCE = {"l": "low", "n": "nominal", "h": "high"}
# Kunci satu deteksi: satelit, waktu akuisisi, dan posisi piksel.
DETECTION_KEY = ("satellite", "acq_date", "acq_time", "latitude", "longitude")


def read_raw(spark, path: str) -> DataFrame:
    """Baca semua kolom sebagai teks supaya baris rusak bisa dihitung, bukan hilang diam-diam."""
    schema = ", ".join(f"{name} STRING" for name in RAW_COLUMNS)
    return (spark.read.schema(schema)
        .option("header", True)
        .option("enforceSchema", False)  # gagal jika header file berbeda dari skema
        .csv(path)
        .withColumn("source_file", F.element_at(F.split(F.input_file_name(), "/"), -1)))


def grid_id(latitude, longitude):
    """Sel grid 1 derajat: g + (floor(lat) + 90) + floor(lon), masing-masing tiga digit."""
    return F.format_string(
        "g%03d%03d", (F.floor(latitude) + 90).cast("int"), F.floor(longitude).cast("int")
    )


def province_cell_id(latitude, longitude):
    """Sel 0,1 derajat; harus sama dengan ``storage.geo.cell_id``."""
    return F.format_string(
        "c%04d%04d",
        (F.floor(latitude * CELLS_PER_DEGREE) + LAT_OFFSET).cast("int"),
        F.floor(longitude * CELLS_PER_DEGREE).cast("int"),
    )


def with_province(frame: DataFrame, cells: DataFrame, provinces: DataFrame) -> DataFrame:
    """Tambahkan provinsi dan pulau lewat broadcast join ke tabel referensi kecil."""
    reference = cells.join(provinces.select("provinsi", "pulau"), "provinsi").select(
        "cell_id", "provinsi", "pulau"
    )
    keyed = frame.withColumn(
        "cell_id", province_cell_id(F.col("latitude"), F.col("longitude"))
    )
    return (keyed.join(F.broadcast(reference), "cell_id", "left")
        .fillna({"provinsi": UNMAPPED, "pulau": UNMAPPED})
        .drop("cell_id"))


def finite_double(column: str):
    """Angka biasa, atau null untuk teks rusak, NaN, dan Infinity."""
    number = F.col(column).try_cast("double")
    return F.when(~F.isnan(number) & (F.abs(number) != float("inf")), number).alias(column)


def normalize(raw: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Pisahkan baris valid (skema proyek) dan baris ditolak beserta alasannya.

    Kolom di luar ``RAW_COLUMNS`` (jejak sumber, metadata pesan) ikut diteruskan.
    """
    extra = [c for c in raw.columns if c not in RAW_COLUMNS]
    typed = raw.select(
        *[finite_double(c) for c in NUMERIC],
        F.try_to_timestamp("acq_date", F.lit("yyyy-MM-dd")).cast("date").alias("acq_date"),
        F.lpad("acq_time", 4, "0").alias("acq_time"),
        "satellite",
        F.create_map(*[F.lit(x) for pair in CONFIDENCE.items() for x in pair])[F.col("confidence")]
            .alias("confidence"),
        "daynight",
        F.col("type").try_cast("int").alias("source_type"),
        # Teks asli koordinat dipakai untuk hotspot_id agar tidak tergantung pembulatan float.
        F.concat_ws(",", "latitude", "longitude").alias("position"),
        *extra,
    )
    required = (
        *NUMERIC, "acq_date", "acq_time", "satellite", "confidence", "daynight", "source_type"
    )
    reason = (
        F.when(
            F.greatest(*[F.col(c).isNull().cast("int") for c in required]) == 1,
            "kolom kosong atau tidak terbaca",
        )
        .when(~F.col("acq_time").rlike("^([01][0-9]|2[0-3])[0-5][0-9]$"), "jam tidak valid")
        .when(
            ~F.col("latitude").between(*LAT_RANGE) | ~F.col("longitude").between(*LON_RANGE),
            "di luar wilayah Indonesia",
        )
        .when(F.col("frp") < 0, "frp negatif")
    )
    checked = typed.withColumn("reject_reason", reason)
    rejected = checked.where(F.col("reject_reason").isNotNull())

    grid = grid_id(F.col("latitude"), F.col("longitude"))
    valid = (checked.where(F.col("reject_reason").isNull())
        .withColumn("grid_id", grid)
        .withColumn("hotspot_id", F.concat_ws(
            "#",
            "grid_id",
            (F.lit(99999999) - F.date_format("acq_date", "yyyyMMdd").cast("int")).cast("string"),
            "acq_time",
            F.concat_ws("-", "satellite", F.substring(F.sha1("position"), 1, 12)),
        ))
        .withColumn("acq_year", F.year("acq_date"))
        .drop("position", "reject_reason"))
    return valid, rejected


def deduplicate(valid: DataFrame) -> DataFrame:
    """Sisakan satu baris per deteksi; pilihannya deterministik (FRP terbesar)."""
    order = Window.partitionBy(*DETECTION_KEY).orderBy(
        F.col("frp").desc(), F.col("bright_ti4").desc(), "source_file"
    )
    return (valid.withColumn("_rank", F.row_number().over(order))
        .where("_rank = 1")
        .drop("_rank"))
