"""Skema tabel HBase dan penulis hotspot, dipakai skrip seed dan Spark Streaming.

Tiga tabel, column family ``d``, nama kolom sama dengan header CSV:

- ``hotspot``        rowkey ``hotspot_id`` (grid#tanggal_terbalik#jam#id), untuk query per grid.
- ``hotspot_recent`` rowkey tanggal_terbalik#jam_terbalik#hotspot_id, terbaru ada di urutan atas.
- ``hotspot_alert``  sama dengan ``hotspot_recent``, hanya titik api darurat.

Pemakaian dari Spark Structured Streaming::

    def sink(batch_df, batch_id):
        def write_partition(rows):
            connection = happybase.Connection("localhost", 9090)
            try:
                write_hotspots(connection, (r.asDict() for r in rows))
            finally:
                connection.close()
        batch_df.foreachPartition(write_partition)

    stream.writeStream.foreachBatch(sink).start()

``ensure_tables(connection)`` cukup dipanggil sekali sebelum query streaming dimulai.
"""

TABLE = "hotspot"
RECENT_TABLE = "hotspot_recent"
ALERT_TABLE = "hotspot_alert"
FAMILY = "d"

COLUMNS = (
    "grid_id", "latitude", "longitude", "bright_ti4", "scan", "track", "acq_date",
    "acq_time", "satellite", "confidence", "bright_ti5", "frp", "daynight",
)

ALERT_CONFIDENCE = "high"
ALERT_MIN_FRP = 20.0


def is_critical(confidence, frp) -> bool:
    return confidence == ALERT_CONFIDENCE and float(frp) >= ALERT_MIN_FRP


def time_index_key(hotspot_id: str, acq_date, acq_time) -> bytes:
    """Rowkey yang mengurutkan data dari waktu akuisisi terbaru."""
    reversed_date = 99999999 - int(str(acq_date).replace("-", ""))
    reversed_time = 9999 - int(acq_time)
    return f"{reversed_date:08d}#{reversed_time:04d}#{hotspot_id}".encode()


def ensure_tables(connection) -> None:
    existing = {name.decode() for name in connection.tables()}
    for name in (TABLE, RECENT_TABLE, ALERT_TABLE):
        if name not in existing:
            connection.create_table(name, {FAMILY: {"max_versions": 1}})


def _encode(row) -> dict:
    values = {c: row[c] for c in COLUMNS if row.get(c) is not None}
    if "acq_time" in values:
        values["acq_time"] = str(values["acq_time"]).zfill(4)
    return {f"{FAMILY}:{c}".encode(): str(v).encode() for c, v in values.items()}


def write_hotspots(connection, rows, batch_size: int = 1000) -> int:
    """Tulis dict hotspot ke ketiga tabel. Aman diulang karena rowkey deterministik.

    Wajib ada: ``hotspot_id``, ``acq_date``, ``acq_time``, ``confidence``, ``frp``.
    Mengembalikan jumlah baris input yang ditulis.
    """
    written = 0
    with (
        connection.table(TABLE).batch(batch_size=batch_size) as main,
        connection.table(RECENT_TABLE).batch(batch_size=batch_size) as recent,
        connection.table(ALERT_TABLE).batch(batch_size=batch_size) as alerts,
    ):
        for row in rows:
            data = _encode(row)
            index_key = time_index_key(row["hotspot_id"], row["acq_date"], row["acq_time"])
            main.put(row["hotspot_id"].encode(), data)
            recent.put(index_key, {**data, b"d:hotspot_id": row["hotspot_id"].encode()})
            if is_critical(row["confidence"], row["frp"]):
                alerts.put(index_key, {**data, b"d:hotspot_id": row["hotspot_id"].encode()})
            written += 1
    return written
