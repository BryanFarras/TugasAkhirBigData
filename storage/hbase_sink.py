"""Skema tabel HBase dan penulis hotspot, dipakai streaming, skrip seed, dan API.

Column family ``d``, nama kolom sama dengan header FIRMS ditambah hasil enrichment:

- ``hotspot``         rowkey grid#tanggal_terbalik#jam_terbalik#id, terbaru per grid di atas.
- ``hotspot_recent``  rowkey tanggal_terbalik#jam_terbalik#hotspot_id, terbaru nasional.
- ``hotspot_alert``   sama dengan ``hotspot_recent``, hanya titik api darurat.
- ``hotspot_cluster_alert``  rowkey awal_window_terbalik#grid_id, klaster FRP tinggi.

Satu ``hotspot_id`` mewakili satu deteksi satelit dan dianggap tidak berubah: menulis
ulang baris yang sama aman, tetapi koreksi nilai tidak menghapus alert yang sudah ada.
``prefix`` dipakai tes supaya tidak menyentuh tabel asli.
"""
import datetime as dt

TABLE = "hotspot"
RECENT_TABLE = "hotspot_recent"
ALERT_TABLE = "hotspot_alert"
CLUSTER_TABLE = "hotspot_cluster_alert"
TABLES = (TABLE, RECENT_TABLE, ALERT_TABLE, CLUSTER_TABLE)
FAMILY = "d"

COLUMNS = (
    "grid_id", "latitude", "longitude", "bright_ti4", "scan", "track", "acq_date",
    "acq_time", "satellite", "confidence", "bright_ti5", "frp", "daynight",
    "source_type", "provinsi", "pulau",
)
CLUSTER_COLUMNS = (
    "grid_id", "window_start", "window_end", "hotspot_count", "total_frp", "max_frp",
    "provinsi",
)

ALERT_CONFIDENCE = "high"
ALERT_MIN_FRP = 20.0
VEGETATION_FIRE = 0  # nilai kolom FIRMS ``type``
CLUSTER_MIN_FRP = 100.0
CLUSTER_WINDOW = "10 minutes"
CLUSTER_SLIDE = "2 minutes"


def is_critical(confidence, frp, source_type=None) -> bool:
    """Darurat: confidence high, FRP >= 20 MW, dan bukan sumber panas non-vegetasi."""
    vegetation = source_type is None or int(source_type) == VEGETATION_FIRE
    return vegetation and confidence == ALERT_CONFIDENCE and float(frp) >= ALERT_MIN_FRP


def _reversed_time(acq_date, acq_time) -> str:
    reversed_date = 99999999 - int(str(acq_date).replace("-", ""))
    return f"{reversed_date:08d}#{9999 - int(acq_time):04d}"


def grid_key(hotspot_id: str, acq_date, acq_time) -> bytes:
    """Rowkey tabel utama: prefix scan satu grid langsung menghasilkan yang terbaru."""
    grid = hotspot_id.split("#", 1)[0]
    suffix = hotspot_id.rsplit("#", 1)[-1]
    return f"{grid}#{_reversed_time(acq_date, acq_time)}#{suffix}".encode()


def time_index_key(hotspot_id: str, acq_date, acq_time) -> bytes:
    """Rowkey yang mengurutkan data seluruh Indonesia dari waktu akuisisi terbaru."""
    return f"{_reversed_time(acq_date, acq_time)}#{hotspot_id}".encode()


def cluster_key(window_start: dt.datetime, grid: str) -> bytes:
    return f"{999999999999 - int(window_start.strftime('%Y%m%d%H%M')):012d}#{grid}".encode()


def ensure_tables(connection, prefix: str = "") -> None:
    existing = {name.decode() for name in connection.tables()}
    for name in TABLES:
        if prefix + name not in existing:
            connection.create_table(prefix + name, {FAMILY: {"max_versions": 1}})


def _encode(row, columns) -> dict:
    values = {c: row[c] for c in columns if row.get(c) is not None}
    if "acq_time" in values:
        values["acq_time"] = str(values["acq_time"]).zfill(4)
    return {f"{FAMILY}:{c}".encode(): str(v).encode() for c, v in values.items()}


def write_hotspots(connection, rows, batch_size: int = 1000, prefix: str = "") -> int:
    """Tulis dict hotspot ke tabel utama dan indeks. Aman diulang karena rowkey deterministik.

    Wajib ada: ``hotspot_id``, ``acq_date``, ``acq_time``, ``confidence``, ``frp``.
    Mengembalikan jumlah baris input yang ditulis.
    """
    written = 0
    with (
        connection.table(prefix + TABLE).batch(batch_size=batch_size) as main,
        connection.table(prefix + RECENT_TABLE).batch(batch_size=batch_size) as recent,
        connection.table(prefix + ALERT_TABLE).batch(batch_size=batch_size) as alerts,
    ):
        for row in rows:
            hotspot_id, acquired = row["hotspot_id"], (row["acq_date"], row["acq_time"])
            data = {**_encode(row, COLUMNS), b"d:hotspot_id": hotspot_id.encode()}
            main.put(grid_key(hotspot_id, *acquired), data)
            index_key = time_index_key(hotspot_id, *acquired)
            recent.put(index_key, data)
            if is_critical(row["confidence"], row["frp"], row.get("source_type")):
                alerts.put(index_key, data)
            written += 1
    return written


def write_cluster_alerts(connection, rows, prefix: str = "") -> int:
    """Tulis atau perbarui alert klaster; satu baris per (window, grid)."""
    written = 0
    with connection.table(prefix + CLUSTER_TABLE).batch(batch_size=500) as batch:
        for row in rows:
            batch.put(
                cluster_key(row["window_start"], row["grid_id"]), _encode(row, CLUSTER_COLUMNS)
            )
            written += 1
    return written
