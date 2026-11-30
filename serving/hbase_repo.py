"""Pembacaan HBase lewat Thrift."""
import threading

import happybase
from thriftpy2.thrift import TException

from serving import config
from serving.errors import DataSourceUnavailable
from storage.geo import region
from storage.hbase_sink import (
    ALERT_TABLE, CLUSTER_TABLE, RECENT_TABLE, TABLE, is_critical,
)

_pool: happybase.ConnectionPool | None = None
_pool_lock = threading.Lock()


def _get_pool() -> happybase.ConnectionPool:
    # Dibuat saat pertama dipakai supaya API tetap bisa start ketika HBase mati.
    global _pool
    with _pool_lock:
        if _pool is None:
            _pool = happybase.ConnectionPool(
                size=config.HBASE_POOL_SIZE,
                host=config.HBASE_HOST,
                port=config.HBASE_PORT,
                timeout=config.HBASE_TIMEOUT_MS,
            )
        return _pool


def run(operation):
    """Jalankan ``operation(connection)`` dan ulangi sekali jika koneksi putus.

    Thrift server menutup koneksi yang lama menganggur, jadi percobaan pertama
    setelah jeda bisa gagal; pool membuka koneksi baru untuk percobaan kedua.
    """
    for attempt in (1, 2):
        try:
            with _get_pool().connection(timeout=5) as connection:
                return operation(connection)
        except (TException, OSError, happybase.NoConnectionsAvailable) as error:
            if attempt == 2:
                raise DataSourceUnavailable(f"HBase: {type(error).__name__}: {error}") from error


def _decode(data: dict) -> dict:
    return {column.decode().split(":", 1)[1]: value.decode() for column, value in data.items()}


def _province_filter(province: str | None) -> str | None:
    """Filter HBase pada kolom provinsi; baris tanpa kolom itu ikut dibuang."""
    if province is None:
        return None
    return f"SingleColumnValueFilter('d', 'provinsi', =, 'binary:{province}', true, true)"


def read_table(name: str, limit: int | None = None, province: str | None = None) -> list[dict]:
    """Baris sebuah tabel menurut urutan rowkey, nilai masih berupa teks.

    ``province`` harus nama dari tabel referensi karena disisipkan ke teks filter.
    """

    def operation(connection):
        batch_size = min(limit or 5000, 5000)
        scan = connection.table(name).scan(
            limit=limit, batch_size=batch_size, filter=_province_filter(province)
        )
        return [_decode(data) for _, data in scan]

    return run(operation)


def _to_hotspot(key: bytes, data: dict) -> dict:
    row = _decode(data)
    # Data seed format lama memakai hotspot_id sebagai rowkey tabel utama.
    row.setdefault("hotspot_id", key.decode())
    row.setdefault("grid_id", row["hotspot_id"].split("#", 1)[0])
    row["is_critical"] = is_critical(row["confidence"], row["frp"], row.get("source_type"))
    if "latitude" in row and "longitude" in row:
        row.update(region(float(row["latitude"]), float(row["longitude"])))
    return row


def _newest(table_name: str, limit: int, province: str | None = None) -> list[dict]:
    def operation(connection):
        scan = connection.table(table_name).scan(
            limit=limit, batch_size=limit, filter=_province_filter(province)
        )
        return [_to_hotspot(key, data) for key, data in scan]

    return run(operation)


def recent(limit: int) -> list[dict]:
    return _newest(RECENT_TABLE, limit)


def critical(limit: int, province: str | None = None) -> list[dict]:
    return _newest(ALERT_TABLE, limit, province)


def merge_episodes(windows: list[dict]) -> list[dict]:
    """Satukan window geser yang tumpang tindih pada grid yang sama menjadi satu kejadian.

    ``windows`` harus urut dari ``window_start`` terbaru. Jumlah titik dan total FRP diambil
    dari window terkuat (bukan dijumlah, karena window saling berbagi titik).
    """
    episodes, open_by_grid = [], {}
    for window in windows:
        row = {
            **window,
            "hotspot_count": int(window["hotspot_count"]),
            "total_frp": float(window["total_frp"]),
            "max_frp": float(window["max_frp"]),
        }
        current = open_by_grid.get(row["grid_id"])
        if current and row["window_end"] > current["window_start"]:
            current["window_start"] = row["window_start"]
            current["max_frp"] = max(current["max_frp"], row["max_frp"])
            if row["total_frp"] > current["total_frp"]:
                current.update(total_frp=row["total_frp"], hotspot_count=row["hotspot_count"])
        else:
            open_by_grid[row["grid_id"]] = row
            episodes.append(row)
    return sorted(episodes, key=lambda e: (e["window_end"], e["total_frp"]), reverse=True)


# Window 10 menit yang bergeser 2 menit: satu kejadian menghasilkan beberapa baris.
_ROWS_PER_EPISODE = 10


def cluster_alerts(limit: int, province: str | None = None) -> list[dict]:
    rows = read_table(CLUSTER_TABLE, limit=limit * _ROWS_PER_EPISODE, province=province)
    return merge_episodes(rows)[:limit]


def recent_in_grid(grid_id: str, limit: int) -> list[dict]:
    """Titik api terbaru pada satu sel grid lewat prefix scan tabel utama."""

    def operation(connection):
        scan = connection.table(TABLE).scan(
            row_prefix=f"{grid_id}#".encode(), limit=limit, batch_size=limit
        )
        return [_to_hotspot(key, data) for key, data in scan]

    return run(operation)
