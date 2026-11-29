"""Pembacaan titik api dari HBase lewat Thrift."""
import threading
from contextlib import closing

import happybase
from thriftpy2.thrift import TException

from serving import config
from serving.errors import DataSourceUnavailable
from storage.geo import region
from storage.hbase_sink import ALERT_TABLE, RECENT_TABLE, TABLE, is_critical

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


def _to_hotspot(key: bytes, data: dict) -> dict:
    row = {column.decode().split(":", 1)[1]: value.decode() for column, value in data.items()}
    # Tabel utama memakai hotspot_id sebagai rowkey; tabel indeks menyimpannya sebagai kolom.
    row.setdefault("hotspot_id", key.decode())
    row.setdefault("grid_id", row["hotspot_id"].split("#", 1)[0])
    row["is_critical"] = is_critical(row["confidence"], row["frp"])
    if "latitude" in row and "longitude" in row:
        row.update(region(float(row["latitude"]), float(row["longitude"])))
    return row


def _newest(table_name: str, limit: int) -> list[dict]:
    def operation(connection):
        scan = connection.table(table_name).scan(limit=limit, batch_size=limit)
        return [_to_hotspot(key, data) for key, data in scan]

    return run(operation)


def recent(limit: int) -> list[dict]:
    return _newest(RECENT_TABLE, limit)


def critical(limit: int) -> list[dict]:
    return _newest(ALERT_TABLE, limit)


def recent_in_grid(grid_id: str, limit: int) -> list[dict]:
    """Titik api terbaru pada satu sel grid lewat prefix scan tabel utama."""

    def operation(connection):
        rows = []
        scan = connection.table(TABLE).scan(row_prefix=f"{grid_id}#".encode(), batch_size=1000)
        with closing(scan):
            for key, data in scan:
                row = _to_hotspot(key, data)
                # Rowkey urut tanggal terbaru dulu, tetapi jam di dalam satu tanggal
                # urut naik: habiskan tanggal terakhir sebelum berhenti.
                if len(rows) >= limit and row["acq_date"] != rows[-1]["acq_date"]:
                    break
                rows.append(row)
        rows.sort(key=lambda r: (r["acq_date"], r["acq_time"]), reverse=True)
        return rows[:limit]

    return run(operation)
