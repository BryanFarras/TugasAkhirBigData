"""Tabel gold di HBase untuk serving layer (diperbarui tiap job batch).

- ``gold_province_daily``  rowkey tanggal#provinsi#satelit
- ``gold_grid_risk``       rowkey grid_id
- ``gold_grid_priority``   rowkey peringkat (4 digit), jadi scan = urutan prioritas
"""
PROVINCE_DAILY = "gold_province_daily"
GRID_RISK = "gold_grid_risk"
GRID_PRIORITY = "gold_grid_priority"

ROW_KEYS = {
    PROVINCE_DAILY: lambda r: f"{r['acq_date']}#{r['provinsi']}#{r['satellite']}",
    GRID_RISK: lambda r: r["grid_id"],
    GRID_PRIORITY: lambda r: f"{int(r['priority_rank']):04d}",
}


def replace_table(connection, name: str, rows, prefix: str = "", batch_size: int = 2000) -> int:
    """Samakan isi tabel dengan ``rows`` tanpa membuatnya kosong di tengah jalan.

    Baris ditimpa dulu (kolom yang kini kosong dihapus), baru kunci basi dibuang.
    Kalau job gagal di tengah, tabel tetap berisi campuran data lama dan baru.
    """
    table_name = prefix + name
    if table_name.encode() not in connection.tables():
        connection.create_table(table_name, {"d": {"max_versions": 1}})
    table = connection.table(table_name)
    stale = {key for key, _ in table.scan(batch_size=5000, filter=b"FirstKeyOnlyFilter()")}
    written = 0
    with table.batch(batch_size=batch_size) as batch:
        for row in rows:
            key = ROW_KEYS[name](row).encode()
            empty = [f"d:{k}".encode() for k, v in row.items() if v is None]
            if empty and key in stale:
                batch.delete(key, columns=empty)
            batch.put(key, {f"d:{k}".encode(): str(v).encode()
                            for k, v in row.items() if v is not None})
            stale.discard(key)
            written += 1
    with table.batch(batch_size=batch_size) as batch:
        for key in stale:
            batch.delete(key)
    return written
