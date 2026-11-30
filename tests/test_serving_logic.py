"""Tes logika serving tanpa HBase: penggabungan klaster, cache, dan agregasi.

    python -m tests.test_serving_logic
"""
import datetime as dt
import logging
import time

import pandas as pd

from serving import analytics
from serving.hbase_repo import merge_episodes
from storage.geo import grid_bounds, grid_id


def window(grid: str, start: str, end: str, count: int, total: float, peak: float) -> dict:
    return {
        "grid_id": grid, "window_start": f"2025-09-08 {start}:00",
        "window_end": f"2025-09-08 {end}:00", "hotspot_count": str(count),
        "total_frp": str(total), "max_frp": str(peak),
    }


def test_merge_episodes() -> None:
    # Urut window_start terbaru, seperti scan tabel klaster.
    merged = merge_episodes([
        window("a", "06:08", "06:18", 4, 150.0, 90.0),
        window("a", "06:06", "06:16", 6, 200.0, 80.0),
        window("b", "06:06", "06:16", 2, 120.0, 70.0),
        window("a", "06:00", "06:10", 3, 110.0, 60.0),
        window("a", "04:00", "04:10", 9, 300.0, 50.0),
    ])
    assert [(e["grid_id"], e["window_start"][11:16], e["window_end"][11:16]) for e in merged] == [
        ("a", "06:00", "06:18"), ("b", "06:06", "06:16"), ("a", "04:00", "04:10"),
    ], merged
    # Angka diambil dari window terkuat, tidak dijumlah; puncak diambil yang tertinggi.
    assert (merged[0]["total_frp"], merged[0]["hotspot_count"], merged[0]["max_frp"]) == (
        200.0, 6, 90.0,
    )
    assert merge_episodes([]) == []


def test_snapshot() -> None:
    values = iter([1, 2])

    def load():
        return next(values)  # panggilan ketiga gagal (StopIteration)

    snapshot = analytics.Snapshot(load, ttl=0.05)
    assert snapshot.get() == 1 and snapshot.get() == 1
    time.sleep(0.06)
    assert snapshot.get() == 1, "salinan lama dipakai selama penyegaran"
    time.sleep(0.05)
    assert snapshot.get() == 2
    time.sleep(0.06)
    snapshot.get()
    time.sleep(0.05)
    assert snapshot.get() == 2, "gagal menyegarkan tidak menghapus salinan lama"


def test_aggregation() -> None:
    rows = [
        # tanggal, provinsi, satelit, deteksi, darurat, total FRP, puncak
        ("2024-12-31", "Riau", "N", 2, 1, 40.0, 30.0),
        ("2025-01-01", "Riau", "N", 3, 0, 15.0, 9.0),
        ("2025-01-01", "Riau", "N20", 5, 0, 25.0, 8.0),
        ("2025-01-06", "Jambi", "N", 1, 0, 100.0, 100.0),
    ]
    frame = pd.DataFrame(rows, columns=[
        "acq_date", "provinsi", "satellite", "hotspot_count", "critical_count",
        "total_frp", "max_frp",
    ])
    frame["acq_date"] = pd.to_datetime(frame["acq_date"])
    frame["pulau"] = "Sumatera"
    analytics.daily = analytics.Snapshot(lambda: frame, ttl=1000)

    summary = analytics.province_summary(None, None, "hotspot_count", "N")
    assert [(r["provinsi"], r["hotspot_count"], r["active_days"]) for r in summary] == [
        ("Riau", 5, 2), ("Jambi", 1, 1),
    ], summary
    assert summary[0]["avg_frp"] == 11.0 and summary[0]["luas_gambut_ha"] > 0

    both = analytics.province_summary(None, None, "hotspot_count", "all")
    assert both[0]["hotspot_count"] == 10 and both[0]["active_days"] == 2

    def periods(granularity: str, **options) -> list:
        points = analytics.trends(
            options.get("start"), options.get("end"), granularity, options.get("province"), "all"
        )
        return [(str(p["period_start"]), p["hotspot_count"]) for p in points]

    assert periods("daily") == [("2024-12-31", 2), ("2025-01-01", 8), ("2025-01-06", 1)]
    # 31 Des 2024 hari Selasa: minggunya mulai Senin 30 Des.
    assert periods("weekly") == [("2024-12-30", 10), ("2025-01-06", 1)]
    assert periods("monthly") == [("2024-12-01", 2), ("2025-01-01", 9)]
    assert periods("yearly") == [("2024-01-01", 2), ("2025-01-01", 9)]
    assert periods("daily", province="riau") == [("2024-12-31", 2), ("2025-01-01", 8)]
    empty = dt.date(2030, 1, 1)
    assert periods("monthly", start=empty) == []
    assert analytics.province_summary(empty, None, "total_frp", "N") == []


def test_grid_bounds() -> None:
    for latitude, longitude in ((-6.2, 106.8), (0.5, 101.4), (5.9, 95.3)):
        bounds = grid_bounds(grid_id(latitude, longitude))
        assert bounds["lat_min"] <= latitude < bounds["lat_max"], bounds
        assert bounds["lon_min"] <= longitude < bounds["lon_max"], bounds


if __name__ == "__main__":
    # Kegagalan penyegaran cache memang disengaja di tes, lognya tidak perlu tampil.
    logging.disable(logging.CRITICAL)
    for test in (test_merge_episodes, test_snapshot, test_aggregation, test_grid_bounds):
        test()
        print(f"PASS {test.__name__}")
