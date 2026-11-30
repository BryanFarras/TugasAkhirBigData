"""Analitik historis dari tabel gold HBase (hasil job batch ``storage/build_batch.py``).

Tabel harian dibaca utuh sekali lalu disimpan di memori. Setelah kedaluwarsa, data lama
tetap melayani request sementara salinan baru dibaca di latar belakang.
"""
import datetime as dt
import logging
import threading
import time

import pandas as pd

from serving import config, hbase_repo
from serving.errors import DataSourceUnavailable
from storage.geo import grid_bounds, provinces
from storage.priority_rules import (
    PRIORITY_LEVELS, WEIGHT_DENSITY, WEIGHT_PEAK_FRP, WEIGHT_PEAT,
)
from storage.serving_tables import GRID_PRIORITY, GRID_RISK, PROVINCE_DAILY

log = logging.getLogger(__name__)


class Snapshot:
    """Cache satu hasil baca dengan penyegaran di latar belakang."""

    def __init__(self, loader, ttl: float):
        self._loader, self._ttl = loader, ttl
        self._lock = threading.Lock()
        self._value, self._loaded_at, self._refreshing = None, 0.0, False

    def get(self):
        with self._lock:
            if self._value is None:
                # Pemuatan pertama ditunggu; request lain antre di lock yang sama.
                self._value, self._loaded_at = self._loader(), time.monotonic()
            elif not self._refreshing and time.monotonic() - self._loaded_at > self._ttl:
                self._refreshing = True
                threading.Thread(target=self._refresh, daemon=True).start()
            return self._value

    def _refresh(self) -> None:
        try:
            value = self._loader()
        except Exception:
            log.exception("Gagal menyegarkan data gold; salinan lama tetap dipakai")
            value = None
        with self._lock:
            if value is not None:
                self._value = value
            # Waktu dimajukan juga saat gagal, supaya HBase mati tidak dibaca tiap request.
            self._loaded_at, self._refreshing = time.monotonic(), False


def _gold_rows(table: str) -> list[dict]:
    rows = hbase_repo.read_table(table)
    if not rows:
        raise DataSourceUnavailable(f"Tabel {table} masih kosong; jalankan job batch")
    return rows


def _load_daily() -> pd.DataFrame:
    frame = pd.DataFrame(_gold_rows(PROVINCE_DAILY))
    frame["acq_date"] = pd.to_datetime(frame["acq_date"])
    return frame.astype({
        "hotspot_count": int, "critical_count": int, "total_frp": float, "max_frp": float,
    })


def _load_risk() -> list[dict]:
    return [{**row, **grid_bounds(row["grid_id"])} for row in _gold_rows(GRID_RISK)]


daily = Snapshot(_load_daily, config.ANALYTICS_TTL_SECONDS)
risk = Snapshot(_load_risk, config.ANALYTICS_TTL_SECONDS)


def warm_up() -> None:
    """Muat cache saat API start, supaya request pertama tidak menunggu."""
    for snapshot in (daily, risk):
        try:
            snapshot.get()
        except DataSourceUnavailable as error:
            log.warning("Cache gold belum bisa dimuat: %s", error)


def coverage() -> dict:
    frame = daily.get()
    return {
        "first_date": frame["acq_date"].min().date(),
        "last_date": frame["acq_date"].max().date(),
        "hotspot_count": int(frame["hotspot_count"].sum()),
        "satellites": sorted(frame["satellite"].unique()),
        "provinces": sorted(frame["provinsi"].unique()),
    }


def _filtered(start: dt.date | None, end: dt.date | None, satellite: str) -> pd.DataFrame:
    frame = daily.get()
    if satellite != "all":
        frame = frame[frame["satellite"] == satellite]
    if start:
        frame = frame[frame["acq_date"] >= pd.Timestamp(start)]
    if end:
        frame = frame[frame["acq_date"] <= pd.Timestamp(end)]
    return frame


def _aggregate(frame: pd.DataFrame, keys: list[str], **extra) -> pd.DataFrame:
    result = frame.groupby(keys, as_index=False).agg(
        hotspot_count=("hotspot_count", "sum"),
        critical_count=("critical_count", "sum"),
        total_frp=("total_frp", "sum"),
        max_frp=("max_frp", "max"),
        **extra,
    )
    result["avg_frp"] = result["total_frp"] / result["hotspot_count"]
    return result.round({"total_frp": 2, "avg_frp": 2, "max_frp": 2})


def province_summary(
    start: dt.date | None, end: dt.date | None, sort_by: str, satellite: str
) -> list[dict]:
    summary = _aggregate(
        _filtered(start, end, satellite), ["provinsi", "pulau"],
        active_days=("acq_date", "nunique"),
    ).sort_values([sort_by, "provinsi"], ascending=[False, True])
    reference = provinces()
    rows = summary.to_dict(orient="records")
    for row in rows:
        attributes = reference.get(row["provinsi"], {})
        row["wilayah_gambut"] = attributes.get("wilayah_gambut")
        row["luas_gambut_ha"] = attributes.get("luas_gambut_ha")
    return rows


def trends(
    start: dt.date | None, end: dt.date | None, granularity: str, province: str | None,
    satellite: str,
) -> list[dict]:
    frame = _filtered(start, end, satellite)
    if province:
        frame = frame[frame["provinsi"].str.casefold() == province.casefold()]
    period = frame["acq_date"]
    if granularity == "weekly":
        # Awal minggu = Senin.
        period = period - pd.to_timedelta(period.dt.weekday, unit="D")
    elif granularity == "monthly":
        period = period.dt.to_period("M").dt.start_time
    elif granularity == "yearly":
        period = period.dt.to_period("Y").dt.start_time
    points = _aggregate(frame.assign(period_start=period.dt.date), ["period_start"])
    return points.to_dict(orient="records")


def grid_risk() -> list[dict]:
    return risk.get()


def priority(top_n: int) -> dict:
    # Hanya puluhan baris dan rowkey sudah urutan peringkat, jadi dibaca langsung.
    items = hbase_repo.read_table(GRID_PRIORITY, limit=top_n)
    if not items:
        raise DataSourceUnavailable(f"Tabel {GRID_PRIORITY} masih kosong; jalankan job batch")
    for item in items:
        item.update(grid_bounds(item["grid_id"]))
    return {
        "window_start": items[0]["window_start"],
        "window_end": items[0]["window_end"],
        "weights": {
            "kepadatan": WEIGHT_DENSITY, "frp_puncak": WEIGHT_PEAK_FRP, "gambut": WEIGHT_PEAT,
        },
        "levels": [
            dict(zip(("name", "min_score", "helicopters", "ground_crews", "water_liters"), level))
            for level in PRIORITY_LEVELS
        ],
        "count": len(items),
        "data": items,
    }
