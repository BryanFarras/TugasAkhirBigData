"""Agregasi analitik dari Parquet lake, di-cache di memori selama beberapa detik."""
import datetime as dt
import math
import threading
import time

import pandas as pd
import pyarrow as pa

from serving import config
from serving.errors import DataSourceUnavailable
from storage.geo import UNMAPPED, cell_id, province_cells, provinces
from storage.hbase_sink import ALERT_CONFIDENCE, ALERT_MIN_FRP

_COLUMNS = ["grid_id", "latitude", "longitude", "acq_date", "confidence", "frp"]
_cache: tuple[float, pd.DataFrame] | None = None
_cache_lock = threading.Lock()


def _read_lake() -> pd.DataFrame:
    try:
        frame = pd.read_parquet(config.LAKE_PATH, columns=_COLUMNS)
    except (OSError, ValueError, pa.ArrowException) as error:
        raise DataSourceUnavailable(f"Parquet lake {config.LAKE_PATH}: {error}") from error
    if frame.empty:
        raise DataSourceUnavailable(f"Parquet lake {config.LAKE_PATH} masih kosong")
    # acq_date adalah kolom partisi, tipenya tergantung penulis lake.
    frame["acq_date"] = pd.to_datetime(frame["acq_date"].astype(str))
    frame["frp"] = frame["frp"].astype(float)
    frame["critical"] = (frame["confidence"] == ALERT_CONFIDENCE) & (frame["frp"] >= ALERT_MIN_FRP)
    cells = [
        cell_id(lat, lon) if math.isfinite(lat) and math.isfinite(lon) else None
        for lat, lon in zip(frame["latitude"], frame["longitude"])
    ]
    # groupby membuang nilai kosong, jadi titik di luar tabel referensi diberi label.
    frame["provinsi"] = pd.Series(cells, index=frame.index).map(province_cells()).fillna(UNMAPPED)
    islands = {name: attributes["pulau"] for name, attributes in provinces().items()}
    frame["pulau"] = frame["provinsi"].map(islands).fillna(UNMAPPED)
    return frame


def _hotspots() -> pd.DataFrame:
    global _cache
    with _cache_lock:
        if _cache is None or time.monotonic() - _cache[0] > config.ANALYTICS_TTL_SECONDS:
            frame = _read_lake()
            _cache = (time.monotonic(), frame)
        return _cache[1]


def _filtered(start: dt.date | None, end: dt.date | None) -> pd.DataFrame:
    frame = _hotspots()
    if start:
        frame = frame[frame["acq_date"] >= pd.Timestamp(start)]
    if end:
        frame = frame[frame["acq_date"] <= pd.Timestamp(end)]
    return frame


def _aggregate(frame: pd.DataFrame, keys: list[str], **extra) -> pd.DataFrame:
    return frame.groupby(keys, as_index=False).agg(
        hotspot_count=("frp", "size"),
        critical_count=("critical", "sum"),
        total_frp=("frp", "sum"),
        avg_frp=("frp", "mean"),
        max_frp=("frp", "max"),
        **extra,
    ).round({"total_frp": 2, "avg_frp": 2, "max_frp": 2})


def province_summary(start: dt.date | None, end: dt.date | None, sort_by: str) -> list[dict]:
    summary = _aggregate(
        _filtered(start, end), ["provinsi", "pulau"], active_grids=("grid_id", "nunique")
    )
    return summary.sort_values(sort_by, ascending=False).to_dict(orient="records")


def trends(
    start: dt.date | None, end: dt.date | None, granularity: str, province: str | None
) -> list[dict]:
    frame = _filtered(start, end)
    if province:
        frame = frame[frame["provinsi"].str.casefold() == province.casefold()]
    period = frame["acq_date"]
    if granularity == "weekly":
        # Awal minggu = Senin.
        period = period - pd.to_timedelta(period.dt.weekday, unit="D")
    points = _aggregate(frame.assign(period_start=period.dt.date), ["period_start"])
    return points.to_dict(orient="records")
