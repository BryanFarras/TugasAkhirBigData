"""Bentuk respons API; ikut tampil di Swagger UI."""
import datetime as dt
from typing import Literal

from pydantic import BaseModel


class Hotspot(BaseModel):
    hotspot_id: str
    grid_id: str
    latitude: float | None = None
    longitude: float | None = None
    bright_ti4: float | None = None
    bright_ti5: float | None = None
    scan: float | None = None
    track: float | None = None
    acq_date: str
    acq_time: str
    satellite: str | None = None
    confidence: str
    frp: float
    daynight: str | None = None
    source_type: int | None = None
    is_critical: bool
    provinsi: str | None = None
    pulau: str | None = None
    wilayah_gambut: str | None = None
    luas_gambut_ha: float | None = None


class HotspotList(BaseModel):
    count: int
    data: list[Hotspot]


class ProvinceSummary(BaseModel):
    provinsi: str
    pulau: str
    hotspot_count: int
    critical_count: int
    total_frp: float
    avg_frp: float
    max_frp: float
    active_grids: int


class ProvinceList(BaseModel):
    count: int
    data: list[ProvinceSummary]


class TrendPoint(BaseModel):
    period_start: dt.date
    hotspot_count: int
    critical_count: int
    total_frp: float
    avg_frp: float
    max_frp: float


class TrendList(BaseModel):
    granularity: Literal["daily", "weekly"]
    count: int
    data: list[TrendPoint]


class ComponentStatus(BaseModel):
    ok: bool
    detail: str


class Health(BaseModel):
    status: Literal["ok", "degraded"]
    components: dict[str, ComponentStatus]
