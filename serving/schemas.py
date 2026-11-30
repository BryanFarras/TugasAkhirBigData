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


class ClusterAlert(BaseModel):
    grid_id: str
    window_start: str
    window_end: str
    hotspot_count: int
    total_frp: float
    max_frp: float
    provinsi: str | None = None


class ClusterAlertList(BaseModel):
    count: int
    data: list[ClusterAlert]


class Coverage(BaseModel):
    first_date: dt.date
    last_date: dt.date
    hotspot_count: int
    satellites: list[str]
    provinces: list[str]


class ProvinceSummary(BaseModel):
    provinsi: str
    pulau: str
    hotspot_count: int
    critical_count: int
    total_frp: float
    avg_frp: float
    max_frp: float
    active_days: int
    wilayah_gambut: str | None = None
    luas_gambut_ha: float | None = None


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
    granularity: Literal["daily", "weekly", "monthly", "yearly"]
    count: int
    data: list[TrendPoint]


class GridCell(BaseModel):
    grid_id: str
    lat_min: float
    lon_min: float
    lat_max: float
    lon_max: float


class GridRisk(GridCell):
    hotspot_count: int
    critical_count: int
    total_frp: float
    max_frp: float
    active_years: int
    percentile: float
    tingkat_rawan: str


class GridRiskList(BaseModel):
    count: int
    data: list[GridRisk]


class PriorityItem(GridCell):
    priority_rank: int
    provinsi: str
    alert_level: str
    score: float
    hotspot_count: int
    critical_count: int
    total_frp: float
    max_frp: float
    wilayah_gambut: str | None = None
    luas_gambut_ha: float | None = None
    has_peat_data: bool
    helicopters: int
    ground_crews: int
    water_liters: int


class PriorityLevel(BaseModel):
    name: str
    min_score: float
    helicopters: int
    ground_crews: int
    water_liters: int


class PriorityList(BaseModel):
    window_start: dt.date
    window_end: dt.date
    weights: dict[str, float]
    levels: list[PriorityLevel]
    count: int
    data: list[PriorityItem]


class ComponentStatus(BaseModel):
    ok: bool
    detail: str


class Health(BaseModel):
    status: Literal["ok", "degraded"]
    components: dict[str, ComponentStatus]
