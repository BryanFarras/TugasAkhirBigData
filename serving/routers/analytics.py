import datetime as dt
from typing import Literal

from fastapi import APIRouter

from serving import analytics
from serving.schemas import ProvinceList, TrendList

router = APIRouter(prefix="/analytics", tags=["Analitik (Parquet)"])

SortBy = Literal["total_frp", "hotspot_count", "critical_count", "max_frp", "avg_frp"]


@router.get("/provinces", response_model=ProvinceList, summary="Agregasi per provinsi")
def provinces(
    start_date: dt.date | None = None,
    end_date: dt.date | None = None,
    sort_by: SortBy = "total_frp",
):
    rows = analytics.province_summary(start_date, end_date, sort_by)
    return {"count": len(rows), "data": rows}


@router.get("/trends", response_model=TrendList, summary="Tren harian atau mingguan")
def trends(
    start_date: dt.date | None = None,
    end_date: dt.date | None = None,
    granularity: Literal["daily", "weekly"] = "daily",
    provinsi: str | None = None,
):
    rows = analytics.trends(start_date, end_date, granularity, provinsi)
    return {"granularity": granularity, "count": len(rows), "data": rows}
