import datetime as dt
from typing import Annotated, Literal

from fastapi import APIRouter, Depends, HTTPException, Query

from serving import analytics
from serving.schemas import Coverage, ProvinceList, TrendList

router = APIRouter(prefix="/analytics", tags=["Analitik (batch layer)"])

SortBy = Literal["total_frp", "hotspot_count", "critical_count", "max_frp", "avg_frp"]
# Bawaan S-NPP saja: NOAA-20 baru ada sejak 2018, jadi gabungan keduanya tidak sebanding
# antar tahun.
Satellite = Annotated[
    Literal["N", "N20", "all"], Query(description="N = Suomi NPP, N20 = NOAA-20")
]


def date_range(start_date: dt.date | None = None, end_date: dt.date | None = None):
    if start_date and end_date and start_date > end_date:
        raise HTTPException(422, "start_date tidak boleh setelah end_date")
    return start_date, end_date


Dates = Annotated[tuple, Depends(date_range)]


@router.get("/coverage", response_model=Coverage, summary="Rentang data yang tersedia")
def coverage():
    return analytics.coverage()


@router.get("/provinces", response_model=ProvinceList, summary="Agregasi per provinsi")
def provinces(dates: Dates, sort_by: SortBy = "total_frp", satellite: Satellite = "N"):
    rows = analytics.province_summary(*dates, sort_by, satellite)
    return {"count": len(rows), "data": rows}


@router.get("/trends", response_model=TrendList, summary="Tren harian sampai tahunan")
def trends(
    dates: Dates,
    granularity: Literal["daily", "weekly", "monthly", "yearly"] = "daily",
    provinsi: str | None = None,
    satellite: Satellite = "N",
):
    rows = analytics.trends(*dates, granularity, provinsi, satellite)
    return {"granularity": granularity, "count": len(rows), "data": rows}
