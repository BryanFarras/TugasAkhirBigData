from typing import Annotated

from fastapi import APIRouter, Query

from serving import analytics
from serving.schemas import GridRiskList, PriorityList

router = APIRouter(tags=["Kerawanan dan prioritas (batch layer)"])


@router.get("/grids/risk", response_model=GridRiskList, summary="Kerawanan historis per grid")
def grid_risk():
    rows = analytics.grid_risk()
    return {"count": len(rows), "data": rows}


@router.get(
    "/priority",
    response_model=PriorityList,
    summary="Prioritas penanganan grid (heuristik kelompok)",
)
def priority(top_n: Annotated[int, Query(ge=1, le=500)] = 10):
    return analytics.priority(top_n)
