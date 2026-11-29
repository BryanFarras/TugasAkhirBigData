from typing import Annotated

from fastapi import APIRouter, Query

from serving import hbase_repo
from serving.schemas import HotspotList

router = APIRouter(tags=["Operasional (HBase)"])

Limit = Annotated[int, Query(ge=1, le=1000, description="Jumlah maksimum titik api")]


def _listing(rows: list[dict]) -> dict:
    return {"count": len(rows), "data": rows}


@router.get("/hotspots/recent", response_model=HotspotList, summary="Titik api terbaru")
def recent_hotspots(
    limit: Limit = 50,
    grid_id: Annotated[str | None, Query(pattern=r"^g\d{6}$", examples=["g086113"])] = None,
):
    rows = hbase_repo.recent_in_grid(grid_id, limit) if grid_id else hbase_repo.recent(limit)
    return _listing(rows)


@router.get(
    "/alerts/critical",
    response_model=HotspotList,
    summary="Titik api darurat (confidence high dan FRP >= 20 MW)",
)
def critical_alerts(limit: Limit = 50):
    return _listing(hbase_repo.critical(limit))
