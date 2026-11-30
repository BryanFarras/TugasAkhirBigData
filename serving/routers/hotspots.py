from typing import Annotated

from fastapi import APIRouter, Depends, HTTPException, Query

from serving import hbase_repo
from serving.schemas import ClusterAlertList, HotspotList
from storage.geo import UNMAPPED, provinces

router = APIRouter(tags=["Operasional (HBase)"])

Limit = Annotated[int, Query(ge=1, le=5000, description="Jumlah maksimum baris")]


def known_province(provinsi: str | None = None) -> str | None:
    if provinsi is not None and provinsi != UNMAPPED and provinsi not in provinces():
        raise HTTPException(422, f"provinsi tidak dikenal: {provinsi}")
    return provinsi


Province = Annotated[str | None, Depends(known_province)]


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
    summary="Titik api darurat (confidence high, FRP >= 20 MW, kebakaran vegetasi)",
)
def critical_alerts(province: Province, limit: Limit = 50):
    return _listing(hbase_repo.critical(limit, province))


@router.get(
    "/alerts/clusters",
    response_model=ClusterAlertList,
    summary="Klaster: total FRP > 100 MW per grid dalam window 10 menit",
)
def cluster_alerts(province: Province, limit: Annotated[int, Query(ge=1, le=200)] = 20):
    return _listing(hbase_repo.cluster_alerts(limit, province))
