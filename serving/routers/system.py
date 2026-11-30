from fastapi import APIRouter

from serving import health
from serving.schemas import Health

router = APIRouter(tags=["Sistem"])


@router.get("/health", response_model=Health, summary="Status HBase, Kafka, Spark, dan tabel gold")
def health_check():
    return health.report()
