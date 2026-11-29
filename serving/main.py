"""REST API serving layer.

Jalankan dari root repo::

    uvicorn serving.main:app --host 0.0.0.0 --port 8000

Swagger UI: http://localhost:8000/docs
"""
from fastapi import FastAPI, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse

from serving.errors import DataSourceUnavailable
from serving.routers import analytics, hotspots, system

app = FastAPI(
    title="API Pemantauan Hotspot Karhutla",
    description="Serving layer Kelompok 6: HBase untuk data operasional, Parquet untuk analitik.",
    version="1.0.0",
)

# API hanya baca dan tanpa kredensial, jadi semua origin boleh.
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["GET"])


@app.exception_handler(DataSourceUnavailable)
def data_source_unavailable(_: Request, error: DataSourceUnavailable):
    return JSONResponse(status_code=503, content={"detail": str(error)})


for module in (hotspots, analytics, system):
    app.include_router(module.router, prefix="/api/v1")
