"""REST API serving layer.

Jalankan dari root repo::

    uvicorn serving.main:app --host 0.0.0.0 --port 8000

Swagger UI: http://localhost:8000/docs
"""
import threading
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse

from serving import analytics as gold
from serving.errors import DataSourceUnavailable
from serving.routers import analytics, hotspots, planning, system


@asynccontextmanager
async def lifespan(_: FastAPI):
    # Di thread terpisah: API tetap start walaupun HBase atau tabel gold belum siap.
    threading.Thread(target=gold.warm_up, daemon=True).start()
    yield


app = FastAPI(
    title="API Pemantauan Hotspot Karhutla",
    description="Serving layer Kelompok 6 di atas HBase: data operasional dari speed layer, "
    "analitik dan prioritas dari tabel gold batch layer.",
    version="1.0.0",
    lifespan=lifespan,
)

# API hanya baca dan tanpa kredensial, jadi semua origin boleh.
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["GET"])


@app.exception_handler(DataSourceUnavailable)
def data_source_unavailable(_: Request, error: DataSourceUnavailable):
    return JSONResponse(status_code=503, content={"detail": str(error)})


for module in (hotspots, analytics, planning, system):
    app.include_router(module.router, prefix="/api/v1")
