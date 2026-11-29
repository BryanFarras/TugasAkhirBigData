"""Konfigurasi serving layer. Semua nilai bisa diganti lewat environment variable."""
import os
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]

HBASE_HOST = os.getenv("HBASE_HOST", "localhost")
HBASE_PORT = int(os.getenv("HBASE_PORT", "9090"))
HBASE_POOL_SIZE = int(os.getenv("HBASE_POOL_SIZE", "8"))
HBASE_TIMEOUT_MS = int(os.getenv("HBASE_TIMEOUT_MS", "10000"))

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "hotspot-stream")
SPARK_UI_URL = os.getenv("SPARK_UI_URL", "http://localhost:4040")

LAKE_PATH = Path(os.getenv("LAKE_PATH", ROOT / "data/lake/hotspot"))
REF_GRID_PATH = Path(os.getenv("REF_GRID_PATH", ROOT / "data/ref_grid_provinsi.csv"))
ANALYTICS_TTL_SECONDS = float(os.getenv("ANALYTICS_TTL_SECONDS", "30"))
