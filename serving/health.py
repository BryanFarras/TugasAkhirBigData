"""Pemeriksaan koneksi ke HBase, Kafka, Spark, dan tabel gold."""
import requests
from confluent_kafka import KafkaException
from confluent_kafka.admin import AdminClient

from serving import config, hbase_repo
from serving.errors import DataSourceUnavailable
from storage.hbase_sink import TABLES
from storage.serving_tables import GRID_PRIORITY, GRID_RISK, PROVINCE_DAILY

GOLD_TABLES = (PROVINCE_DAILY, GRID_RISK, GRID_PRIORITY)


def _status(ok: bool, detail: str) -> dict:
    return {"ok": ok, "detail": detail}


def check_hbase() -> dict:
    try:
        existing = {name.decode() for name in hbase_repo.run(lambda c: c.tables())}
    except DataSourceUnavailable as error:
        return _status(False, str(error))
    missing = sorted(set(TABLES) - existing)
    return _status(not missing, f"tabel belum ada: {', '.join(missing)}" if missing else "tersambung")


def check_kafka() -> dict:
    try:
        admin = AdminClient(
            {"bootstrap.servers": config.KAFKA_BOOTSTRAP, "log_level": 0},
        )
        topics = admin.list_topics(timeout=2).topics
    except KafkaException as error:
        return _status(False, str(error))
    if config.KAFKA_TOPIC not in topics:
        return _status(False, f"broker tersambung, topic {config.KAFKA_TOPIC} belum ada")
    return _status(True, f"topic {config.KAFKA_TOPIC} tersedia")


def check_spark() -> dict:
    # UI Spark hanya hidup selama ada aplikasi (job streaming) yang berjalan.
    try:
        response = requests.get(f"{config.SPARK_UI_URL}/api/v1/applications", timeout=1)
        response.raise_for_status()
        names = [app["name"] for app in response.json()]
    except (requests.RequestException, ValueError, KeyError):
        return _status(False, f"tidak ada aplikasi Spark di {config.SPARK_UI_URL}")
    return _status(bool(names), ", ".join(names) or "tidak ada aplikasi aktif")


def check_gold() -> dict:
    """Hasil batch layer: ketiga tabel gold ada dan berisi."""
    try:
        empty = [t for t in GOLD_TABLES if not hbase_repo.read_table(t, limit=1)]
        if empty:
            return _status(False, f"tabel kosong: {', '.join(empty)}; jalankan job batch")
        window_end = hbase_repo.read_table(GRID_PRIORITY, limit=1)[0]["window_end"]
    except DataSourceUnavailable as error:
        return _status(False, str(error))
    return _status(True, f"prioritas dihitung sampai {window_end}")


def report() -> dict:
    components = {
        "hbase": check_hbase(),
        "kafka": check_kafka(),
        "spark": check_spark(),
        "batch_gold": check_gold(),
    }
    healthy = all(component["ok"] for component in components.values())
    return {"status": "ok" if healthy else "degraded", "components": components}
