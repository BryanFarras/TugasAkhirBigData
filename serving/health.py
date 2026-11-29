"""Pemeriksaan koneksi ke HBase, Kafka, Spark, dan Parquet lake."""
import requests
from confluent_kafka import KafkaException
from confluent_kafka.admin import AdminClient

from serving import config, hbase_repo
from serving.errors import DataSourceUnavailable
from storage.hbase_sink import ALERT_TABLE, RECENT_TABLE, TABLE


def _status(ok: bool, detail: str) -> dict:
    return {"ok": ok, "detail": detail}


def check_hbase() -> dict:
    try:
        existing = {name.decode() for name in hbase_repo.run(lambda c: c.tables())}
    except DataSourceUnavailable as error:
        return _status(False, str(error))
    missing = sorted({TABLE, RECENT_TABLE, ALERT_TABLE} - existing)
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


def check_lake() -> dict:
    found = next(config.LAKE_PATH.rglob("*.parquet"), None) is not None
    return _status(found, "berisi data" if found else f"tidak ada file di {config.LAKE_PATH}")


def report() -> dict:
    components = {
        "hbase": check_hbase(),
        "kafka": check_kafka(),
        "spark": check_spark(),
        "parquet_lake": check_lake(),
    }
    healthy = all(component["ok"] for component in components.values())
    return {"status": "ok" if healthy else "degraded", "components": components}
