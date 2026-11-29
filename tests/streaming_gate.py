"""Gerbang speed layer: kirim = tersimpan, crash tanpa hilang atau dobel, dan latensi.

    python -m tests.streaming_gate

Memakai topic, tabel (awalan ``gate_``), dan folder HDFS sendiri, jadi data asli tidak
tersentuh. Perlu stack compose menyala dan arsip FIRMS di ``data/raw/firms``.
Nilai yang diharapkan dihitung ulang di Python, terpisah dari kode Spark.
"""
import collections
import datetime as dt
import hashlib
import json
import statistics
import subprocess
import sys
import threading
import time

import happybase
from confluent_kafka import Consumer, Producer

from ingestion.kafka_producer import load_records, replay
from storage.hbase_sink import (
    ALERT_TABLE, CLUSTER_MIN_FRP, CLUSTER_TABLE, RECENT_TABLE, TABLE, TABLES,
)

PREFIX = "gate_"
TOPIC, DLQ_TOPIC = "gate-hotspot", "gate-dlq"
ROOT_PATH = "hdfs://namenode:8020/gate"
JOB = "gate-streaming"
MAIN_ROWS, LATENCY_ROWS, RESENT = 6000, 1500, 500
failures = []


def check(name: str, condition: bool, detail: str = "") -> None:
    print(f"{'PASS' if condition else 'FAIL'} {name} {detail}", flush=True)
    if not condition:
        failures.append(name)


def run(*command: str, ok_to_fail: bool = False) -> str:
    result = subprocess.run(command, capture_output=True, text=True)
    if result.returncode and not ok_to_fail:
        sys.exit(f"Perintah gagal: {' '.join(command)}\n{result.stderr[-2000:]}")
    return result.stdout + result.stderr


def kafka_topics(*args: str) -> None:
    run("docker", "exec", "kafka", "kafka-topics", "--bootstrap-server", "localhost:9092", *args)


def hbase() -> happybase.Connection:
    return happybase.Connection("localhost", 9090, timeout=60_000)


def cleanup() -> None:
    run("docker", "rm", "-f", JOB, ok_to_fail=True)
    for topic in (TOPIC, DLQ_TOPIC):
        kafka_topics("--delete", "--if-exists", "--topic", topic)
    connection = hbase()
    for name in TABLES:
        if (PREFIX + name).encode() in connection.tables():
            connection.delete_table(PREFIX + name, disable=True)
    connection.close()
    run("docker", "exec", "namenode", "hdfs", "dfs", "-rm", "-r", "-f", "-skipTrash", "/gate")


def start_job() -> None:
    run("docker", "rm", "-f", JOB, ok_to_fail=True)
    run("docker", "compose", "run", "-d", "--no-deps", "--name", JOB, "spark",
        "spark-submit", "--driver-memory", "2g", "streaming/spark_streaming.py",
        "--topic", TOPIC, "--dlq-topic", DLQ_TOPIC, "--table-prefix", PREFIX,
        "--data-root", ROOT_PATH)
    wait_for("job streaming siap", lambda: "READY" in run("docker", "logs", JOB), 120)


def wait_for(what: str, condition, timeout: float) -> None:
    deadline = time.monotonic() + timeout
    while not condition():
        if time.monotonic() > deadline:
            print(run("docker", "logs", "--tail", "60", JOB, ok_to_fail=True))
            sys.exit(f"Waktu habis menunggu: {what}")
        time.sleep(1)


def column(table: str, name: str) -> list[str]:
    connection = hbase()
    key = f"d:{name}".encode()
    values = [
        data[key].decode()
        for _, data in connection.table(PREFIX + table).scan(columns=[key], batch_size=2000)
    ]
    connection.close()
    return values


def expected_id(record: dict) -> str:
    latitude, longitude = float(record["latitude"]), float(record["longitude"])
    grid = f"g{int(latitude // 1) + 90:03d}{int(longitude // 1):03d}"
    reversed_date = 99999999 - int(record["acq_date"].replace("-", ""))
    digest = hashlib.sha1(f"{record['latitude']},{record['longitude']}".encode()).hexdigest()[:12]
    return f"{grid}#{reversed_date}#{record['acq_time'].zfill(4)}#{record['satellite']}-{digest}"


def expected_clusters(unique: dict) -> dict:
    """(awal window, grid) -> total FRP, untuk window dengan total di atas ambang."""
    totals = collections.defaultdict(float)
    for hotspot_id, record in unique.items():
        if record["type"] != "0":
            continue
        clock = record["acq_time"].zfill(4)
        moment = dt.datetime.fromisoformat(f"{record['acq_date']}T{clock[:2]}:{clock[2:]}")
        latest = moment - dt.timedelta(minutes=moment.minute % 2)
        for step in range(5):  # window 10 menit bergeser 2 menit
            window = latest - dt.timedelta(minutes=2 * step)
            totals[(str(window), hotspot_id.split("#")[0])] += float(record["frp"])
    return {key: total for key, total in totals.items() if round(total, 2) > CLUSTER_MIN_FRP}


def verify(label: str, sent: list[dict]) -> None:
    unique = {expected_id(r): r for r in sent}
    stored = column(TABLE, "hotspot_id")
    check(f"{label}: hotspot di HBase sama persis dengan yang dikirim",
          len(stored) == len(unique) and set(stored) == set(unique),
          f"({len(stored):,} tersimpan, {len(unique):,} dikirim)")
    recent = len(column(RECENT_TABLE, "hotspot_id"))
    check(f"{label}: indeks terbaru lengkap", recent == len(unique), f"({recent:,})")
    critical = {i for i, r in unique.items()
                if r["type"] == "0" and r["confidence"] == "h" and float(r["frp"]) >= 20}
    alerts = column(ALERT_TABLE, "hotspot_id")
    check(f"{label}: alert titik sesuai aturan", set(alerts) == critical and len(alerts) == len(critical),
          f"({len(alerts)} dari {len(critical)})")

    wanted = expected_clusters(unique)
    connection = hbase()
    actual = {
        (d[b"d:window_start"].decode(), d[b"d:grid_id"].decode()): float(d[b"d:total_frp"])
        for _, d in connection.table(PREFIX + CLUSTER_TABLE).scan(batch_size=2000)
    }
    connection.close()
    wrong = [k for k in wanted.keys() & actual.keys() if abs(wanted[k] - actual[k]) > 0.05]
    check(f"{label}: alert klaster sama dengan hitungan ulang",
          actual.keys() == wanted.keys() and not wrong,
          f"({len(actual)} dari {len(wanted)}; total beda: {len(wrong)})")


def bronze_counts() -> tuple[int, int]:
    output = run("docker", "exec", "spark", "spark-submit", "tests/count_bronze.py",
                 f"{ROOT_PATH}/bronze/hotspot")
    line = next(l for l in output.splitlines() if l.startswith("BRONZE "))
    return int(line.split()[1]), int(line.split()[2])


def read_dead_letters() -> list[dict]:
    consumer = Consumer({"bootstrap.servers": "localhost:9092", "group.id": f"gate-{time.time()}",
                         "auto.offset.reset": "earliest"})
    consumer.subscribe([DLQ_TOPIC])
    letters, idle_since = [], time.monotonic()
    while time.monotonic() - idle_since < 8:
        message = consumer.poll(1)
        if message is not None and message.error() is None:
            letters.append(json.loads(message.value()))
            idle_since = time.monotonic()
    consumer.close()
    return letters


def metrics() -> list[dict]:
    return [json.loads(line[7:]) for line in run("docker", "logs", JOB).splitlines()
            if line.startswith("METRIC ")]


def main() -> None:
    records = load_records(dt.date(2023, 10, 1), dt.date(2023, 10, 5))
    if len(records) < MAIN_ROWS + LATENCY_ROWS:
        sys.exit(f"Data kurang: {len(records)} baris")
    main_rows = records[:MAIN_ROWS]
    template = main_rows[0]
    bad = [
        {**template, "frp": "abc"}, {**template, "latitude": "50.0"},
        {**template, "acq_time": "9999"}, {**template, "frp": "-5"},
    ]
    mixed = list(main_rows)
    for position, row in zip((100, 1500, 3500, 5500), bad):
        mixed.insert(position, row)

    cleanup()
    try:
        kafka_topics("--create", "--topic", TOPIC, "--partitions", "3")
        kafka_topics("--create", "--topic", DLQ_TOPIC, "--partitions", "1")
        start_job()

        print("== Fase 1: kirim sambil job dimatikan paksa di tengah jalan", flush=True)
        summary = {}
        sender = threading.Thread(target=lambda: summary.update(replay(mixed, TOPIC, rate=150)))
        sender.start()
        raw = Producer({"bootstrap.servers": "localhost:9092"})
        raw.produce(TOPIC, value=b"ini bukan json")
        raw.flush(10)
        wait_for("sebagian data tersimpan", lambda: len(column(TABLE, "hotspot_id")) > 1500, 120)
        before_kill = len(column(TABLE, "hotspot_id"))
        run("docker", "kill", "--signal", "KILL", JOB)
        print(f"   SIGKILL saat {before_kill:,} baris tersimpan", flush=True)
        time.sleep(5)
        restarted = time.monotonic()
        start_job()
        sender.join()
        check("producer: semua pesan terkirim",
              summary["delivered"] == len(mixed) and not summary["failed"], str(summary))
        wait_for("semua baris tersimpan",
                 lambda: len(column(TABLE, "hotspot_id")) >= MAIN_ROWS, 180)
        print(f"   tuntas {time.monotonic() - restarted:.0f} detik setelah restart", flush=True)
        time.sleep(10)
        verify("setelah crash", main_rows)
        total, unique = bronze_counts()
        check("setelah crash: bronze tanpa hilang dan tanpa dobel",
              total == unique == MAIN_ROWS, f"(total {total:,}, unik {unique:,})")

        letters = {l["source"]: l["reason"] for l in read_dead_letters()}
        reasons = sorted(collections.Counter(letters.values()).items())
        check("pesan rusak masuk DLQ beserta alasan", len(letters) == len(bad) + 1, str(reasons))

        print("== Fase 2: kirim ulang data lama (duplikat), lalu ukur latensi", flush=True)
        replay(main_rows[-RESENT:], TOPIC, rate=500)
        time.sleep(15)
        seen = len(metrics())
        fresh = records[MAIN_ROWS:MAIN_ROWS + LATENCY_ROWS]
        replay(fresh, TOPIC, rate=100)
        expected_total = MAIN_ROWS + LATENCY_ROWS
        wait_for("data latensi tersimpan",
                 lambda: len(column(TABLE, "hotspot_id")) >= expected_total, 120)
        time.sleep(10)
        verify("setelah duplikat", main_rows + fresh)
        total, unique = bronze_counts()
        check("bronze: duplikat lintas batch tercatat untuk dibuang batch layer",
              unique == expected_total and total == expected_total + RESENT,
              f"(total {total:,}, unik {unique:,})")

        steady = [m for m in metrics()[seen:] if m["latency_ms_median"] is not None]
        medians = [m["latency_ms_median"] for m in steady]
        worst = sorted(m["latency_ms_max"] for m in steady)
        p95 = worst[int(0.95 * (len(worst) - 1))]
        print(f"LATENCY 100 pesan/detik, {len(steady)} batch: median {statistics.median(medians):.0f} ms, "
              f"p95 terburuk-per-batch {p95} ms, maksimum {worst[-1]} ms", flush=True)
        check("latensi median kirim -> HBase di bawah 3 detik", statistics.median(medians) < 3000)
    finally:
        if "--keep" not in sys.argv:
            cleanup()
    print("GATE FAIL " + ", ".join(failures) if failures else "GATE PASS streaming")
    sys.exit(bool(failures))


if __name__ == "__main__":
    main()
