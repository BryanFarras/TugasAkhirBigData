"""Simulator feed satelit: memutar ulang arsip FIRMS asli ke Kafka menurut urutan akuisisi.

    python -m ingestion.kafka_producer --start 2023-10-01 --end 2023-10-03 --rate 100

Tiap pesan adalah JSON berisi kolom CSV FIRMS apa adanya (teks) ditambah
``produced_at`` (milidetik epoch) untuk mengukur latensi. Key pesan adalah ``grid_id``,
jadi deteksi dari satu sel selalu masuk partisi yang sama.
"""
import argparse
import csv
import datetime as dt
import json
import sys
import time
from pathlib import Path

from confluent_kafka import Producer

from storage.geo import grid_id

ROOT = Path(__file__).resolve().parents[1]
RAW_DIR = ROOT / "data/raw/firms"
TOPIC = "hotspot-stream"


def load_records(start: dt.date, end: dt.date) -> list[dict]:
    """Baris arsip dalam rentang tanggal (inklusif), terurut menurut waktu akuisisi."""
    first, last = start.isoformat(), end.isoformat()
    records = []
    for year in range(start.year, end.year + 1):
        for path in sorted(RAW_DIR.glob(f"*_{year}_Indonesia.csv")):
            with path.open(newline="") as handle:
                records.extend(
                    row for row in csv.DictReader(handle) if first <= row["acq_date"] <= last
                )
    records.sort(key=lambda r: (r["acq_date"], r["acq_time"].zfill(4), r["satellite"]))
    return records


def message_key(record: dict) -> str | None:
    try:
        return grid_id(float(record["latitude"]), float(record["longitude"]))
    except (KeyError, TypeError, ValueError, OverflowError):
        return None  # baris rusak tetap dikirim; streaming yang menolaknya


def replay(records, topic: str = TOPIC, rate: float = 100.0, bootstrap: str = "localhost:9092"):
    """Kirim ``records`` dengan laju tetap; kembalikan ringkasan pengiriman."""
    producer = Producer({
        "bootstrap.servers": bootstrap,
        "enable.idempotence": True,  # acks=all dan tanpa duplikat akibat retry
        "linger.ms": 5,
    })
    delivered, failures = 0, []

    def on_delivery(error, _message):
        nonlocal delivered
        if error is None:
            delivered += 1
        else:
            failures.append(str(error))

    started = time.monotonic()
    sent = 0
    for record in records:
        delay = started + sent / rate - time.monotonic()
        if delay > 0:
            producer.poll(delay)
        payload = json.dumps({**record, "produced_at": int(time.time() * 1000)})
        while True:
            try:
                producer.produce(
                    topic, key=message_key(record), value=payload, on_delivery=on_delivery
                )
                break
            except BufferError:  # antrean lokal penuh
                producer.poll(0.5)
        producer.poll(0)
        sent += 1
    unflushed = producer.flush(60)
    elapsed = time.monotonic() - started
    return {
        "sent": sent,
        "delivered": delivered,
        "failed": len(failures) + unflushed,
        "seconds": round(elapsed, 1),
        "messages_per_second": round(sent / elapsed, 1) if elapsed else 0.0,
        "first_error": failures[0] if failures else None,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--start", type=dt.date.fromisoformat, default=dt.date(2023, 10, 1))
    parser.add_argument("--end", type=dt.date.fromisoformat, default=dt.date(2023, 10, 3))
    parser.add_argument("--rate", type=float, default=100.0, help="pesan per detik")
    parser.add_argument("--limit", type=int, help="hanya N baris pertama")
    parser.add_argument("--topic", default=TOPIC)
    parser.add_argument("--bootstrap", default="localhost:9092")
    args = parser.parse_args()
    if args.rate <= 0:
        parser.error("--rate harus lebih dari 0")

    records = load_records(args.start, args.end)[: args.limit]
    if not records:
        sys.exit(f"Tidak ada data. Cek rentang tanggal dan isi {RAW_DIR}.")
    print(f"Mengirim {len(records):,} deteksi ke {args.topic} pada {args.rate:g} pesan/detik")
    summary = replay(records, args.topic, args.rate, args.bootstrap)
    print(json.dumps(summary))
    if summary["failed"] or summary["delivered"] != summary["sent"]:
        sys.exit(1)


if __name__ == "__main__":
    main()
