#!/usr/bin/env python3
"""
Big Data Final Project — Milestone 1 (Feature 2)
Script: kafka_producer.py
Purpose: High-performance satellite telemetry feed simulator reading NASA FIRMS
         VIIRS hotspot data and streaming JSON records to Kafka topic 'hotspot-stream'.

Features:
  - Preserves exact 14-column schema matching downstream Speed Layer contract.
  - Partitions deterministically by 'grid_id' (spatial key) to preserve cell ordering.
  - Configurable rate control (50-200 msg/s, or 0 for unthrottled burst mode).
  - Real-time throughput metrics, partition distribution tracking, and error handling.
  - Graceful shutdown on SIGINT/SIGTERM with producer queue flushing.
"""

import argparse
import csv
import json
import os
import signal
import sys
import time
from typing import Dict, Any, Optional

try:
    from confluent_kafka import Producer, KafkaError
    HAS_CONFLUENT_KAFKA = True
except ImportError:
    HAS_CONFLUENT_KAFKA = False
    try:
        from kafka import KafkaProducer
        HAS_KAFKA_PYTHON = True
    except ImportError:
        HAS_KAFKA_PYTHON = False


class TelemetryProducer:
    def __init__(
        self,
        bootstrap_servers: str,
        topic: str,
        file_path: str,
        rate: float,
        max_messages: Optional[int] = None,
        loop: bool = False,
        verbose: bool = False,
    ):
        self.bootstrap_servers = bootstrap_servers
        self.topic = topic
        self.file_path = file_path
        self.rate = rate
        self.max_messages = max_messages
        self.loop = loop
        self.verbose = verbose

        self.running = True
        self.total_sent = 0
        self.total_delivered = 0
        self.total_errors = 0
        self.total_bytes = 0
        self.partition_stats: Dict[int, int] = {}
        self.start_time: float = 0.0

        self._init_producer()
        signal.signal(signal.SIGINT, self._handle_signal)
        signal.signal(signal.SIGTERM, self._handle_signal)

    def _init_producer(self):
        if HAS_CONFLUENT_KAFKA:
            conf = {
                "bootstrap.servers": self.bootstrap_servers,
                "client.id": "viirs-telemetry-producer",
                "acks": 1,
                "queue.buffering.max.messages": 250000,
                "queue.buffering.max.kbytes": 1048576,
                "linger.ms": 10,
                "batch.num.messages": 500,
            }
            self.producer = Producer(conf)
            self.backend = "confluent_kafka"
        elif HAS_KAFKA_PYTHON:
            self.producer = KafkaProducer(
                bootstrap_servers=self.bootstrap_servers,
                client_id="viirs-telemetry-producer",
                acks=1,
                linger_ms=10,
                batch_size=16384,
            )
            self.backend = "kafka-python"
        else:
            raise RuntimeError(
                "Neither 'confluent-kafka' nor 'kafka-python' is installed in current Python environment."
            )

    def _handle_signal(self, signum, frame):
        print("\n[WARN] Termination signal received. Flushing buffers and exiting gracefully...")
        self.running = False

    def _delivery_report(self, err, msg):
        if err is not None:
            self.total_errors += 1
            if self.verbose:
                print(f"[ERROR] Delivery failed: {err}")
        else:
            self.total_delivered += 1
            part = msg.partition()
            self.partition_stats[part] = self.partition_stats.get(part, 0) + 1

    @staticmethod
    def _parse_row(row: Dict[str, str]) -> Dict[str, Any]:
        """Convert CSV row to strictly-typed JSON contract dictionary."""
        acq_time_raw = str(row.get("acq_time", "")).strip()
        acq_time_clean = acq_time_raw.zfill(4) if acq_time_raw else "0000"

        return {
            "hotspot_id": str(row.get("hotspot_id", "")).strip(),
            "grid_id": str(row.get("grid_id", "")).strip(),
            "latitude": float(row.get("latitude", 0.0)),
            "longitude": float(row.get("longitude", 0.0)),
            "bright_ti4": float(row.get("bright_ti4", 0.0)),
            "scan": float(row.get("scan", 0.0)),
            "track": float(row.get("track", 0.0)),
            "acq_date": str(row.get("acq_date", "")).strip(),
            "acq_time": acq_time_clean,
            "satellite": str(row.get("satellite", "")).strip(),
            "confidence": str(row.get("confidence", "nominal")).strip().lower(),
            "bright_ti5": float(row.get("bright_ti5", 0.0)),
            "frp": float(row.get("frp", 0.0)),
            "daynight": str(row.get("daynight", "D")).strip().upper(),
        }

    def run(self):
        if not os.path.isfile(self.file_path):
            raise FileNotFoundError(f"Dataset CSV not found at: {self.file_path}")

        print("==================================================================")
        print(" [KAFKA PRODUCER] NASA FIRMS VIIRS Telemetry Simulator")
        print(f" Source Dataset    : {self.file_path}")
        print(f" Target Topic      : {self.topic}")
        print(f" Broker            : {self.bootstrap_servers}")
        print(f" Ingestion Rate    : {self.rate if self.rate > 0 else 'UNTHROTTLED'} msg/sec")
        print(f" Max Messages      : {self.max_messages or 'ALL (100k)'}")
        print(f" Engine Backend    : {self.backend}")
        print("==================================================================")

        self.start_time = time.time()
        last_log_time = self.start_time
        target_interval = (1.0 / self.rate) if self.rate > 0 else 0.0

        while self.running:
            with open(self.file_path, mode="r", encoding="utf-8") as f:
                reader = csv.DictReader(f)
                for row in reader:
                    if not self.running:
                        break

                    payload = self._parse_row(row)
                    key_str = payload["grid_id"]
                    key_bytes = key_str.encode("utf-8")
                    val_bytes = json.dumps(payload, separators=(",", ":")).encode("utf-8")

                    if self.backend == "confluent_kafka":
                        self.producer.produce(
                            topic=self.topic,
                            key=key_bytes,
                            value=val_bytes,
                            callback=self._delivery_report,
                        )
                        self.producer.poll(0)
                    else:
                        future = self.producer.send(
                            self.topic,
                            key=key_bytes,
                            value=val_bytes,
                        )
                        self.total_delivered += 1

                    self.total_sent += 1
                    self.total_bytes += len(val_bytes)

                    # Throttle rate if specified
                    if target_interval > 0:
                        elapsed_so_far = time.time() - self.start_time
                        expected_time = self.total_sent * target_interval
                        sleep_time = expected_time - elapsed_so_far
                        if sleep_time > 0.0005:
                            time.sleep(sleep_time)

                    # Periodic logging every 1 second or 500 records
                    now = time.time()
                    if now - last_log_time >= 1.0 or (self.total_sent % 500 == 0):
                        elapsed = now - self.start_time
                        current_fps = self.total_sent / elapsed if elapsed > 0 else 0.0
                        part_summary = ", ".join(f"P{k}:{v}" for k, v in sorted(self.partition_stats.items()))
                        print(
                            f"[INFO] [{elapsed:05.1f}s] Sent: {self.total_sent:,} | "
                            f"Delivered: {self.total_delivered:,} | "
                            f"Throughput: {current_fps:6.1f} msg/s | "
                            f"Partitions: [{part_summary}] | "
                            f"Errors: {self.total_errors}"
                        )
                        last_log_time = now

                    if self.max_messages and self.total_sent >= self.max_messages:
                        self.running = False
                        break

            if not self.loop:
                break

        # Flush remaining buffers
        print("[INFO] Finalizing and flushing producer buffer...")
        if self.backend == "confluent_kafka":
            self.producer.flush(timeout=10.0)
        else:
            self.producer.flush()

        self._print_final_summary()

    def _print_final_summary(self):
        duration = time.time() - self.start_time
        avg_rate = self.total_delivered / duration if duration > 0 else 0.0
        mb_sent = self.total_bytes / (1024 * 1024)

        print("\n==================================================================")
        print(" [PRODUCER COMPLETE] Summary Statistics")
        print(f" Total Elapsed Time   : {duration:.2f} seconds")
        print(f" Messages Produced    : {self.total_sent:,}")
        print(f" Messages Delivered   : {self.total_delivered:,}")
        print(f" Delivery Failures    : {self.total_errors}")
        print(f" Total Payload Volume : {mb_sent:.2f} MB")
        print(f" Average Throughput   : {avg_rate:.2f} messages/sec")
        print(f" Partition Breakdown  :")
        for part, count in sorted(self.partition_stats.items()):
            pct = (count / self.total_delivered * 100) if self.total_delivered > 0 else 0.0
            print(f"   • Partition {part}: {count:7,d} messages ({pct:5.1f}%)")
        print("==================================================================")


def resolve_file_path(filename: str) -> str:
    """Find CSV file relative to project root or script directory."""
    if os.path.isabs(filename) and os.path.exists(filename):
        return filename
    
    script_dir = os.path.dirname(os.path.abspath(__file__))
    candidates = [
        filename,
        os.path.join(script_dir, "..", filename),
        os.path.join(script_dir, filename),
        os.path.join(script_dir, "..", "data", os.path.basename(filename)),
    ]
    for c in candidates:
        norm = os.path.normpath(c)
        if os.path.exists(norm):
            return norm
    return filename


def main():
    parser = argparse.ArgumentParser(description="NASA FIRMS VIIRS Telemetry Kafka Producer")
    parser.add_argument("-f", "--file", default="data/viirs_hotspot_100k.csv", help="Input CSV path")
    parser.add_argument("-t", "--topic", default="hotspot-stream", help="Target Kafka topic")
    parser.add_argument("-b", "--bootstrap-servers", default="localhost:9092", help="Kafka broker host:port")
    parser.add_argument("-r", "--rate", type=float, default=100.0, help="Ingestion rate in msg/sec (0=max)")
    parser.add_argument("-n", "--max-messages", type=int, default=None, help="Max messages to produce")
    parser.add_argument("-l", "--loop", action="store_true", help="Continuously loop dataset")
    parser.add_argument("-v", "--verbose", action="store_true", help="Verbose delivery logging")

    args = parser.parse_args()
    resolved_file = resolve_file_path(args.file)

    producer = TelemetryProducer(
        bootstrap_servers=args.bootstrap_servers,
        topic=args.topic,
        file_path=resolved_file,
        rate=args.rate,
        max_messages=args.max_messages,
        loop=args.loop,
        verbose=args.verbose,
    )
    producer.run()


if __name__ == "__main__":
    main()
