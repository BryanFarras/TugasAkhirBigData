"""Isi HBase dan Parquet lake langsung dari CSV, tanpa menunggu pipeline streaming.

Untuk pengembangan API dan dashboard. Jalankan dari root repo::

    python -m storage.seed_dev_data
"""
import argparse
import csv
import itertools
import shutil
import sys
import time
from pathlib import Path

import happybase
import pandas as pd

from storage.hbase_sink import ensure_tables, write_hotspots

ROOT = Path(__file__).resolve().parents[1]


def seed_hbase(csv_path: Path, host: str, port: int, limit: int | None) -> None:
    connection = happybase.Connection(host, port, timeout=60_000)
    try:
        ensure_tables(connection)
        started = time.perf_counter()
        with csv_path.open(newline="") as handle:
            rows = itertools.islice(csv.DictReader(handle), limit)
            written = write_hotspots(connection, rows)
        print(f"HBase: {written:,} baris dalam {time.perf_counter() - started:.1f} detik")
    finally:
        connection.close()


def seed_parquet(csv_path: Path, lake: Path, limit: int | None, overwrite: bool) -> None:
    # Jangan menimpa lake yang mungkin sudah diisi pipeline batch/streaming.
    if lake.exists() and any(lake.iterdir()) and not overwrite:
        sys.exit(f"{lake} sudah berisi data. Pakai --overwrite-lake atau --skip-parquet.")
    started = time.perf_counter()
    frame = pd.read_csv(csv_path, nrows=limit, dtype={"acq_date": str, "acq_time": str})
    # Hanya folder partisi yang dihapus, supaya --lake yang salah tidak menghapus file lain.
    for partition in lake.glob("acq_date=*"):
        shutil.rmtree(partition)
    frame.to_parquet(lake, partition_cols=["acq_date"], compression="snappy", index=False)
    print(f"Parquet: {len(frame):,} baris ke {lake} dalam {time.perf_counter() - started:.1f} detik")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--csv", type=Path, default=ROOT / "data/viirs_hotspot_100k.csv")
    parser.add_argument("--lake", type=Path, default=ROOT / "data/lake/hotspot")
    parser.add_argument("--host", default="localhost")
    parser.add_argument("--port", type=int, default=9090)
    parser.add_argument("--limit", type=int, help="hanya N baris pertama")
    parser.add_argument("--skip-hbase", action="store_true")
    parser.add_argument("--skip-parquet", action="store_true")
    parser.add_argument("--overwrite-lake", action="store_true")
    args = parser.parse_args()

    if not args.skip_hbase:
        seed_hbase(args.csv, args.host, args.port, args.limit)
    if not args.skip_parquet:
        seed_parquet(args.csv, args.lake, args.limit, args.overwrite_lake)


if __name__ == "__main__":
    main()
