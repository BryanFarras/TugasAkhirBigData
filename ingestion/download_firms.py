"""Unduh arsip VIIRS 375 m wilayah Indonesia dari NASA FIRMS dan catat manifesnya.

    python -m ingestion.download_firms

File disimpan di ``data/raw/firms/`` (tidak masuk git). Manifes ``data/firms_manifest.csv``
berisi ukuran, SHA-256, dan jumlah baris tiap file supaya hasil bisa diverifikasi ulang.
File yang berbeda dari manifes menghentikan skrip; untuk menerima versi baru dari NASA,
hapus manifesnya lalu jalankan lagi.
"""
import csv
import hashlib
import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import requests

ROOT = Path(__file__).resolve().parents[1]
RAW_DIR = ROOT / "data/raw/firms"
MANIFEST = ROOT / "data/firms_manifest.csv"
URL = "https://firms.modaps.eosdis.nasa.gov/data/country/{source}/{year}/{source}_{year}_Indonesia.csv"
SOURCES = {
    "viirs-snpp": range(2012, 2026),   # Suomi-NPP
    "viirs-jpss1": range(2018, 2026),  # NOAA-20
}


def download(source: str, year: int) -> dict:
    url = URL.format(source=source, year=year)
    target = RAW_DIR / url.rsplit("/", 1)[1]
    if not target.exists():
        partial = target.with_suffix(".part")
        with requests.get(url, stream=True, timeout=120) as response:
            response.raise_for_status()
            expected = int(response.headers.get("Content-Length", 0))
            with partial.open("wb") as handle:
                for chunk in response.iter_content(1 << 20):
                    handle.write(chunk)
        if expected and partial.stat().st_size != expected:
            raise IOError(f"{target.name}: unduhan terpotong")
        partial.rename(target)

    content = target.read_bytes()
    if not content.startswith(b"latitude,longitude,"):
        raise IOError(f"{target.name}: bukan CSV FIRMS")
    lines = content.count(b"\n") + (not content.endswith(b"\n"))
    return {
        "file": target.name,
        "url": url,
        "bytes": len(content),
        "sha256": hashlib.sha256(content).hexdigest(),
        "rows": lines - 1,
    }


def changed_files(entries: list[dict]) -> list[str]:
    if not MANIFEST.exists():
        return []
    with MANIFEST.open(newline="") as handle:
        recorded = {row["file"]: row["sha256"] for row in csv.DictReader(handle)}
    return [e["file"] for e in entries if recorded.get(e["file"], e["sha256"]) != e["sha256"]]


def main() -> None:
    RAW_DIR.mkdir(parents=True, exist_ok=True)
    jobs = [(source, year) for source, years in SOURCES.items() for year in years]
    with ThreadPoolExecutor(max_workers=4) as pool:
        entries = sorted(pool.map(lambda job: download(*job), jobs), key=lambda e: e["file"])
    changed = changed_files(entries)
    if changed:
        sys.exit(f"Checksum berbeda dari manifes: {', '.join(changed)}")
    with MANIFEST.open("w", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=entries[0].keys(), lineterminator="\n")
        writer.writeheader()
        writer.writerows(entries)
    print(
        f"{len(entries)} file, {sum(e['bytes'] for e in entries) / 1e6:.1f} MB, "
        f"{sum(e['rows'] for e in entries):,} baris"
    )


if __name__ == "__main__":
    main()
