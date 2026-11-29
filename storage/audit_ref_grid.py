"""Audit pemetaan provinsi: tabel grid lama dibanding grid 0,1 derajat yang baru.

Mengambil sampel acak titik api kebakaran vegetasi dari arsip FIRMS, menentukan
provinsinya langsung dari poligon batas wilayah (``storage.boundaries``), lalu
membandingkannya dengan hasil tiap tabel referensi.

    python -m storage.audit_ref_grid
"""
import collections
import csv
import math
import random
import sys

from storage.boundaries import Provinces
from storage.geo import ROOT, region

RAW_DIR = ROOT / "data/raw/firms"
OLD_REF = ROOT / "data/ref_grid_provinsi.csv"
REPORT = ROOT / "report/data_quality/REF_GRID_AUDIT.md"
SAMPLE_FRACTION = 0.0045
SEED = 1

def sample_points() -> list[tuple[float, float]]:
    generator = random.Random(SEED)
    points = []
    for path in sorted(RAW_DIR.glob("*.csv")):
        with path.open(newline="") as handle:
            points.extend(
                (float(row["latitude"]), float(row["longitude"]))
                for row in csv.DictReader(handle)
                if row["type"] == "0" and generator.random() < SAMPLE_FRACTION
            )
    return points


def best_one_degree(points: list[tuple]) -> int:
    """Batas atas grid 1 derajat: tiap sel diberi provinsi mayoritas dari sampel itu sendiri."""
    cells = collections.defaultdict(collections.Counter)
    for lat, lon, true in points:
        cells[(math.floor(lat), math.floor(lon))][true] += 1
    return sum(counter.most_common(1)[0][1] for counter in cells.values())


def shares(counter: collections.Counter, total: int, top: int = 8) -> list[str]:
    return [f"{name} {100 * n / total:.1f}%" for name, n in counter.most_common(top)]


def main() -> None:
    points = sample_points()
    if not points:
        sys.exit(f"Tidak ada data di {RAW_DIR}. Jalankan: python -m ingestion.download_firms")
    areas = Provinces()
    with OLD_REF.open(newline="") as handle:
        old = {row["grid_id"]: row["provinsi"] for row in csv.DictReader(handle)}

    located = []
    outcome, confusion = collections.Counter(), collections.Counter()
    actual, labelled = collections.Counter(), collections.Counter()
    for lat, lon in points:
        true = areas.locate(lon, lat)
        if true is None:
            outcome["outside"] += 1
            continue
        located.append((lat, lon, true))
        actual[true] += 1
        outcome["new"] += region(lat, lon)["provinsi"] == true
        label = old.get(f"g{math.floor(lat) + 90:03d}{math.floor(lon):03d}")
        if label is None:
            outcome["missing"] += 1
            continue
        labelled[label] += 1
        outcome["match" if label == true else "wrong"] += 1
        if label != true:
            confusion[(true, label)] += 1

    inland = len(located)
    rows = [("Provinsi cocok", "match"), ("Provinsi salah", "wrong"),
            ("Grid tidak ada di tabel", "missing")]
    lines = [
        "# Audit Pemetaan Provinsi",
        "",
        "Dibuat oleh `storage/audit_ref_grid.py`. Acuan: poligon geoBoundaries (ADM1 2017 dari",
        "OpenStreetMap; ADM2 2020 dari BPS untuk pemekaran Papua), 38 provinsi.",
        "",
        f"Sampel acak {len(points):,} deteksi kebakaran vegetasi (seed {SEED}); "
        f"{outcome['outside']:,} jatuh di luar poligon dan tidak dihitung.",
        "",
        "## Perbandingan",
        "",
        "| Cara memetakan provinsi | Cocok dengan poligon |",
        "|---|---|",
        f"| Tabel lama `ref_grid_provinsi.csv` (grid 1 derajat) | "
        f"{100 * outcome['match'] / inland:.1f}% |",
        f"| Grid 1 derajat terbaik yang mungkin (batas atas) | "
        f"{100 * best_one_degree(located) / inland:.1f}% |",
        f"| **Tabel baru `ref_province_cells.csv` (grid 0,1 derajat)** | "
        f"**{100 * outcome['new'] / inland:.1f}%** |",
        "",
        "Tabel baru dibangun dari poligon yang sama, jadi angkanya mengukur kesalahan akibat",
        "ukuran grid, bukan ketepatan poligon di lapangan. Cek independen ada di",
        "`tests/test_province_grid.py` (koordinat kota).",
        "",
        "## Rincian tabel lama",
        "",
        "| Hasil | Deteksi | Persen |",
        "|---|---|---|",
        *[f"| {title} | {outcome[key]:,} | {100 * outcome[key] / inland:.1f}% |" for title, key in rows],
        "",
        "| Provinsi sebenarnya | Menurut tabel lama | Deteksi |",
        "|---|---|---|",
        *[f"| {true} | {label} | {n:,} |" for (true, label), n in confusion.most_common(8)],
        "",
        "## Delapan provinsi teratas pada sampel",
        "",
        f"- Menurut poligon: {', '.join(shares(actual, inland))}.",
        f"- Menurut tabel lama (dari titik yang terpetakan): "
        f"{', '.join(shares(labelled, sum(labelled.values())))}.",
        "",
    ]
    REPORT.parent.mkdir(parents=True, exist_ok=True)
    REPORT.write_text("\n".join(lines))
    print("\n".join(lines))


if __name__ == "__main__":
    main()
