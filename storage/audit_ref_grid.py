"""Audit ``ref_grid_provinsi.csv`` terhadap batas provinsi asli.

Mengambil sampel acak titik api kebakaran vegetasi dari arsip FIRMS, menentukan
provinsinya lewat poligon geoBoundaries IDN ADM1 (OpenStreetMap, lisensi ODbL),
lalu membandingkannya dengan provinsi menurut tabel grid.

    python -m storage.audit_ref_grid
"""
import collections
import csv
import json
import math
import random
import sys
from pathlib import Path

import requests

ROOT = Path(__file__).resolve().parents[1]
RAW_DIR = ROOT / "data/raw/firms"
REF_PATH = ROOT / "data/ref_grid_provinsi.csv"
BOUNDARIES = ROOT / "data/raw/boundaries/idn_adm1_2017.geojson"
BOUNDARIES_URL = (
    "https://www.geoboundaries.org/data/snapshots/"
    "1c423398df24ddf6e730b116567d2181c9782778d0459c3f3b76ca2f9f12b6bc/"
    "gbOpen/IDN/ADM1/geoBoundaries-IDN-ADM1_simplified.geojson"
)
REPORT = ROOT / "report/data_quality/REF_GRID_AUDIT.md"
SAMPLE_FRACTION = 0.0045
SEED = 1

NAMES = {
    "Aceh": "Aceh", "Bali": "Bali", "Bangka-Belitung Islands": "Kepulauan Bangka Belitung",
    "Banten": "Banten", "Bengkulu": "Bengkulu", "Central Java": "Jawa Tengah",
    "Central Kalimantan": "Kalimantan Tengah", "Central Sulawesi": "Sulawesi Tengah",
    "East Java": "Jawa Timur", "East Kalimantan": "Kalimantan Timur",
    "East Nusa Tenggara": "Nusa Tenggara Timur", "Gorontalo": "Gorontalo",
    "Jakarta Special Capital Region": "DKI Jakarta", "Jambi": "Jambi", "Lampung": "Lampung",
    "Maluku": "Maluku", "North Kalimantan": "Kalimantan Utara", "North Maluku": "Maluku Utara",
    "North Sulawesi": "Sulawesi Utara", "North Sumatra": "Sumatera Utara", "Papua": "Papua",
    "Riau": "Riau", "Riau Islands": "Kepulauan Riau", "South Kalimantan": "Kalimantan Selatan",
    "South Sulawesi": "Sulawesi Selatan", "South Sumatra": "Sumatera Selatan",
    "Southeast Sulawesi": "Sulawesi Tenggara", "Special Region of Yogyakarta": "DI Yogyakarta",
    "West Java": "Jawa Barat", "West Kalimantan": "Kalimantan Barat",
    "West Nusa Tenggara": "Nusa Tenggara Barat", "West Papua": "Papua Barat",
    "West Sulawesi": "Sulawesi Barat", "West Sumatra": "Sumatera Barat",
}
# Batas versi 2017, jadi provinsi hasil pemekaran 2022 digabung ke induknya.
MERGED = {
    "Papua Selatan": "Papua", "Papua Tengah": "Papua", "Papua Pegunungan": "Papua",
    "Papua Barat Daya": "Papua Barat",
}


def load_shapes() -> list[tuple]:
    if not BOUNDARIES.exists():
        BOUNDARIES.parent.mkdir(parents=True, exist_ok=True)
        response = requests.get(BOUNDARIES_URL, timeout=120)
        response.raise_for_status()
        BOUNDARIES.write_bytes(response.content)
    shapes = []
    for feature in json.loads(BOUNDARIES.read_text())["features"]:
        geometry = feature["geometry"]
        polygons = geometry["coordinates"]
        if geometry["type"] == "Polygon":
            polygons = [polygons]
        for rings in polygons:
            xs, ys = [p[0] for p in rings[0]], [p[1] for p in rings[0]]
            box = (min(xs), max(xs), min(ys), max(ys))
            shapes.append((box, rings, NAMES[feature["properties"]["shapeName"]]))
    return shapes


def inside(x: float, y: float, ring: list) -> bool:
    hit = False
    for (x1, y1, *_), (x2, y2, *_) in zip(ring, ring[1:] + ring[:1]):
        if (y1 > y) != (y2 > y) and x < (x2 - x1) * (y - y1) / (y2 - y1) + x1:
            hit = not hit
    return hit


def province(shapes: list, x: float, y: float) -> str | None:
    for (x0, x1, y0, y1), (outer, *holes), name in shapes:
        if (x0 <= x <= x1 and y0 <= y <= y1 and inside(x, y, outer)
                and not any(inside(x, y, hole) for hole in holes)):
            return name
    return None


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


def fine_grid_matches(shapes: list, points: list[tuple], size: float = 0.1) -> int:
    """Akurasi grid halus yang labelnya diambil dari poligon (3x3 titik uji per sel)."""
    labels = {}
    matches = 0
    for lat, lon, true in points:
        cell = (math.floor(lat / size), math.floor(lon / size))
        if cell not in labels:
            votes = collections.Counter(
                province(shapes, (cell[1] + dx) * size, (cell[0] + dy) * size)
                for dx in (1 / 6, 1 / 2, 5 / 6)
                for dy in (1 / 6, 1 / 2, 5 / 6)
            )
            votes.pop(None, None)
            labels[cell] = votes.most_common(1)[0][0] if votes else None
        matches += labels[cell] == true
    return matches


def shares(counter: collections.Counter, total: int, top: int = 8) -> list[str]:
    return [f"{name} {100 * n / total:.1f}%" for name, n in counter.most_common(top)]


def main() -> None:
    shapes = load_shapes()
    with REF_PATH.open(newline="") as handle:
        ref = {r["grid_id"]: MERGED.get(r["provinsi"], r["provinsi"]) for r in csv.DictReader(handle)}

    points = sample_points()
    if not points:
        sys.exit(f"Tidak ada data di {RAW_DIR}. Jalankan: python -m ingestion.download_firms")
    located = []
    outcome, confusion = collections.Counter(), collections.Counter()
    actual, labelled = collections.Counter(), collections.Counter()
    for lat, lon in points:
        true = province(shapes, lon, lat)
        if true is None:
            outcome["outside"] += 1
            continue
        located.append((lat, lon, true))
        actual[true] += 1
        label = ref.get(f"g{math.floor(lat) + 90:03d}{math.floor(lon):03d}")
        if label is None:
            outcome["missing"] += 1
            continue
        labelled[label] += 1
        outcome["match" if label == true else "wrong"] += 1
        if label != true:
            confusion[(true, label)] += 1

    inland = len(points) - outcome["outside"]
    rows = [("Provinsi cocok", "match"), ("Provinsi salah", "wrong"),
            ("Grid tidak ada di tabel", "missing")]
    lines = [
        "# Audit Tabel Referensi Grid Provinsi",
        "",
        "Dibuat oleh `storage/audit_ref_grid.py`. Batas provinsi: geoBoundaries IDN ADM1 versi",
        "disederhanakan (2017, 34 provinsi, sumber OpenStreetMap, lisensi ODbL).",
        "",
        f"Sampel acak {len(points):,} deteksi kebakaran vegetasi (seed {SEED}); "
        f"{outcome['outside']:,} jatuh di luar poligon (pesisir) dan tidak dihitung.",
        "",
        "| Hasil | Deteksi | Persen |",
        "|---|---|---|",
        *[f"| {title} | {outcome[key]:,} | {100 * outcome[key] / inland:.1f}% |" for title, key in rows],
        "",
        "## Pembanding",
        "",
        "Grid kasar pasti salah untuk sebagian titik di sel yang memotong dua provinsi.",
        "",
        "| Cara memetakan provinsi | Cocok |",
        "|---|---|",
        f"| `ref_grid_provinsi.csv` (grid 1 derajat) | {100 * outcome['match'] / inland:.1f}% |",
        f"| Grid 1 derajat terbaik yang mungkin (batas atas) | "
        f"{100 * best_one_degree(located) / inland:.1f}% |",
        f"| Grid 0,1 derajat dari poligon | "
        f"{100 * fine_grid_matches(shapes, located) / inland:.1f}% |",
        "",
        "Angka pembanding diukur terhadap poligon yang sama, jadi tidak mencerminkan kesalahan",
        "poligon yang disederhanakan itu sendiri.",
        "",
        "## Kesalahan label terbanyak",
        "",
        "| Provinsi sebenarnya | Menurut tabel | Deteksi |",
        "|---|---|---|",
        *[f"| {true} | {label} | {n:,} |" for (true, label), n in confusion.most_common(8)],
        "",
        "## Delapan provinsi teratas",
        "",
        f"- Menurut batas asli: {', '.join(shares(actual, inland))}.",
        f"- Menurut tabel grid (dari titik yang terpetakan): "
        f"{', '.join(shares(labelled, sum(labelled.values())))}.",
        "",
    ]
    REPORT.parent.mkdir(parents=True, exist_ok=True)
    REPORT.write_text("\n".join(lines))
    print("\n".join(lines))


if __name__ == "__main__":
    main()
