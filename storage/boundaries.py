"""Batas provinsi Indonesia (38 provinsi) dari dua dataset publik geoBoundaries.

- ADM1 2017 (34 provinsi), sumber OpenStreetMap, lisensi ODbL 1.0.
- ADM2 2020 (kabupaten/kota), sumber BPS/WFP/OCHA, lisensi CC BY 3.0 IGO. Dipakai
  hanya untuk memecah Papua dan Papua Barat menjadi enam provinsi sesuai UU
  14, 15, 16, dan 29 Tahun 2022, yang dibentuk dari kumpulan kabupaten utuh.
"""
import collections
import hashlib
import json
from pathlib import Path

import requests

ROOT = Path(__file__).resolve().parents[1]
DIRECTORY = ROOT / "data/raw/boundaries"
BASE_URL = (
    "https://www.geoboundaries.org/data/snapshots/"
    "1c423398df24ddf6e730b116567d2181c9782778d0459c3f3b76ca2f9f12b6bc/gbOpen/IDN/"
)
SOURCES = {
    "adm1.geojson": (
        "ADM1/geoBoundaries-IDN-ADM1.geojson",
        "3a23ce2a80dc01f0dd96f0af2aafafb0522fefa7614d3a3fc511426748f3d189",
    ),
    "adm2.geojson": (
        "ADM2/geoBoundaries-IDN-ADM2_simplified.geojson",
        "92607bbb231d3632fc55ab677d33fdd7f4e49fde1a11042f4ee625a848762717",
    ),
}

ADM1_NAMES = {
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
SPLIT_PROVINCES = ("Papua", "Papua Barat")
PAPUA_DISTRICTS = {
    "Papua Selatan": ("Asmat", "Boven Digoel", "Mappi", "Merauke"),
    "Papua Tengah": (
        "Deiyai", "Dogiyai", "Intan Jaya", "Mimika", "Nabire", "Paniai", "Puncak",
        "Puncak Jaya"),
    "Papua Pegunungan": (
        "Jayawijaya", "Lanny Jaya", "Mamberamo Tengah", "Nduga", "Pegunungan Bintang",
        "Tolikara", "Yahukimo", "Yalimo"),
    "Papua": (
        "Biak Numfor", "Jayapura", "Keerom", "Kepulauan Yapen", "Kota Jayapura",
        "Mamberamo Raya", "Sarmi", "Supiori", "Waropen"),
    "Papua Barat Daya": (
        "Kota Sorong", "Maybrat", "Raja Ampat", "Sorong", "Sorong Selatan", "Tambrauw"),
    "Papua Barat": (
        "Fakfak", "Kaimana", "Manokwari", "Manokwari Selatan", "Pegunungan Arfak",
        "Teluk Bintuni", "Teluk Wondama"),
}


def fetch(name: str) -> dict:
    path, expected = SOURCES[name]
    target = DIRECTORY / name
    if not target.exists():
        DIRECTORY.mkdir(parents=True, exist_ok=True)
        response = requests.get(BASE_URL + path, timeout=300)
        response.raise_for_status()
        partial = target.with_suffix(".part")
        partial.write_bytes(response.content)
        partial.rename(target)
    content = target.read_bytes()
    digest = hashlib.sha256(content).hexdigest()
    if digest != expected:
        raise IOError(f"{target}: checksum {digest} tidak sesuai")
    return json.loads(content)


class Areas:
    """Indeks poligon per pita lintang untuk uji titik-dalam-poligon yang cepat."""

    BANDS_PER_DEGREE = 50

    def __init__(self, named_geometries):
        self._bands = collections.defaultdict(list)
        for name, geometry in named_geometries:
            polygons = geometry["coordinates"]
            if geometry["type"] == "Polygon":
                polygons = [polygons]
            for rings in polygons:
                for ring in rings:
                    points = [(point[0], point[1]) for point in ring]
                    for (x1, y1), (x2, y2) in zip(points, points[1:] + points[:1]):
                        if y1 == y2:
                            continue
                        low, high = sorted((y1, y2))
                        for band in range(self._band(low), self._band(high) + 1):
                            self._bands[band].append((name, x1, y1, x2, y2))

    def _band(self, y: float) -> int:
        return int((y + 90) * self.BANDS_PER_DEGREE)

    def crossings(self, y: float) -> dict[str, list[float]]:
        """Bujur terurut tempat garis lintang ``y`` memotong batas tiap wilayah."""
        found = collections.defaultdict(list)
        for name, x1, y1, x2, y2 in self._bands.get(self._band(y), ()):
            if (y1 > y) != (y2 > y):
                found[name].append((x2 - x1) * (y - y1) / (y2 - y1) + x1)
        for values in found.values():
            values.sort()
        return found

    def locate_row(self, y: float, xs: list[float]) -> list[str | None]:
        """Nama wilayah untuk titik-titik terurut ``xs`` pada lintang ``y``."""
        labels: list[str | None] = [None] * len(xs)
        for name, edges in self.crossings(y).items():
            # Aturan genap-ganjil: titik di antara potongan ke-1 dan ke-2 berada di dalam.
            position = 0
            for start, end in zip(edges[::2], edges[1::2]):
                while position < len(xs) and xs[position] < start:
                    position += 1
                while position < len(xs) and xs[position] < end:
                    labels[position] = name
                    position += 1
        return labels


class Provinces:
    """38 provinsi: ADM1, dengan Papua dipecah memakai batas kabupaten."""

    def __init__(self):
        self._provinces = Areas(
            (ADM1_NAMES[f["properties"]["shapeName"]], f["geometry"])
            for f in fetch("adm1.geojson")["features"]
        )
        owner = {d: province for province, ds in PAPUA_DISTRICTS.items() for d in ds}
        districts = [
            f for f in fetch("adm2.geojson")["features"]
            if f["properties"]["shapeName"] in owner and _west_edge(f["geometry"]) > 128
        ]
        missing = set(owner) - {f["properties"]["shapeName"] for f in districts}
        if missing:
            raise ValueError(f"Kabupaten Papua tidak ditemukan: {sorted(missing)}")
        self._owner = owner
        self._districts = Areas((f["properties"]["shapeName"], f["geometry"]) for f in districts)

    def locate_row(self, y: float, xs: list[float]) -> list[str | None]:
        labels = self._provinces.locate_row(y, xs)
        if not any(label in SPLIT_PROVINCES for label in labels):
            return labels
        districts = self._districts.locate_row(y, xs)
        # Di dalam Papua, titik tanpa kabupaten dibiarkan kosong daripada ditebak.
        return [
            self._owner.get(district) if label in SPLIT_PROVINCES else label
            for label, district in zip(labels, districts)
        ]

    def locate(self, longitude: float, latitude: float) -> str | None:
        return self.locate_row(latitude, [longitude])[0]


def _west_edge(geometry: dict) -> float:
    polygons = geometry["coordinates"]
    if geometry["type"] == "Polygon":
        polygons = [polygons]
    return min(point[0] for rings in polygons for point in rings[0])
