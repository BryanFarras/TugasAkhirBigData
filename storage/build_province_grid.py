"""Bangun tabel referensi provinsi pada grid 0,1 derajat dari batas wilayah asli.

    python -m storage.build_province_grid

Tiap sel diuji pada 5x5 titik dan diberi provinsi mayoritas. Sel pesisir tanpa titik
di daratan, tetapi bersebelahan dengan sel berlabel, mengikuti mayoritas tetangganya.
Luas gambut diambil dari ``ref_gambut_2011.csv``. Tabel sumbernya memakai provinsi tahun
2011, jadi provinsi hasil pemekaran berbagi satu wilayah gambut: angkanya adalah luas
seluruh wilayah itu dan tidak boleh dijumlahkan antar provinsi. Provinsi di luar
Sumatera, Kalimantan, dan Papua dibiarkan kosong karena tidak dicakup sumbernya.
"""
import collections
import csv

from storage.boundaries import ADM1_NAMES, PAPUA_DISTRICTS, Provinces
from storage.geo import (
    CELLS_PATH, CELLS_PER_DEGREE, LAT_OFFSET, LAT_RANGE, LON_RANGE, PROVINCES_PATH, ROOT,
)

PEAT_PATH = ROOT / "data/ref_gambut_2011.csv"
SAMPLES = 5
ISLANDS = {
    "Sumatera": ("Aceh", "Bengkulu", "Jambi", "Kepulauan Bangka Belitung", "Kepulauan Riau",
                 "Lampung", "Riau", "Sumatera Barat", "Sumatera Selatan", "Sumatera Utara"),
    "Jawa": ("Banten", "DI Yogyakarta", "DKI Jakarta", "Jawa Barat", "Jawa Tengah",
             "Jawa Timur"),
    "Kalimantan": ("Kalimantan Barat", "Kalimantan Selatan", "Kalimantan Tengah",
                   "Kalimantan Timur", "Kalimantan Utara"),
    "Sulawesi": ("Gorontalo", "Sulawesi Barat", "Sulawesi Selatan", "Sulawesi Tengah",
                 "Sulawesi Tenggara", "Sulawesi Utara"),
    "Bali & Nusa Tenggara": ("Bali", "Nusa Tenggara Barat", "Nusa Tenggara Timur"),
    "Kepulauan Maluku": ("Maluku", "Maluku Utara"),
    "Papua": tuple(PAPUA_DISTRICTS),
}


def label_cells(areas: Provinces) -> dict[tuple[int, int], str]:
    rows = range(int(LAT_RANGE[0] * CELLS_PER_DEGREE), int(LAT_RANGE[1] * CELLS_PER_DEGREE))
    columns = range(int(LON_RANGE[0] * CELLS_PER_DEGREE), int(LON_RANGE[1] * CELLS_PER_DEGREE))
    offsets = [(i + 0.5) / SAMPLES for i in range(SAMPLES)]
    xs = [(column + dx) / CELLS_PER_DEGREE for column in columns for dx in offsets]
    labels = {}
    for row in rows:
        votes = collections.defaultdict(collections.Counter)
        for dy in offsets:
            found = areas.locate_row((row + dy) / CELLS_PER_DEGREE, xs)
            for index, name in enumerate(found):
                if name:
                    votes[columns[index // SAMPLES]][name] += 1
        for column, counter in votes.items():
            # Seri diputus menurut abjad supaya hasilnya selalu sama.
            labels[(row, column)] = min(counter, key=lambda n: (-counter[n], n))
    return labels


def coastal_cells(labels: dict) -> dict[tuple[int, int], str]:
    votes = collections.defaultdict(collections.Counter)
    for (row, column), name in labels.items():
        for dy in (-1, 0, 1):
            for dx in (-1, 0, 1):
                neighbour = (row + dy, column + dx)
                if neighbour not in labels:
                    votes[neighbour][name] += 1
    return {
        cell: min(counter, key=lambda n: (-counter[n], n)) for cell, counter in votes.items()
    }


def write_provinces() -> None:
    with PEAT_PATH.open(newline="") as handle:
        peat = {
            province: (row["wilayah_gambut"], row["luas_gambut_ha"])
            for row in csv.DictReader(handle)
            for province in row["provinsi_sekarang"].split(";")
        }
    island = {name: group for group, names in ISLANDS.items() for name in names}
    names = set(ADM1_NAMES.values()) | set(PAPUA_DISTRICTS)
    with PROVINCES_PATH.open("w", newline="") as handle:
        writer = csv.writer(handle, lineterminator="\n")
        writer.writerow(["provinsi", "pulau", "wilayah_gambut", "luas_gambut_ha"])
        writer.writerows(
            [name, island[name], *peat.get(name, ("", ""))] for name in sorted(names)
        )


def main() -> None:
    labels = label_cells(Provinces())
    coastal = coastal_cells(labels)
    rows = [(cell, name, "poligon") for cell, name in labels.items()]
    rows += [(cell, name, "tetangga") for cell, name in coastal.items()]
    with CELLS_PATH.open("w", newline="") as handle:
        writer = csv.writer(handle, lineterminator="\n")
        writer.writerow(["cell_id", "provinsi", "metode"])
        writer.writerows(
            [f"c{row + LAT_OFFSET:04d}{column:04d}", name, method]
            for (row, column), name, method in sorted(rows)
        )
    write_provinces()
    found = {name for _, name, _ in rows}
    print(f"{len(labels):,} sel dari poligon, {len(coastal):,} sel pesisir, "
          f"{len(found)} provinsi -> {CELLS_PATH}")


if __name__ == "__main__":
    main()
