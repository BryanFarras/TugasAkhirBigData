"""Cek tabel provinsi 0,1 derajat terhadap koordinat kota yang diketahui umum.

    python -m tests.test_province_grid

Titik-titik ini tidak berasal dari poligon pembangun tabel, jadi menjadi cek independen.
"""
import csv

from storage.build_province_grid import PEAT_PATH
from storage.geo import province_cells, provinces, region

CITIES = {
    "Banda Aceh": (5.548, 95.324, "Aceh"),
    "Medan": (3.595, 98.672, "Sumatera Utara"),
    "Padang": (-0.947, 100.417, "Sumatera Barat"),
    "Pekanbaru": (0.507, 101.448, "Riau"),
    "Dumai": (1.667, 101.448, "Riau"),
    "Jambi": (-1.610, 103.613, "Jambi"),
    "Palembang": (-2.976, 104.775, "Sumatera Selatan"),
    "Bengkulu": (-3.800, 102.266, "Bengkulu"),
    "Bandar Lampung": (-5.397, 105.266, "Lampung"),
    "Jakarta": (-6.200, 106.817, "DKI Jakarta"),
    "Bandung": (-6.917, 107.619, "Jawa Barat"),
    "Semarang": (-6.993, 110.421, "Jawa Tengah"),
    "Yogyakarta": (-7.797, 110.370, "DI Yogyakarta"),
    "Surabaya": (-7.258, 112.752, "Jawa Timur"),
    "Pontianak": (-0.026, 109.342, "Kalimantan Barat"),
    "Palangkaraya": (-2.208, 113.916, "Kalimantan Tengah"),
    "Banjarbaru": (-3.442, 114.832, "Kalimantan Selatan"),
    "Samarinda": (-0.502, 117.154, "Kalimantan Timur"),
    "Tanjung Selor": (2.838, 117.365, "Kalimantan Utara"),
    "Mamuju": (-2.678, 118.889, "Sulawesi Barat"),
    "Palu": (-0.900, 119.870, "Sulawesi Tengah"),
    "Kendari": (-3.998, 122.513, "Sulawesi Tenggara"),
    "Kupang": (-10.178, 123.607, "Nusa Tenggara Timur"),
    "Sorong": (-0.876, 131.261, "Papua Barat Daya"),
    "Manokwari": (-0.862, 134.064, "Papua Barat"),
    "Nabire": (-3.367, 135.500, "Papua Tengah"),
    "Wamena": (-4.097, 138.951, "Papua Pegunungan"),
    "Jayapura": (-2.540, 140.705, "Papua"),
    "Merauke": (-8.493, 140.404, "Papua Selatan"),
}


def main() -> None:
    wrong = {
        city: (region(lat, lon)["provinsi"], expected)
        for city, (lat, lon, expected) in CITIES.items()
        if region(lat, lon)["provinsi"] != expected
    }
    assert not wrong, f"salah (hasil, seharusnya): {wrong}"
    assert len(provinces()) == 38, len(provinces())
    assert set(province_cells().values()) == set(provinces())
    assert region(0.0, 96.0)["provinsi"] == "Tidak Terpetakan"  # laut lepas
    # Jumlah per pulau harus sama dengan total yang tercetak di tabel sumber.
    totals = {"Sumatera": 6_436_649, "Kalimantan": 4_777_905, "Papua": 3_690_921}
    with PEAT_PATH.open(newline="") as handle:
        rows = list(csv.DictReader(handle))
    summed = {
        island: sum(int(r["luas_gambut_ha"]) for r in rows if r["pulau"] == island)
        for island in totals
    }
    assert summed == totals, summed
    assert region(0.507, 101.448)["luas_gambut_ha"] == 3_867_413  # Riau
    assert region(-8.493, 140.404)["wilayah_gambut"] == "Papua (sebelum pemekaran)"
    assert region(-6.200, 106.817)["luas_gambut_ha"] is None  # Jakarta tidak dicakup

    print(f"TEST PASS province grid ({len(CITIES)} kota, total gambut cocok)")


if __name__ == "__main__":
    main()
