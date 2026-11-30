"""Pemetaan koordinat ke provinsi lewat grid 0,1 derajat (tanpa dependensi Spark).

``data/ref_province_cells.csv`` dibuat oleh ``storage.build_province_grid``;
atribut per provinsi ada di ``data/ref_provinsi.csv``. Grid 1 derajat (``grid_id``)
tetap dipakai sebagai unit rowkey dan prioritas.
"""
import csv
import math
from functools import lru_cache
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
CELLS_PATH = ROOT / "data/ref_province_cells.csv"
PROVINCES_PATH = ROOT / "data/ref_provinsi.csv"
UNMAPPED = "Tidak Terpetakan"
CELLS_PER_DEGREE = 10
# Kotak batas wilayah Indonesia, sedikit dilonggarkan.
LAT_RANGE = (-11.5, 6.5)
LON_RANGE = (94.5, 141.5)
# Digeser supaya lintang selatan tetap bilangan positif di dalam id sel.
LAT_OFFSET = 90 * CELLS_PER_DEGREE


def grid_id(latitude: float, longitude: float) -> str:
    """Sel 1 derajat; harus sama dengan ``storage.firms.grid_id`` di sisi Spark."""
    return f"g{math.floor(latitude) + 90:03d}{math.floor(longitude):03d}"


def grid_bounds(grid: str) -> dict:
    """Sudut barat daya dan timur laut sebuah sel grid 1 derajat (kebalikan ``grid_id``)."""
    south, west = int(grid[1:4]) - 90, int(grid[4:])
    return {"lat_min": south, "lon_min": west, "lat_max": south + 1, "lon_max": west + 1}


def cell_id(latitude: float, longitude: float) -> str:
    """Harus sama dengan ``storage.firms.province_cell_id`` di sisi Spark."""
    row = math.floor(latitude * CELLS_PER_DEGREE) + LAT_OFFSET
    column = math.floor(longitude * CELLS_PER_DEGREE)
    return f"c{row:04d}{column:04d}"


@lru_cache(maxsize=1)
def province_cells() -> dict[str, str]:
    with CELLS_PATH.open(newline="") as handle:
        return {row["cell_id"]: row["provinsi"] for row in csv.DictReader(handle)}


@lru_cache(maxsize=1)
def provinces() -> dict[str, dict]:
    with PROVINCES_PATH.open(newline="") as handle:
        return {
            row["provinsi"]: {
                "pulau": row["pulau"],
                # Luas milik wilayah gambut; bisa dipakai bersama oleh beberapa provinsi.
                "wilayah_gambut": row["wilayah_gambut"] or None,
                "luas_gambut_ha": float(row["luas_gambut_ha"]) if row["luas_gambut_ha"] else None,
            }
            for row in csv.DictReader(handle)
        }


def region(latitude: float, longitude: float) -> dict:
    """Provinsi, pulau, dan wilayah gambut untuk satu titik."""
    name = province_cells().get(cell_id(latitude, longitude), UNMAPPED)
    unknown = {"pulau": UNMAPPED, "wilayah_gambut": None, "luas_gambut_ha": None}
    attributes = provinces().get(name, unknown)
    return {"provinsi": name, **attributes}
