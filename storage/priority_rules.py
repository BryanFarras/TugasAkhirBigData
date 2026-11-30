"""Aturan prioritas penanganan, dipakai job batch (Spark) dan API (tanpa Spark).

Heuristik buatan kelompok, bukan standar operasional instansi mana pun.
"""
# Bobot indeks prioritas.
WEIGHT_DENSITY, WEIGHT_PEAK_FRP, WEIGHT_PEAT = 0.40, 0.35, 0.25
# (nama, skor minimum, helikopter water bombing, regu darat, liter air)
PRIORITY_LEVELS = (
    ("DARURAT TINGKAT 1", 0.70, 3, 6, 60_000),
    ("DARURAT TINGKAT 2", 0.40, 2, 4, 35_000),
    ("SIAGA", 0.0, 1, 2, 15_000),
)
