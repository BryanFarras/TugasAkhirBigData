"""Cek gerbang data dan tulis laporan kualitas dari keluaran job normalisasi.

    docker exec spark spark-submit storage/normalize_firms.py | python -m storage.quality_report

Keluar dengan status 1 jika jumlah baris tidak klop atau ``hotspot_id`` tidak unik.
"""
import collections
import csv
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
MANIFEST = ROOT / "data/firms_manifest.csv"
OUTPUT_DIR = ROOT / "report/data_quality"
SOURCE_TYPES = {
    0: "kebakaran vegetasi (diduga)",
    1: "gunung api aktif",
    2: "sumber panas statis di darat",
    3: "lepas pantai",
}
SATELLITES = {"N": "S-NPP", "N20": "NOAA-20"}
UNMAPPED_LIMIT = 0.005


def gate_checks(q: dict, manifest: dict[str, int]) -> list[tuple[str, bool, str]]:
    raw = q["raw_rows_by_file"]
    total = sum(raw.values())
    rejected = sum(r["count"] for r in q["rejected_by_reason"])
    stored = q["normalized"]["rows"]
    expected = q["distinct_detections"]
    duplicates = q["valid_rows"] - expected
    unmapped_share = q["unmapped_rows"] / max(q["vegetation_rows"], 1)
    return [
        ("Baris tiap file di Spark sama dengan manifes", raw == manifest,
         f"{len(raw)} file, {total:,} baris"),
        ("Mentah = ditolak + valid", total == rejected + q["valid_rows"],
         f"{total:,} = {rejected:,} + {q['valid_rows']:,}"),
        ("Tersimpan = valid dikurangi duplikat", stored == expected,
         f"{stored:,} tersimpan, {expected:,} deteksi unik, {duplicates:,} duplikat"),
        ("hotspot_id unik", q["normalized"]["distinct_ids"] == stored,
         f"{q['normalized']['distinct_ids']:,} id untuk {stored:,} baris"),
        (f"Titik tanpa provinsi di bawah {UNMAPPED_LIMIT:.1%}", unmapped_share < UNMAPPED_LIMIT,
         f"{q['unmapped_rows']:,} deteksi vegetasi ({unmapped_share:.3%})"),
    ]


def table(header: list[str], rows: list[list]) -> list[str]:
    def cell(value):
        return f"{value:,}" if isinstance(value, int) else str(value)

    lines = [f"| {' | '.join(header)} |", f"|{'---|' * len(header)}"]
    return lines + [f"| {' | '.join(cell(v) for v in row)} |" for row in rows] + [""]


def render(q: dict, checks: list) -> str:
    stored = q["normalized"]
    years = collections.defaultdict(dict)
    for row in q["by_year_satellite"]:
        years[row["acq_year"]][row["satellite"]] = row["count"]
    quantiles = dict(zip(["min", "p25", "median", "p75", "p95", "p99", "maks"], q["frp_quantiles"]))
    vegetation = q["vegetation_rows"]

    lines = [
        "# Laporan Kualitas Data: Arsip NASA FIRMS VIIRS Indonesia",
        "",
        "Dibuat otomatis oleh `storage/quality_report.py` dari hasil job `storage/normalize_firms.py`.",
        "Sumber dan checksum tiap file ada di `data/firms_manifest.csv`.",
        "",
        "## Gerbang",
        "",
        *table(["Pemeriksaan", "Hasil", "Angka"],
               [[name, "LULUS" if ok else "GAGAL", detail] for name, ok, detail in checks]),
        "## Cakupan",
        "",
        f"- {stored['rows']:,} deteksi, {stored['first_date']} sampai {stored['last_date']}, "
        f"{stored['distinct_dates']:,} tanggal berbeda.",
        f"- {vegetation:,} deteksi kebakaran vegetasi pada {q['vegetation_cells']} sel grid 1 derajat.",
        f"- {q['critical_rows']:,} di antaranya darurat (confidence high dan FRP >= 20 MW).",
        "",
        "## Baris per tahun dan satelit",
        "",
        *table(["Tahun", *SATELLITES.values(), "Total"],
               [[str(year), *[years[year].get(s, 0) for s in SATELLITES], sum(years[year].values())]
                for year in sorted(years)]),
        "## Jenis sumber panas (kolom `type`)",
        "",
        "Hanya jenis 0 yang dipakai untuk analisis kebakaran.",
        "",
        *table(["type", "Arti", "Baris"],
               [[str(r["source_type"]), SOURCE_TYPES.get(r["source_type"], "tidak dikenal"), r["count"]]
                for r in q["by_source_type"]]),
        "## Confidence dan FRP (kebakaran vegetasi)",
        "",
        *table(["Confidence", "Baris"],
               [[r["confidence"], r["count"]] for r in q["by_confidence"]]),
        *table([*quantiles, "rata-rata"],
               [[*[round(v, 2) for v in quantiles.values()], round(q["frp_mean"], 2)]]),
        "## Per provinsi (kebakaran vegetasi, 2012-2025)",
        "",
        "Provinsi ditentukan lewat tabel grid 0,1 derajat `data/ref_province_cells.csv`.",
        "",
        *table(["Provinsi", "Deteksi", "Darurat", "Total FRP (MW)"],
               [[r["provinsi"], r["count"], r["critical"], f"{r['total_frp']:,.1f}"]
                for r in q["by_province"]]),
    ]
    return "\n".join(lines)


def main() -> None:
    found = [line for line in sys.stdin if line.startswith("QUALITY_JSON=")]
    if not found:
        sys.exit("Tidak ada baris QUALITY_JSON; job normalisasi gagal.")
    q = json.loads(found[-1].split("=", 1)[1])
    with MANIFEST.open(newline="") as handle:
        manifest = {row["file"]: int(row["rows"]) for row in csv.DictReader(handle)}

    checks = gate_checks(q, manifest)
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    (OUTPUT_DIR / "firms_quality.json").write_text(json.dumps(q, indent=1) + "\n")
    (OUTPUT_DIR / "FIRMS_QUALITY.md").write_text(render(q, checks))
    for name, ok, detail in checks:
        print(f"{'PASS' if ok else 'FAIL'} {name}: {detail}")
    if not all(ok for _, ok, _ in checks):
        sys.exit(1)


if __name__ == "__main__":
    main()
