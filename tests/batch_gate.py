"""Gerbang batch layer: jumlah silver, paritas Hive dan Spark SQL, pruning, dan HBase.

    python -m tests.batch_gate              # termasuk menjalankan ulang job batch
    python -m tests.batch_gate --skip-build # pakai hasil job terakhir

Menulis ``report/batch/BATCH_REPORT.md``. Perlu data ternormalisasi di HDFS.
"""
import json
import math
import subprocess
import sys
import time
from pathlib import Path

import happybase

from storage import serving_tables
from tests.sql_file import load_queries

ROOT = Path(__file__).resolve().parents[1]
REPORT = ROOT / "report/batch/BATCH_REPORT.md"
BUILD_LOG = ROOT / "report/batch/last_build.json"
HIVE_RESULTS = ROOT / "report/batch/query_results.json"
PRUNED_DAYS = 7
failures, checks = [], []


def check(name: str, condition: bool, detail: str = "") -> None:
    print(f"{'PASS' if condition else 'FAIL'} {name} {detail}", flush=True)
    checks.append((name, condition, detail))
    if not condition:
        failures.append(name)


def run(*command: str, timeout: int = 1200) -> str:
    result = subprocess.run(command, capture_output=True, text=True, cwd=ROOT, timeout=timeout)
    if result.returncode:
        sys.exit(f"Perintah gagal: {' '.join(command)}\n{(result.stdout + result.stderr)[-3000:]}")
    return result.stdout


def tagged_json(output: str, tag: str) -> dict:
    line = next(l for l in output.splitlines() if l.startswith(tag + "="))
    return json.loads(line.split("=", 1)[1])


def hive(sql: str) -> tuple[list[list[str | None]], float]:
    """Baris hasil (tanpa header) dan lamanya, termasuk start beeline."""
    started = time.monotonic()
    lines = [l for l in run("storage/hive.sh", "-e", sql).splitlines() if l.strip()]
    rows = [[None if v == "NULL" else v for v in line.split("\t")] for line in lines[1:]]
    return rows, time.monotonic() - started


def same(left, right) -> bool:
    """Teks dan bilangan bulat harus sama persis; desimal boleh beda karena urutan jumlah."""
    if left == right:
        return True
    if left is None or right is None or (left.isdigit() and right.isdigit()):
        return False
    try:
        return math.isclose(float(left), float(right), rel_tol=1e-6, abs_tol=0.11)
    except (TypeError, ValueError):
        return False


def same_rows(a: list, b: list) -> bool:
    return len(a) == len(b) and all(
        len(x) == len(y) and all(map(same, x, y)) for x, y in zip(a, b)
    )


def markdown_table(header: list[str], rows: list[list]) -> list[str]:
    lines = [f"| {' | '.join(header)} |", f"|{'---|' * len(header)}"]
    return lines + [f"| {' | '.join(str(v) for v in row)} |" for row in rows] + [""]


def main() -> None:
    REPORT.parent.mkdir(parents=True, exist_ok=True)
    if "--skip-build" not in sys.argv:
        print("Menjalankan job batch...", flush=True)
        output = run("docker", "exec", "spark", "spark-submit", "storage/build_batch.py")
        BUILD_LOG.write_text(json.dumps(tagged_json(output, "BATCH_JSON"), indent=1) + "\n")
    build = json.loads(BUILD_LOG.read_text())
    silver, sources = build["silver"], build["sources"]
    check("silver = gabungan unik arsip dan streaming",
          silver["rows"] == silver["distinct_ids"] == sources["expected_ids"],
          f"({silver['rows']:,} baris dari arsip {sources['archive_rows']:,} "
          f"dan streaming {sources['stream_rows']:,})")

    run("storage/hive.sh", "storage/schema/hive_tables.sql")
    partitions = int(hive("SHOW PARTITIONS hotspot_silver")[0].__len__())
    check("Hive mengenali semua partisi tanggal", partitions == silver["dates"],
          f"({partitions:,} dari {silver['dates']:,})")

    spark = tagged_json(
        run("docker", "exec", "spark", "spark-submit", "tests/spark_queries.py"), "QUERY_JSON"
    )
    queries = load_queries()
    hive_results = {}
    for name, sql in queries.items():
        rows, seconds = hive(sql)
        hive_results[name] = {"rows": rows, "seconds": round(seconds, 2)}
        check(f"Hive = Spark SQL: {name}", bool(rows) and same_rows(rows, spark[name]["rows"]),
              f"({len(rows)} baris)")
    HIVE_RESULTS.write_text(json.dumps({"hive": hive_results, "spark": spark}, indent=1) + "\n")
    check("ringkasan gold sama dengan hitungan dari silver",
          same_rows(hive_results["total_silver"]["rows"], hive_results["total_gold"]["rows"]),
          f"({hive_results['total_gold']['rows'][0]})")

    dependency, _ = hive("EXPLAIN DEPENDENCY " + queries["satu_minggu"])
    scanned = json.loads("".join(v for row in dependency for v in row if v))["input_partitions"]
    check("Hive hanya membaca partisi pada rentang filter", len(scanned) == PRUNED_DAYS,
          f"({len(scanned)} dari {partitions:,} partisi)")
    filters = spark["satu_minggu"]["partition_filters"]
    check("Spark SQL memakai PartitionFilters", "acq_date" in filters)

    connection = happybase.Connection("localhost", 9090, timeout=300_000)
    for table, key in ((serving_tables.PROVINCE_DAILY, "province_daily"),
                       (serving_tables.GRID_RISK, "grid_risk"),
                       (serving_tables.GRID_PRIORITY, "grid_priority")):
        stored = sum(1 for _ in connection.table(table).scan(
            batch_size=5000, filter=b"FirstKeyOnlyFilter()"))
        check(f"HBase {table} lengkap", stored == build["gold_rows"][key], f"({stored:,} baris)")
    connection.close()

    lines = [
        "# Laporan Batch Layer", "",
        "Dibuat oleh `tests/batch_gate.py`.", "",
        "## Gerbang", "",
        *markdown_table(["Pemeriksaan", "Hasil", "Angka"],
                        [[n, "LULUS" if ok else "GAGAL", d.strip("()")] for n, ok, d in checks]),
        "## Waktu job batch (detik)", "",
        *markdown_table(list(build["seconds"]), [list(build["seconds"].values())]),
        "## Waktu query (detik, sekali jalan)", "",
        "Waktu Hive termasuk start klien beeline, jadi tidak sebanding langsung dengan Spark.",
        "Query Hive tanpa filter tanggal lambat: satu file kecil per tanggal, dan Tez mode lokal",
        "mengerjakan task bergantian. Jangan menaikkan `tez.am.inline.task.execution.max-tasks`:",
        "saat dicoba (8 task), hasil hitungannya salah. Untuk demo Hive pakai filter tanggal atau",
        "tabel gold.", "",
        *markdown_table(["Query", "Hive (Tez)", "Spark SQL"],
                        [[n, hive_results[n]["seconds"], spark[n]["seconds"]] for n in queries]),
        "## Partition pruning", "",
        f"- Hive `EXPLAIN DEPENDENCY`: {len(scanned)} dari {partitions:,} partisi dibaca.",
        f"- Spark: `{filters}`", "",
        "## Tren tahunan kebakaran vegetasi (satelit S-NPP)", "",
        *markdown_table(["Tahun", "Deteksi", "Rata-rata FRP (MW)"],
                        hive_results["tren_tahunan_snpp"]["rows"]),
        "## Provinsi yang punya lahan gambut", "",
        *markdown_table(["Wilayah gambut", "Luas gambut (ha)", "Deteksi", "Total FRP (MW)"],
                        hive_results["energi_provinsi_bergambut"]["rows"]),
        f"## Prioritas grid, {build['days']} hari sampai {build['as_of']}", "",
        "Heuristik kelompok, lihat `storage/gold.py`.", "",
        *markdown_table(
            ["Peringkat", "Grid", "Provinsi", "Deteksi", "Darurat", "Skor", "Tingkat"],
            [[r[k] for k in ("priority_rank", "grid_id", "provinsi", "hotspot_count",
                             "critical_count", "score", "alert_level")]
             for r in build["top_priority"]]),
    ]
    REPORT.write_text("\n".join(lines))
    print("GATE FAIL " + ", ".join(failures) if failures else "GATE PASS batch")
    sys.exit(bool(failures))


if __name__ == "__main__":
    main()
