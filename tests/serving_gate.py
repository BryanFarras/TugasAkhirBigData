"""Gerbang serving: endpoint, kecocokan angka dengan Hive dan HBase, latensi, dan dashboard.

    docker compose up -d --wait
    python -m tests.serving_gate

Perlu hasil ``tests.batch_gate`` (angka pembanding dari Hive) dan data streaming di HBase.
Menulis ``report/serving/SERVING_REPORT.md``.
"""
import datetime as dt
import json
import math
import os
import statistics
import subprocess
import sys
import time
from pathlib import Path

import happybase
import requests
from streamlit.testing.v1 import AppTest

from storage.hbase_sink import RECENT_TABLE
from storage.serving_tables import GRID_PRIORITY, GRID_RISK

ROOT = Path(__file__).resolve().parents[1]
API = "http://localhost:8000/api/v1"
DASHBOARD = "http://localhost:8501"
REPORT = ROOT / "report/serving/SERVING_REPORT.md"
HIVE = json.loads((ROOT / "report/batch/query_results.json").read_text())["hive"]
MAX_MEAN_MS = 150
REQUESTS = 30
BROKEN_PORT = 8011
# Parameter sama dengan yang dipakai dashboard, ditambah bentuk terberat tiap endpoint.
LATENCY_PATHS = (
    "/hotspots/recent",
    "/hotspots/recent?limit=1000",
    "/hotspots/recent?grid_id={grid}",
    "/alerts/critical?limit=200",
    "/alerts/clusters?limit=200",
    "/alerts/clusters?limit=200&provinsi=Riau",
    "/alerts/critical?limit=200&provinsi=Riau",
    "/analytics/coverage",
    "/analytics/provinces",
    "/analytics/provinces?satellite=all&start_date=2023-10-01&end_date=2023-10-07",
    "/analytics/trends?granularity=daily&satellite=all",
    "/analytics/trends?granularity=monthly",
    "/analytics/trends?granularity=yearly&provinsi=Riau",
    "/grids/risk",
    "/priority?top_n=10",
    "/health",
)
failures, checks = [], []
session = requests.Session()


def check(name: str, condition: bool, detail: str = "") -> None:
    print(f"{'PASS' if condition else 'FAIL'} {name} {detail}", flush=True)
    checks.append((name, bool(condition), detail))
    if not condition:
        failures.append(name)


def get(path: str, **params) -> dict:
    response = session.get(API + path, params=params, timeout=60)
    response.raise_for_status()
    return response.json()


def check_batch_numbers() -> None:
    """Angka API (dari HBase) harus sama dengan hitungan Hive atas silver di HDFS."""
    total, critical, frp = HIVE["total_silver"]["rows"][0]
    provinces = get("/analytics/provinces", satellite="all")["data"]
    api_total = sum(p["hotspot_count"] for p in provinces)
    api_critical = sum(p["critical_count"] for p in provinces)
    check("total deteksi dan darurat = Hive", (api_total, api_critical) == (int(total), int(critical)),
          f"({api_total:,} deteksi, {api_critical:,} darurat)")
    check("total FRP = Hive",
          math.isclose(sum(p["total_frp"] for p in provinces), float(frp), rel_tol=1e-6))
    check("coverage = Hive", get("/analytics/coverage")["hotspot_count"] == int(total))

    expected = {r[0]: (int(r[1]), int(r[2])) for r in HIVE["per_provinsi"]["rows"]}
    actual = {p["provinsi"]: (p["hotspot_count"], p["critical_count"]) for p in provinces}
    check("angka tiap provinsi = Hive", actual == expected, f"({len(actual)} provinsi)")

    expected = {r[0]: int(r[1]) for r in HIVE["tren_tahunan_snpp"]["rows"]}
    points = get("/analytics/trends", granularity="yearly", satellite="N")["data"]
    actual = {p["period_start"][:4]: p["hotspot_count"] for p in points}
    check("tren tahunan S-NPP = Hive", actual == expected, f"({len(actual)} tahun)")

    expected = {r[0]: int(r[1]) for r in HIVE["satu_minggu"]["rows"]}
    week = get("/analytics/provinces", satellite="all",
               start_date="2023-10-01", end_date="2023-10-07")["data"]
    check("filter satu minggu = Hive",
          {p["provinsi"]: p["hotspot_count"] for p in week} == expected,
          f"({sum(expected.values()):,} deteksi)")

    sums = {
        granularity: sum(p["hotspot_count"] for p in get(
            "/analytics/trends", granularity=granularity, satellite="all")["data"])
        for granularity in ("daily", "weekly", "monthly", "yearly")
    }
    check("jumlah harian, mingguan, bulanan, tahunan konsisten",
          set(sums.values()) == {int(total)}, f"({sums})")


def check_serving_tables(connection) -> None:
    def count(table: str) -> int:
        scan = connection.table(table).scan(batch_size=5000, filter=b"FirstKeyOnlyFilter()")
        return sum(1 for _ in scan)

    risk = get("/grids/risk")
    check("zona kerawanan lengkap", risk["count"] == count(GRID_RISK), f"({risk['count']} grid)")

    plan = get("/priority", top_n=500)
    items = plan["data"]
    check("prioritas lengkap dan urut",
          plan["count"] == count(GRID_PRIORITY)
          and [i["priority_rank"] for i in items] == list(range(1, len(items) + 1))
          and all(a["score"] >= b["score"] for a, b in zip(items, items[1:])),
          f"({len(items)} grid, {plan['window_start']} sampai {plan['window_end']})")
    minimum = {level["name"]: level["min_score"] for level in plan["levels"]}
    wrong = [
        i["grid_id"] for i in items
        if i["alert_level"] != next(
            name for name, score in sorted(minimum.items(), key=lambda kv: -kv[1])
            if score == 0 or (i["critical_count"] > 0 and i["score"] >= score))
    ]
    check("tingkat tiap grid sesuai aturan", not wrong, str(wrong[:5]) if wrong else "")


def check_speed_layer(connection) -> str:
    rows = get("/hotspots/recent", limit=1000)["data"]
    stored = sum(1 for _ in connection.table(RECENT_TABLE).scan(
        limit=1000, filter=b"FirstKeyOnlyFilter()"))
    times = [(r["acq_date"], r["acq_time"]) for r in rows]
    check("titik terbaru lengkap dan urut waktu",
          rows and len(rows) == stored and times == sorted(times, reverse=True),
          f"({len(rows):,} baris, terbaru {times[0] if times else '-'})")
    check("setiap titik punya provinsi dan koordinat",
          all(r["provinsi"] and r["latitude"] is not None for r in rows))
    grid = rows[0]["grid_id"] if rows else "g091099"
    in_grid = get("/hotspots/recent", grid_id=grid)["data"]
    check("pencarian per grid", in_grid and {r["grid_id"] for r in in_grid} == {grid},
          f"({grid}, {len(in_grid)} baris)")

    alerts = get("/alerts/critical", limit=1000)["data"]
    check("alert darurat sesuai aturan",
          alerts and all(a["is_critical"] and a["confidence"] == "high" and a["frp"] >= 20
                         and a["source_type"] in (0, None) for a in alerts),
          f"({len(alerts)} baris)")

    episodes = get("/alerts/clusters", limit=200)["data"]
    overlapping = [
        (a["grid_id"], a["window_start"]) for i, a in enumerate(episodes)
        for b in episodes[i + 1:]
        if a["grid_id"] == b["grid_id"]
        and a["window_start"] < b["window_end"] and b["window_start"] < a["window_end"]
    ]
    check("klaster di atas 100 MW dan tidak tumpang tindih",
          episodes and not overlapping and all(e["total_frp"] > 100 for e in episodes),
          f"({len(episodes)} kejadian)")
    return grid


def check_province_alerts() -> None:
    """Filter provinsi di server harus menemukan alert yang tertimbun di daftar nasional."""
    everything = get("/alerts/critical", limit=5000)["data"]
    province = everything[-1]["provinsi"]  # pemilik alert paling lama
    only = get("/alerts/critical", limit=5000, provinsi=province)["data"]
    expected = [a["hotspot_id"] for a in everything if a["provinsi"] == province]
    check("alert darurat per provinsi lengkap",
          [a["hotspot_id"] for a in only] == expected, f"({province}, {len(only)} baris)")
    episodes = get("/alerts/clusters", limit=200)["data"]
    province = episodes[-1]["provinsi"]
    only = get("/alerts/clusters", limit=200, provinsi=province)["data"]
    check("klaster per provinsi",
          only and {e["provinsi"] for e in only} == {province}
          and len(only) >= sum(e["provinsi"] == province for e in episodes),
          f"({province}, {len(only)} kejadian)")


def check_errors() -> None:
    bad = (
        "/hotspots/recent?limit=0", "/hotspots/recent?limit=5001",
        "/hotspots/recent?grid_id=abc", "/alerts/clusters?limit=0",
        "/alerts/critical?provinsi=Atlantis",
        "/analytics/trends?granularity=hourly", "/analytics/provinces?satellite=X",
        "/analytics/provinces?sort_by=nama",
        "/analytics/provinces?start_date=2024-02-01&end_date=2024-01-01", "/priority?top_n=0",
    )
    codes = {path: session.get(API + path, timeout=30).status_code for path in bad}
    check("parameter salah dibalas 422", set(codes.values()) == {422},
          f"({len(bad)} kasus)" if set(codes.values()) == {422} else str(codes))

    # API kedua yang sengaja diarahkan ke port HBase kosong.
    server = subprocess.Popen(
        [sys.executable, "-m", "uvicorn", "serving.main:app", "--port", str(BROKEN_PORT)],
        cwd=ROOT, env={**os.environ, "HBASE_PORT": "1"},
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
    )
    try:
        broken = f"http://127.0.0.1:{BROKEN_PORT}/api/v1"
        wait_for(broken + "/health")
        codes = [requests.get(broken + path, timeout=30).status_code
                 for path in ("/hotspots/recent", "/analytics/provinces", "/priority")]
        health = requests.get(broken + "/health", timeout=30).json()
        check("HBase mati dibalas 503 dan health degraded",
              codes == [503, 503, 503] and health["status"] == "degraded"
              and not health["components"]["hbase"]["ok"], f"({codes}, {health['status']})")
    finally:
        server.terminate()
        server.wait(timeout=20)


def wait_for(url: str, seconds: int = 30) -> None:
    deadline = time.monotonic() + seconds
    while True:
        try:
            requests.get(url, timeout=10)
            return
        except requests.RequestException:
            if time.monotonic() > deadline:
                raise
            time.sleep(0.5)


def measure_latency(grid: str) -> list[list]:
    results = []
    for template in LATENCY_PATHS:
        path = template.format(grid=grid)
        session.get(API + path, timeout=60).raise_for_status()  # pemanasan
        times = []
        for _ in range(REQUESTS):
            started = time.perf_counter()
            session.get(API + path, timeout=60).raise_for_status()
            times.append((time.perf_counter() - started) * 1000)
        times.sort()
        mean = statistics.fmean(times)
        p95 = times[math.ceil(0.95 * len(times)) - 1]
        results.append([path, round(mean, 1), round(p95, 1), round(times[-1], 1)])
        check(f"latensi rata-rata < {MAX_MEAN_MS} ms: {path}", mean < MAX_MEAN_MS,
              f"(rata-rata {mean:.1f} ms, p95 {p95:.1f} ms)")
    return results


def open_page(page: str | None = None) -> AppTest:
    app = AppTest.from_file(str(ROOT / "dashboard/app.py"), default_timeout=120).run()
    if page:
        app.radio[0].set_value(page).run()
    return app


def check_dashboard() -> None:
    check("dashboard di Docker sehat",
          requests.get(DASHBOARD + "/_stcore/health", timeout=10).text.strip() == "ok")

    app = open_page()
    check("halaman peta: ringkasan, peta, dan dua tabel peringatan",
          not app.exception and len(app.metric) == 3 and len(app.dataframe) == 2
          and len(app.get("component_instance")) == 1,
          f"({[m.value for m in app.metric]})")
    newest = get("/hotspots/recent", limit=1)["data"][0]
    latest = dt.datetime.strptime(f"{newest['acq_date']} {newest['acq_time']}", "%Y-%m-%d %H%M")
    since = str(latest - dt.timedelta(hours=24))
    expected = any(c["window_end"] >= since for c in get("/alerts/clusters", limit=200)["data"])
    shown = app.error if expected else app.success
    check("halaman peta: banner klaster sesuai data API",
          any("klaster" in element.value for element in shown),
          "(ada klaster)" if expected else "(tidak ada klaster)")
    next(c for c in app.checkbox if c.label == "Zona kerawanan grid").check().run()
    check("halaman peta: zona kerawanan bisa dinyalakan",
          not app.exception and not app.warning)
    next(s for s in app.selectbox if s.label == "Provinsi").set_value("Sumatera Utara").run()
    check("halaman peta: filter provinsi", not app.exception and len(app.metric) == 3)

    app = open_page("Analitik historis")
    check("halaman analitik: ringkasan, tiga grafik, dan tabel",
          not app.exception and not app.error and len(app.metric) == 4
          and len(app.get("plotly_chart")) == 3 and len(app.dataframe) == 1,
          f"({[m.value for m in app.metric]})")
    next(s for s in app.selectbox if s.label == "Provinsi").set_value("Riau").run()
    check("halaman analitik: filter provinsi", not app.exception and len(app.metric) == 4)

    app = open_page("Prioritas penanganan")
    check("halaman prioritas: tabel rencana, unduhan CSV, dan peta",
          not app.exception and len(app.metric) == 3 and len(app.dataframe) == 2
          and len(app.get("download_button")) == 1 and len(app.get("component_instance")) == 1,
          f"({[m.value for m in app.metric]})")

    before = [m.value for m in app.metric]
    app.slider[0].set_value(50).run()
    check("halaman prioritas: kebutuhan darurat tidak ikut berubah dengan slider",
          not app.exception and [m.value for m in app.metric] == before, f"({before})")

    app = open_page("Status sistem")
    statuses = list(app.dataframe[0].value["Status"]) if app.dataframe else []
    check("halaman status: semua komponen baik",
          not app.exception and len(statuses) == 4 and all("baik" in s for s in statuses),
          str(statuses))

    code = (
        "from streamlit.testing.v1 import AppTest\n"
        "app = AppTest.from_file('dashboard/app.py', default_timeout=60).run()\n"
        "pages = ['Analitik historis', 'Prioritas penanganan', 'Status sistem']\n"
        "ok = not app.exception and bool(app.error)\n"
        "for page in pages:\n"
        "    app.radio[0].set_value(page).run()\n"
        "    ok = ok and not app.exception and bool(app.error)\n"
        "raise SystemExit(0 if ok else 1)\n"
    )
    result = subprocess.run(
        [sys.executable, "-c", code], cwd=ROOT, capture_output=True, timeout=300,
        env={**os.environ, "API_URL": "http://127.0.0.1:1/api/v1"},
    )
    check("API mati: dashboard menampilkan pesan, bukan crash", result.returncode == 0)


def table(header: list[str], rows: list[list]) -> list[str]:
    lines = [f"| {' | '.join(header)} |", f"|{'---|' * len(header)}"]
    return lines + [
        f"| {' | '.join(str(v).replace('|', '/') for v in row)} |" for row in rows
    ] + [""]


def main() -> None:
    wait_for(API + "/health")
    connection = happybase.Connection("localhost", 9090, timeout=120_000)
    try:
        check("semua komponen sehat", get("/health")["status"] == "ok")
        check_batch_numbers()
        check_serving_tables(connection)
        grid = check_speed_layer(connection)
    finally:
        connection.close()
    check_province_alerts()
    check_errors()
    latency = measure_latency(grid)
    overall = statistics.fmean(row[1] for row in latency)
    check_dashboard()

    REPORT.parent.mkdir(parents=True, exist_ok=True)
    REPORT.write_text("\n".join([
        "# Laporan Serving Layer", "",
        "Dibuat oleh `tests/serving_gate.py` terhadap API dan dashboard di Docker Compose.", "",
        "## Gerbang", "",
        *table(["Pemeriksaan", "Hasil", "Angka"],
               [[n, "LULUS" if ok else "GAGAL", d.strip("()")] for n, ok, d in checks
                if not n.startswith("latensi")]),
        "## Latensi API (milidetik)", "",
        f"{REQUESTS} request berurutan per baris dari host, setelah satu request pemanasan. "
        f"Batas: rata-rata di bawah {MAX_MEAN_MS} ms. Rata-rata seluruh baris: "
        f"{overall:.1f} ms.", "",
        *table(["Endpoint", "Rata-rata", "p95", "Maksimum"], latency),
    ]))
    print("GATE FAIL " + ", ".join(failures) if failures else "GATE PASS serving")
    sys.exit(bool(failures))


if __name__ == "__main__":
    main()
