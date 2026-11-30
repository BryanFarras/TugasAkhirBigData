"""Dashboard pemantauan karhutla.

    docker compose up -d dashboard      # http://localhost:8501
    streamlit run dashboard/app.py      # di host, dengan API di localhost:8000

Tata letak (banner peringatan, ringkasan, peta berlapis, grafik, tabel rencana yang bisa
diunduh) diadaptasi dari rancangan dashboard Bryan.
"""
import datetime as dt
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import pandas as pd
import plotly.express as px
import streamlit as st
from streamlit_folium import st_folium

from dashboard import data, maps

ALL_PROVINCES = "Semua provinsi"
ALERT_LIMIT = 200
REFRESH = {"Mati": None, "5 detik": 5, "10 detik": 10, "30 detik": 30}
SATELLITES = {"Suomi NPP (2012-2025)": "N", "NOAA-20 (2018-2025)": "N20", "Keduanya": "all"}
MEASURES = {
    "Jumlah deteksi": "hotspot_count",
    "Total FRP (MW)": "total_frp",
    "Deteksi darurat": "critical_count",
}
MONTHS = ["Jan", "Feb", "Mar", "Apr", "Mei", "Jun", "Jul", "Agu", "Sep", "Okt", "Nov", "Des"]
SERIES_COLOR = "#2a78d6"


def number(value: float) -> str:
    """Pemisah ribuan gaya Indonesia."""
    return f"{value:,.0f}".replace(",", ".")


def table(rows: list[dict], columns: dict[str, str]) -> pd.DataFrame:
    frame = pd.DataFrame(rows, columns=list(columns))
    return frame.rename(columns=columns)


def bar_chart(frame: pd.DataFrame, x: str, y: str, labels: dict, **options):
    figure = px.bar(frame, x=x, y=y, labels=labels, **options)
    figure.update_traces(marker_color=SERIES_COLOR, marker_cornerradius=4)
    figure.update_layout(margin=dict(l=0, r=0, t=8, b=0), bargap=0.15, height=360)
    return figure


# ---------------------------------------------------------------------------
# Operasional (speed layer)
# ---------------------------------------------------------------------------
def operational(options: dict) -> None:
    province = options["province"]
    chosen = None if province == ALL_PROVINCES else province
    try:
        recent = data.fetch("/hotspots/recent", limit=options["limit"])["data"]
        # Peringatan disaring di server, supaya filter provinsi tidak melewatkan apa pun.
        clusters = data.fetch("/alerts/clusters", limit=ALERT_LIMIT, provinsi=chosen)["data"]
        critical = data.fetch("/alerts/critical", limit=ALERT_LIMIT, provinsi=chosen)["data"]
    except data.ApiError as error:
        st.error(str(error))
        return
    if not recent:
        st.info(
            "Belum ada data streaming. Jalankan producer: "
            "`python -m ingestion.kafka_producer --start 2025-09-01 --end 2025-09-07`"
        )
        return

    points = [
        p for p in recent
        if (chosen is None or p.get("provinsi") == chosen) and p["frp"] >= options["min_frp"]
        and p["confidence"] in options["confidence"]
        and p.get("latitude") is not None and p.get("longitude") is not None
    ]
    newest = recent[0]
    # Peringatan hanya untuk 24 jam sampai deteksi terbaru; yang lebih lama cukup di tabel.
    latest = dt.datetime.strptime(f"{newest['acq_date']} {newest['acq_time']}", "%Y-%m-%d %H%M")
    since = str(latest - dt.timedelta(hours=24))
    current = [c for c in clusters if c["window_end"] >= since]

    if current:
        strongest = max(current, key=lambda c: c["total_frp"])
        count = f"setidaknya {len(current)}" if len(current) == ALERT_LIMIT else len(current)
        st.error(
            f"**Peringatan klaster:** {count} kejadian dengan total FRP di atas 100 MW "
            f"per grid dalam 24 jam terakhir data. Terkuat: "
            f"**{strongest.get('provinsi') or '-'}** (grid {strongest['grid_id']}), "
            f"{number(strongest['total_frp'])} MW dari {strongest['hotspot_count']} titik, "
            f"{strongest['window_start']} sampai {strongest['window_end']} UTC.",
            icon="⚠️",
        )
    else:
        st.success("Tidak ada peringatan klaster dalam 24 jam terakhir data.", icon="✅")

    by_province = pd.Series([p.get("provinsi") for p in points], dtype="object").value_counts()
    first, second, third = st.columns(3)
    first.metric("Titik ditampilkan", number(len(points)))
    second.metric("Titik darurat", number(sum(p["is_critical"] for p in points)))
    third.metric("Total FRP (MW)", number(sum(p["frp"] for p in points)))
    if chosen is None and len(by_province):
        st.markdown(
            f"Provinsi dengan titik terbanyak: **{by_province.index[0]}** "
            f"({number(by_province.iloc[0])} titik)."
        )

    scope = f" Peta hanya memuat titik {chosen} yang termasuk di dalamnya." if chosen else ""
    st.caption(
        f"Dari {number(len(recent))} deteksi terbaru nasional di HBase.{scope} "
        "Waktu akuisisi terbaru "
        f"{newest['acq_date']} {newest['acq_time']} UTC. Diperbarui "
        f"{dt.datetime.now(dt.timezone.utc):%H:%M:%S} UTC."
    )

    risk = []
    if options["show_risk"]:
        try:
            risk = data.fetch_batch("/grids/risk")["data"]
        except data.ApiError as error:
            st.warning(f"Zona kerawanan tidak tersedia. {error}")
    st_folium(
        maps.base_map(),
        feature_group_to_add=maps.hotspot_layers(
            points, risk,
            show_heatmap=options["show_heatmap"], show_markers=options["show_markers"],
        ),
        key="peta_operasional", height=540, use_container_width=True, returned_objects=[],
    )
    legend = [
        f"<span style='color:{maps.CRITICAL_COLOR}'>●</span> titik darurat "
        "(kebakaran vegetasi, confidence high, dan FRP ≥ 20 MW)",
        f"<span style='color:{maps.NORMAL_COLOR}'>●</span> titik lain",
    ]
    if risk:
        legend.append("kerawanan historis grid: " + " ".join(
            f"<span style='color:{color}'>■</span> {level.replace('_', ' ').lower()}"
            for level, color in maps.RISK_COLORS.items()
        ))
    st.markdown(" &nbsp;·&nbsp; ".join(legend), unsafe_allow_html=True)

    st.subheader("Klaster FRP tinggi")
    st.dataframe(
        table(clusters[:15], {
            "window_start": "Mulai (UTC)", "window_end": "Selesai (UTC)",
            "provinsi": "Provinsi", "grid_id": "Grid", "hotspot_count": "Titik",
            "total_frp": "Total FRP (MW)",
        }),
        hide_index=True, width="stretch",
    )
    st.subheader("Titik darurat terbaru")
    st.dataframe(
        table(critical[:15], {
            "acq_date": "Tanggal", "acq_time": "Jam (UTC)", "provinsi": "Provinsi",
            "grid_id": "Grid", "frp": "FRP (MW)",
        }),
        hide_index=True, width="stretch",
    )


# ---------------------------------------------------------------------------
# Analitik historis (batch layer)
# ---------------------------------------------------------------------------
def analytics(options: dict) -> None:
    coverage = data.fetch_batch("/analytics/coverage")
    first = dt.date.fromisoformat(coverage["first_date"])
    last = dt.date.fromisoformat(coverage["last_date"])

    one, two = st.columns(2)
    three, four = st.columns(2)
    start = one.date_input("Dari tanggal", first, min_value=first, max_value=last)
    end = two.date_input("Sampai tanggal", last, min_value=first, max_value=last)
    satellite = SATELLITES[three.selectbox("Satelit", list(SATELLITES))]
    measure_label = four.selectbox("Ukuran", list(MEASURES))
    measure = MEASURES[measure_label]
    if start > end:
        st.warning("Tanggal awal lebih besar dari tanggal akhir.")
        return
    if satellite == "all":
        st.caption(
            "Gabungan dua satelit tidak sebanding antar tahun karena NOAA-20 baru ada "
            "sejak 2018."
        )

    period = {"start_date": start.isoformat(), "end_date": end.isoformat(), "satellite": satellite}
    province = None if options["province"] == ALL_PROVINCES else options["province"]
    provinces = data.fetch_batch("/analytics/provinces", sort_by=measure, **period)["data"]
    monthly = data.fetch_batch(
        "/analytics/trends", granularity="monthly", provinsi=province, **period
    )["data"]
    if province:
        provinces_shown = [p for p in provinces if p["provinsi"] == province]
    else:
        provinces_shown = provinces
    if not monthly:
        st.info("Tidak ada deteksi kebakaran vegetasi pada pilihan ini.")
        return

    series = pd.DataFrame(monthly)
    series["period_start"] = pd.to_datetime(series["period_start"])
    total = int(series["hotspot_count"].sum())
    peat = sum(p["hotspot_count"] for p in provinces_shown if p["luas_gambut_ha"])
    first_m, second_m = st.columns(2)
    third_m, fourth_m = st.columns(2)
    first_m.metric("Deteksi kebakaran vegetasi", number(total))
    second_m.metric("Deteksi darurat", number(series["critical_count"].sum()))
    third_m.metric("Total FRP (MW)", number(series["total_frp"].sum()))
    fourth_m.metric(
        "Di provinsi bergambut", f"{peat / total:.0%}",
        help="Bagian deteksi yang berada di provinsi dengan data luas gambut. Bukan berarti "
        "titik apinya tepat di lahan gambut.",
    )

    scope = province or "seluruh Indonesia"
    st.subheader("10 provinsi teratas, seluruh Indonesia")
    figure = bar_chart(
        pd.DataFrame(provinces[:10]), measure, "provinsi",
        {measure: measure_label, "provinsi": ""}, orientation="h",
    )
    figure.update_yaxes(categoryorder="total ascending", dtick=1)
    st.plotly_chart(figure, width="stretch")

    st.subheader(f"Pola musiman, {scope}")
    season = series.groupby(series["period_start"].dt.month)[measure].sum()
    season = season.reindex(range(1, 13), fill_value=0)
    figure = bar_chart(
        pd.DataFrame({"bulan": MONTHS, measure: season.to_numpy()}), "bulan", measure,
        {measure: measure_label, "bulan": ""},
    )
    figure.update_xaxes(dtick=1)
    st.plotly_chart(figure, width="stretch")

    years = series.groupby(series["period_start"].dt.year)[measure].sum()
    by_year = years.index.size > 1
    st.subheader(f"Tren {'tahunan' if by_year else 'bulanan'}, {scope}")
    trend = (
        pd.DataFrame({"periode": years.index.astype(str), measure: years.to_numpy()}) if by_year
        else pd.DataFrame({"periode": series["period_start"].dt.strftime("%Y-%m"),
                           measure: series[measure]})
    )
    st.plotly_chart(
        bar_chart(trend, "periode", measure, {measure: measure_label, "periode": ""}),
        width="stretch",
    )
    if by_year and (start != dt.date(start.year, 1, 1) or end != dt.date(end.year, 12, 31)):
        st.caption("Tahun di ujung rentang hanya terisi sebagian.")

    with st.expander("Tabel per provinsi"):
        st.dataframe(
            table(provinces_shown, {
                "provinsi": "Provinsi", "pulau": "Pulau", "hotspot_count": "Deteksi",
                "critical_count": "Darurat", "total_frp": "Total FRP (MW)",
                "avg_frp": "Rata-rata FRP", "max_frp": "FRP puncak", "active_days": "Hari aktif",
                "luas_gambut_ha": "Luas wilayah gambut (ha)",
            }),
            hide_index=True, width="stretch",
        )


# ---------------------------------------------------------------------------
# Prioritas penanganan (preskriptif)
# ---------------------------------------------------------------------------
def priority(options: dict) -> None:
    top_n = st.slider("Jumlah grid teratas", 5, 50, 10, 5)
    # Semua grid diambil, supaya kebutuhan darurat tidak berubah mengikuti slider.
    plan = data.fetch_batch("/priority", top_n=500)
    weights = plan["weights"]
    st.markdown(
        f"Periode **{plan['window_start']} sampai {plan['window_end']}**. Skor = "
        f"{weights['kepadatan']:.2f} × kepadatan titik api + "
        f"{weights['frp_puncak']:.2f} × FRP puncak + {weights['gambut']:.2f} × luas gambut "
        "provinsi, masing-masing dibagi nilai terbesar pada periode itu."
    )
    st.caption(
        "Aturan dan jumlah sumber daya adalah heuristik buatan kelompok untuk tugas ini, "
        "bukan standar operasional instansi mana pun. Tingkat darurat hanya diberikan jika "
        "grid punya minimal satu titik darurat."
    )
    items = plan["data"][:top_n]
    emergencies = [i for i in plan["data"] if i["alert_level"] != "SIAGA"]
    if emergencies:
        st.error(
            f"{len(emergencies)} dari {plan['count']} grid berstatus darurat. Utamakan "
            f"**{emergencies[0]['provinsi']}** (grid {emergencies[0]['grid_id']}, "
            f"peringkat {emergencies[0]['priority_rank']}).",
            icon="🚁",
        )
    else:
        st.info("Tidak ada grid berstatus darurat pada periode ini; semuanya siaga.", icon="ℹ️")

    st.markdown(f"**Kebutuhan untuk {len(emergencies)} grid darurat**")
    first, second, third = st.columns(3)
    first.metric("Helikopter", number(sum(i["helicopters"] for i in emergencies)))
    second.metric("Regu darat", number(sum(i["ground_crews"] for i in emergencies)))
    third.metric("Air (liter)", number(sum(i["water_liters"] for i in emergencies)))

    plan_table = table(items, {
        "priority_rank": "Peringkat", "grid_id": "Grid", "provinsi": "Provinsi",
        "alert_level": "Tingkat", "score": "Skor", "hotspot_count": "Deteksi",
        "critical_count": "Darurat", "max_frp": "FRP puncak (MW)",
        "luas_gambut_ha": "Luas wilayah gambut (ha)", "helicopters": "Helikopter",
        "ground_crews": "Regu darat", "water_liters": "Air (liter)",
    })
    st.dataframe(plan_table, hide_index=True, width="stretch")
    st.download_button(
        "Unduh rencana (CSV)", plan_table.to_csv(index=False).encode("utf-8"),
        file_name=f"rencana_prioritas_{plan['window_end']}.csv", mime="text/csv",
    )
    st_folium(
        maps.base_map(), feature_group_to_add=[maps.priority_layer(items)],
        key="peta_prioritas", height=460, use_container_width=True, returned_objects=[],
    )
    st.markdown(
        f"Angka di peta = peringkat &nbsp;·&nbsp; "
        f"<span style='color:{maps.CRITICAL_COLOR}'>●</span> darurat &nbsp;·&nbsp; "
        f"<span style='color:{maps.NORMAL_COLOR}'>●</span> siaga",
        unsafe_allow_html=True,
    )
    with st.expander("Aturan tingkat"):
        st.dataframe(
            table(plan["levels"], {
                "name": "Tingkat", "min_score": "Skor minimum", "helicopters": "Helikopter",
                "ground_crews": "Regu darat", "water_liters": "Air (liter)",
            }),
            hide_index=True, width="stretch",
        )


# ---------------------------------------------------------------------------
# Status sistem
# ---------------------------------------------------------------------------
def system(options: dict) -> None:
    health = data.fetch("/health")
    if health["status"] == "ok":
        st.success("Semua komponen tersambung.", icon="✅")
    else:
        st.warning("Sebagian komponen bermasalah.", icon="⚠️")
    st.dataframe(
        [
            {"Komponen": name, "Status": "✅ baik" if part["ok"] else "❌ gagal",
             "Keterangan": part["detail"]}
            for name, part in health["components"].items()
        ],
        hide_index=True, width="stretch",
    )
    st.markdown(
        "Alur data: arsip FIRMS → Kafka → Spark Structured Streaming → HBase dan HDFS "
        "(Parquet) → job batch Spark → tabel gold (Hive dan HBase) → FastAPI → dashboard."
    )


PAGES = {
    "Peta real-time": operational,
    "Analitik historis": analytics,
    "Prioritas penanganan": priority,
    "Status sistem": system,
}


def main() -> None:
    st.set_page_config(page_title="Pemantauan Karhutla", page_icon="🔥", layout="wide")
    st.header("🔥 Pemantauan Titik Api dan Peringatan Dini Karhutla")
    page = st.radio("Halaman", list(PAGES), horizontal=True, label_visibility="collapsed")

    with st.sidebar:
        st.header("Filter")
        try:
            names = data.fetch_batch("/analytics/coverage")["provinces"]
        except data.ApiError:
            names = []
        options = {"province": st.selectbox("Provinsi", [ALL_PROVINCES, *names])}
        if page == "Peta real-time":
            refresh = st.selectbox("Pembaruan otomatis", list(REFRESH), index=2)
            options["limit"] = st.slider("Deteksi terbaru yang dimuat", 500, 5000, 1000, 500)
            options["min_frp"] = st.slider("FRP minimum (MW)", 0.0, 100.0, 0.0, 1.0)
            options["confidence"] = st.multiselect(
                "Confidence", ["high", "nominal", "low"], ["high", "nominal", "low"]
            )
            st.subheader("Lapisan peta")
            options["show_heatmap"] = st.checkbox("Heatmap FRP", True)
            options["show_markers"] = st.checkbox("Penanda titik api", True)
            options["show_risk"] = st.checkbox("Zona kerawanan grid", False)
        elif page == "Prioritas penanganan":
            st.caption("Filter provinsi tidak mengubah peringkat nasional.")
        st.caption("Sumber data: arsip NASA FIRMS, sensor VIIRS 375 m.")

    if page == "Peta real-time":
        # Hanya bagian ini yang dijalankan ulang secara berkala.
        st.fragment(run_every=REFRESH[refresh])(operational)(options)
        return
    try:
        PAGES[page](options)
    except data.ApiError as error:
        st.error(str(error))


main()
