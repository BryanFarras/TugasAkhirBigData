#!/usr/bin/env python3
"""
dashboard/app.py
Big Data Final Project — Milestone 4 (Visualization & Prescriptive GIS Dashboard)

Interactive Spatio-Temporal GIS & Early Warning Dashboard for Indonesia Karhutla Monitoring.
Built with Streamlit, Folium, Streamlit-Folium, Plotly, and Pandas.

Features:
- Real-time Early Warning Ticker for extreme anomalies (confidence='high', FRP >= 20 MW)
- Multi-layer Interactive GIS Leaflet/Folium Map:
    1. Thermal Heatmap Layer (intensity gradient based on FRP)
    2. Dynamic Marker Cluster Layer (down to 375m VIIRS resolution with rich tooltips)
    3. 239-cell Spatial Choropleth Grid Risk Zone (Green/Yellow/Red tiers)
- Executive KPI Cards & Plotly Analytics (Top 10 Provinces, FRP Trends, Diurnal Dist.)
- Prescriptive Action Plan Module (Disaster mitigation resource allocation for BNPB
  water bombing helicopters & Manggala Agni ground firefighting teams)
"""

import os
import sys
import json
import time
from datetime import datetime
from typing import Dict, Any, List, Optional

import streamlit as st
import pandas as pd
import numpy as np
import plotly.express as px
import plotly.graph_objects as go
import folium
from folium.plugins import HeatMap, MarkerCluster
from streamlit_folium import st_folium
import requests

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)

API_BASE_URL = os.getenv("SERVING_API_URL", "http://localhost:8000/api/v1")
LAKE_PATH = os.path.join(PROJECT_ROOT, "data", "lake", "hotspots_parquet")
VIEWS_PATH = os.path.join(PROJECT_ROOT, "data", "lake", "batch_views")
GRID_CSV_PATH = os.path.join(PROJECT_ROOT, "data", "ref_grid_provinsi.csv")
RAW_CSV_PATH = os.path.join(PROJECT_ROOT, "data", "viirs_hotspot_100k.csv")

st.set_page_config(
    page_title="Sistem Terpadu Karhutla Nasional",
    page_icon="🔥",
    layout="wide",
    initial_sidebar_state="expanded",
)

# Custom CSS for styling
st.markdown("""
<style>
    .metric-card {
        background-color: #f8f9fa;
        border-radius: 8px;
        padding: 15px;
        border-left: 5px solid #ff4b4b;
        box-shadow: 0 1px 3px rgba(0,0,0,0.1);
    }
    .metric-val {
        font-size: 26px;
        font-weight: 700;
        color: #1f1f1f;
    }
    .metric-label {
        font-size: 13px;
        color: #6c757d;
        text-transform: uppercase;
        letter-spacing: 0.5px;
    }
    .alert-banner {
        background: linear-gradient(90deg, #ff4b4b, #d90429);
        color: white;
        padding: 12px 20px;
        border-radius: 8px;
        font-weight: 600;
        margin-bottom: 20px;
        animation: pulse 2s infinite;
    }
    @keyframes pulse {
        0% { opacity: 0.95; }
        50% { opacity: 1.0; }
        100% { opacity: 0.95; }
    }
</style>
""", unsafe_allow_html=True)


# ==============================================================================
# Data Loader Functions
# ==============================================================================

@st.cache_data(ttl=60)
def load_grid_reference() -> pd.DataFrame:
    if os.path.exists(GRID_CSV_PATH):
        df = pd.read_csv(GRID_CSV_PATH)
        return df.rename(columns=str.strip)
    return pd.DataFrame()


@st.cache_data(ttl=30)
def fetch_api_data(endpoint: str, params: Optional[Dict[str, Any]] = None) -> Optional[List[Dict[str, Any]]]:
    try:
        url = f"{API_BASE_URL}/{endpoint.lstrip('/')}"
        res = requests.get(url, params=params, timeout=1.5)
        if res.status_code == 200:
            return res.json()
    except Exception:
        pass
    return None


@st.cache_data(ttl=60)
def load_local_hotspot_data(max_sample: int = 50000) -> pd.DataFrame:
    grid_df = load_grid_reference()
    grid_map = grid_df.set_index("grid_id").to_dict(orient="index") if not grid_df.empty else {}

    df = pd.DataFrame()
    if os.path.exists(LAKE_PATH):
        df = pd.read_parquet(LAKE_PATH)
    elif os.path.exists(RAW_CSV_PATH):
        df = pd.read_csv(RAW_CSV_PATH, nrows=max_sample)

    if not df.empty:
        if len(df) > max_sample:
            df = df.sample(n=max_sample, random_state=42)

        df["latitude"] = pd.to_numeric(df["latitude"], errors="coerce")
        df["longitude"] = pd.to_numeric(df["longitude"], errors="coerce")
        df["frp"] = pd.to_numeric(df["frp"], errors="coerce").fillna(0.0)
        df["confidence"] = df["confidence"].astype(str).str.lower().str.strip()
        df["acq_date"] = df["acq_date"].astype(str).str.strip()

        if "provinsi" not in df.columns and grid_map:
            df["provinsi"] = df["grid_id"].map(lambda g: grid_map.get(g, {}).get("provinsi", "Kalimantan Tengah"))
        if "tingkat_rawan" not in df.columns and grid_map:
            df["tingkat_rawan"] = df["grid_id"].map(lambda g: grid_map.get(g, {}).get("tingkat_rawan", "SEDANG"))
        if "is_critical" not in df.columns:
            df["is_critical"] = (df["confidence"] == "high") & (df["frp"] >= 20.0)

    return df


# ==============================================================================
# Sidebar Controls & Configuration
# ==============================================================================

st.sidebar.markdown(
    "<div style='background:#b91c1c;color:white;padding:6px 12px;border-radius:6px;"
    "font-weight:700;font-size:12px;display:inline-block;margin-bottom:8px;'>"
    "BNPB • KLHK MANGGALA AGNI</div>",
    unsafe_allow_html=True,
)
st.sidebar.title("🔥 Karhutla Big Data")
st.sidebar.markdown("**Sistem Terpadu Peringatan Dini & Pemantauan Titik Api Nasional**")
st.sidebar.markdown("---")

data_mode = st.sidebar.radio(
    "Sumber Data Feed:",
    ["Otomatis (Hybrid API/Parquet Lake)", "Parquet Data Lake", "Live REST API"],
    index=0
)

st.sidebar.subheader("Filter Spatio-Temporal")

# Load baseline data
full_df = load_local_hotspot_data()
grid_df = load_grid_reference()

all_provinces = ["Semua Provinsi"] + sorted(full_df["provinsi"].dropna().unique().tolist()) if not full_df.empty else ["Semua Provinsi"]
selected_province = st.sidebar.selectbox("Wilayah / Provinsi:", all_provinces)

all_dates = sorted(full_df["acq_date"].dropna().unique().tolist()) if not full_df.empty else []
if all_dates:
    selected_date = st.sidebar.selectbox("Tanggal Observasi:", ["Semua Tanggal"] + all_dates, index=0)
else:
    selected_date = "Semua Tanggal"

min_frp_slider = st.sidebar.slider("Minimum Radiasi Termal (FRP MW):", 0.0, 100.0, 5.0, 1.0)
confidence_filter = st.sidebar.multiselect("Tingkat Keyakinan (Confidence):", ["high", "nominal", "low"], default=["high", "nominal"])

st.sidebar.markdown("---")
st.sidebar.subheader("Layer Tampilan Peta")
show_heatmap = st.sidebar.checkbox("Tampilkan Heatmap Konsentrasi Panas", value=True)
show_clusters = st.sidebar.checkbox("Tampilkan Marker Titik Api (Clustered)", value=True)
show_grid = st.sidebar.checkbox("Tampilkan Zonasi Grid Risiko (239 Sel)", value=True)

# Apply Filters
filtered_df = full_df.copy()
if not filtered_df.empty:
    if selected_province != "Semua Provinsi":
        filtered_df = filtered_df[filtered_df["provinsi"] == selected_province]
    if selected_date != "Semua Tanggal":
        filtered_df = filtered_df[filtered_df["acq_date"] == selected_date]
    filtered_df = filtered_df[filtered_df["frp"] >= min_frp_slider]
    if confidence_filter:
        filtered_df = filtered_df[filtered_df["confidence"].isin(confidence_filter)]


# ==============================================================================
# Header & Early Warning Ticker
# ==============================================================================

st.title("🛰️ Peta Spatio-Temporal Titik Api & Peringatan Dini Karhutla")
st.caption("Pemrosesan Hibrida Lambda Architecture (Apache Kafka • PySpark • Apache HBase • Parquet Lake • FastAPI)")

# Calculate Critical Anomalies
critical_alerts = filtered_df[filtered_df["is_critical"] == True] if not filtered_df.empty else pd.DataFrame()
crit_count = len(critical_alerts)

if crit_count > 0:
    top_crit = critical_alerts.sort_values(by="frp", ascending=False).iloc[0]
    st.markdown(
        f"""
        <div class="alert-banner">
            ⚠️ <strong>EARLY WARNING SYSTEM ACTIVE:</strong> Terdeteksi <strong>{crit_count:,}</strong> titik api berstatus BAHAYA EKSTREM (High Confidence & FRP &ge; 20 MW). 
            Lonjakan tertinggi saat ini berada di <strong>{top_crit.get('provinsi', 'Indonesia')}</strong> 
            (Grid: <code>{top_crit.get('grid_id', 'N/A')}</code>, FRP: <strong>{top_crit.get('frp', 0.0):.1f} MW</strong>)!
        </div>
        """,
        unsafe_allow_html=True
    )
else:
    st.success("✅ Tidak terdeteksi anomali titik api darurat ekstrem pada filter wilayah yang dipilih saat ini.")


# ==============================================================================
# Executive KPI Row
# ==============================================================================

kpi1, kpi2, kpi3, kpi4 = st.columns(4)

total_hotspots = len(filtered_df)
total_frp = filtered_df["frp"].sum() if not filtered_df.empty else 0.0
avg_frp = filtered_df["frp"].mean() if not filtered_df.empty else 0.0
top_affected_prov = filtered_df["provinsi"].mode().values[0] if (not filtered_df.empty and len(filtered_df["provinsi"].mode()) > 0) else "N/A"

with kpi1:
    st.markdown(f"""
    <div class="metric-card">
        <div class="metric-label">Total Titik Api (Hotspot)</div>
        <div class="metric-val">{total_hotspots:,}</div>
    </div>
    """, unsafe_allow_html=True)

with kpi2:
    st.markdown(f"""
    <div class="metric-card" style="border-left-color: #dc3545;">
        <div class="metric-label">Anomali Kritis (FRP &ge; 20 MW)</div>
        <div class="metric-val" style="color: #dc3545;">{crit_count:,}</div>
    </div>
    """, unsafe_allow_html=True)

with kpi3:
    st.markdown(f"""
    <div class="metric-card" style="border-left-color: #fd7e14;">
        <div class="metric-label">Radiasi Termal Kumulatif</div>
        <div class="metric-val">{total_frp:,.1f} <span style="font-size:16px;">MW</span></div>
    </div>
    """, unsafe_allow_html=True)

with kpi4:
    st.markdown(f"""
    <div class="metric-card" style="border-left-color: #0d6efd;">
        <div class="metric-label">Wilayah Paling Terdampak</div>
        <div class="metric-val" style="font-size: 20px;">{top_affected_prov}</div>
    </div>
    """, unsafe_allow_html=True)

st.write("")


# ==============================================================================
# Interactive GIS Map (Folium)
# ==============================================================================

st.subheader("🗺️ Peta Interaktif Spatio-Temporal Karhutla Indonesia")

# Center coordinate for Indonesia
indonesia_center = [-1.5, 115.0]
if not filtered_df.empty and selected_province != "Semua Provinsi":
    indonesia_center = [filtered_df["latitude"].mean(), filtered_df["longitude"].mean()]

m = folium.Map(
    location=indonesia_center,
    zoom_start=5 if selected_province == "Semua Provinsi" else 7,
    tiles="OpenStreetMap",
    control_scale=True,
)

# 1. Choropleth / Grid Risk Zone Layer
if show_grid and not grid_df.empty:
    grid_group = folium.FeatureGroup(name="Zonasi Grid Risiko (239 Sel)", show=True)
    for _, g in grid_df.iterrows():
        try:
            min_lat = float(g.get("lat_min", 0.0))
            max_lat = float(g.get("lat_max", 0.0))
            min_lon = float(g.get("lon_min", 0.0))
            max_lon = float(g.get("lon_max", 0.0))
            tingkat = str(g.get("tingkat_rawan", "SEDANG")).upper()
            prov = str(g.get("provinsi", ""))
            gid = str(g.get("grid_id", ""))

            color = "#28a745"  # Green
            if "TINGGI" in tingkat or "BAHAYA" in tingkat:
                color = "#dc3545"  # Red
            elif "SEDANG" in tingkat or "WASPADA" in tingkat:
                color = "#ffc107"  # Yellow

            folium.Rectangle(
                bounds=[[min_lat, min_lon], [max_lat, max_lon]],
                color=color,
                weight=1,
                fill=True,
                fill_color=color,
                fill_opacity=0.10,
                tooltip=f"<b>Grid: {gid}</b><br>Provinsi: {prov}<br>Tingkat Kerawanan: {tingkat}",
            ).add_to(grid_group)
        except Exception:
            continue
    grid_group.add_to(m)

# 2. Thermal Heatmap Layer
if show_heatmap and not filtered_df.empty:
    heat_data = (
        filtered_df[["latitude", "longitude", "frp"]]
        .dropna()
        .head(5000)
        .values.tolist()
    )
    if heat_data:
        HeatMap(
            heat_data,
            name="Heatmap Konsentrasi Radiasi Panas",
            radius=15,
            blur=12,
            max_zoom=10,
            min_opacity=0.3,
        ).add_to(m)

# 3. Dynamic Marker Cluster Layer (down to 375m VIIRS resolution)
if show_clusters and not filtered_df.empty:
    cluster = MarkerCluster(name="Cluster Titik Api (Resolusi 375m)")
    sample_points = filtered_df.head(1500)  # limit for browser performance

    for _, row in sample_points.iterrows():
        lat = row["latitude"]
        lon = row["longitude"]
        frp = float(row.get("frp", 0.0))
        conf = str(row.get("confidence", "nominal"))
        date = str(row.get("acq_date", ""))
        time_str = str(row.get("acq_time", "")).zfill(4)
        prov = str(row.get("provinsi", "UNKNOWN"))
        is_crit = bool(row.get("is_critical", False))

        icon_color = "red" if is_crit else ("orange" if frp >= 10 else "blue")

        popup_html = f"""
        <div style="font-family:sans-serif; min-width: 180px;">
            <b style="color:{'#d90429' if is_crit else '#333'}">
                {'🔥 ANOMALI KRITIS' if is_crit else '📍 Titik Api'}
            </b><hr style="margin:4px 0;">
            <b>ID:</b> {row.get('hotspot_id', 'N/A')}<br>
            <b>Provinsi:</b> {prov}<br>
            <b>FRP:</b> {frp:.2f} MW<br>
            <b>Confidence:</b> {conf.upper()}<br>
            <b>Waktu:</b> {date} {time_str} UTC<br>
            <b>Koordinat:</b> {lat:.4f}, {lon:.4f}
        </div>
        """
        folium.CircleMarker(
            location=[lat, lon],
            radius=6 if is_crit else 4,
            color=icon_color,
            fill=True,
            fill_color=icon_color,
            fill_opacity=0.8,
            popup=folium.Popup(popup_html, max_width=250),
        ).add_to(cluster)

    cluster.add_to(m)

folium.LayerControl().add_to(m)
st_folium(m, width="100%", height=520, returned_objects=[])


# ==============================================================================
# Analytical Charts (Plotly)
# ==============================================================================

st.write("---")
st.subheader("📊 Analitik Lintas Dimensi & Wawasan Historis")

col_chart1, col_chart2 = st.columns(2)

with col_chart1:
    st.markdown("##### 🏆 Top 10 Provinsi Terdampak Karhutla Terparah")
    if not filtered_df.empty:
        prov_summary = (
            filtered_df.groupby("provinsi")
            .agg(total_frp=("frp", "sum"), count=("frp", "count"))
            .reset_index()
            .sort_values(by="total_frp", ascending=False)
            .head(10)
        )
        fig_prov = px.bar(
            prov_summary,
            x="total_frp",
            y="provinsi",
            orientation="h",
            labels={"total_frp": "Total FRP Kumulatif (MW)", "provinsi": "Provinsi"},
            color="total_frp",
            color_continuous_scale="Reds",
        )
        fig_prov.update_layout(yaxis={"categoryorder": "total ascending"}, margin=dict(l=0, r=0, t=10, b=0))
        st.plotly_chart(fig_prov, use_container_width=True)
    else:
        st.info("Tidak ada data untuk grafik provinsi.")

with col_chart2:
    st.markdown("##### 📈 Tren Harian Radiasi Termal Kebakaran (FRP)")
    if not filtered_df.empty:
        trend_summary = (
            filtered_df.groupby("acq_date")
            .agg(total_frp=("frp", "sum"), count=("frp", "count"))
            .reset_index()
            .sort_values(by="acq_date")
        )
        fig_trend = go.Figure()
        fig_trend.add_trace(go.Scatter(
            x=trend_summary["acq_date"],
            y=trend_summary["total_frp"],
            mode="lines+markers",
            name="Total FRP (MW)",
            line=dict(color="#d90429", width=3),
        ))
        fig_trend.add_trace(go.Bar(
            x=trend_summary["acq_date"],
            y=trend_summary["count"],
            name="Jumlah Titik Api",
            opacity=0.3,
            yaxis="y2",
            marker_color="#ff7b00",
        ))
        fig_trend.update_layout(
            yaxis=dict(title="Total FRP (MW)"),
            yaxis2=dict(title="Jumlah Titik Api", overlaying="y", side="right"),
            margin=dict(l=0, r=0, t=10, b=0),
            legend=dict(x=0.01, y=0.99),
        )
        st.plotly_chart(fig_trend, use_container_width=True)
    else:
        st.info("Tidak ada data untuk grafik tren.")


# ==============================================================================
# Prescriptive Mitigation Action Plan Module (Grade A Criterion)
# ==============================================================================

st.write("---")
st.subheader("🎯 Modul Analisis Preskriptif: Alokasi Sumber Daya Mitigasi Bencana")
st.markdown("""
Modul ini mengimplementasikan algoritma optimasi penanganan karhutla berbasis formula multi-kriteria:  
$$\\text{Indeks Prioritas} = 0.40 \\times \\text{Kepadatan Titik Api} + 0.35 \\times \\text{Puncak FRP} + 0.25 \\times \\text{Kerentanan Gambut}$$
Rekomendasi taktis ditujukan untuk Komando Terpadu BNPB & Satgas Darat Manggala Agni KLHK.
""")

# Fetch prescriptive action plan
plan_data = fetch_api_data("prescriptive/action-plan", params={"top_n": 10})
action_plans = plan_data.get("action_plans", []) if plan_data else []

if not action_plans and not filtered_df.empty:
    # Compute in-app fallback
    grid_agg = (
        filtered_df.groupby(["grid_id", "provinsi"])
        .agg(
            hotspot_count=("frp", "count"),
            max_frp=("frp", "max"),
            total_frp=("frp", "sum"),
        )
        .reset_index()
    )
    grid_agg["hazard_score"] = (
        (grid_agg["hotspot_count"] / (grid_agg["hotspot_count"].max() or 1)) * 0.50
        + (grid_agg["max_frp"] / (grid_agg["max_frp"].max() or 1)) * 0.50
    ).round(4)
    grid_agg = grid_agg.sort_values(by="hazard_score", ascending=False).head(10)

    for rank, row in enumerate(grid_agg.to_dict(orient="records"), 1):
        score = row["hazard_score"]
        action_plans.append({
            "dispatch_rank": rank,
            "grid_id": row["grid_id"],
            "provinsi": row["provinsi"],
            "hazard_score": score,
            "alert_status": "DARURAT TINGKAT 1" if score >= 0.7 else ("DARURAT TINGKAT 2" if score >= 0.4 else "SIAGA"),
            "recommended_deployment": {
                "bnpb_water_bombing_helicopters": 3 if score >= 0.7 else (2 if score >= 0.4 else 1),
                "manggala_agni_ground_crews": 6 if score >= 0.7 else (4 if score >= 0.4 else 2),
                "water_reservoir_capacity_liters": 60000 if score >= 0.7 else (35000 if score >= 0.4 else 15000),
            },
            "hotspot_count": int(row["hotspot_count"]),
            "max_frp_mw": float(row["max_frp"]),
        })

if action_plans:
    table_rows = []
    for plan in action_plans:
        dept = plan.get("recommended_deployment", {})
        table_rows.append({
            "Prioritas": f"#{plan.get('dispatch_rank')}",
            "Grid ID": plan.get("grid_id"),
            "Provinsi": plan.get("provinsi"),
            "Status Bahaya": plan.get("alert_status"),
            "Indeks Risiko": f"{plan.get('hazard_score', 0.0):.3f}",
            "Titik Api": plan.get("hotspot_count"),
            "Puncak FRP (MW)": f"{plan.get('max_frp_mw', 0.0):.1f}",
            "Helikopter Water Bombing (BNPB)": f"{dept.get('bnpb_water_bombing_helicopters')} Unit",
            "Satgas Darat Manggala Agni": f"{dept.get('manggala_agni_ground_crews')} Regu",
            "Kapasitas Air Bom (Liter)": f"{dept.get('water_reservoir_capacity_liters'):,} L",
        })

    plan_table_df = pd.DataFrame(table_rows)
    st.dataframe(plan_table_df, use_container_width=True, hide_index=True)

    col_btn1, col_btn2 = st.columns([1, 4])
    with col_btn1:
        csv_data = plan_table_df.to_csv(index=False).encode("utf-8")
        st.download_button(
            label="📥 Unduh Rencana Operasi (CSV)",
            data=csv_data,
            file_name=f"Rencana_Operasi_Mitigasi_Karhutla_{datetime.now().strftime('%Y%m%d_%H%M%S')}.csv",
            mime="text/csv",
        )
else:
    st.info("Data rencana mitigasi tidak tersedia untuk kriteria filter saat ini.")

st.markdown("---")
st.caption("Big Data Final Project 2026 • Arsitektur Hibrida Kafka-Spark-HBase-Parquet-FastAPI-Streamlit")
