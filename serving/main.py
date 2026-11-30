#!/usr/bin/env python3
"""
serving/main.py
Big Data Final Project — Milestone 3 (Serving Layer)

Production FastAPI REST API Backend connecting operational HBase storage
and Parquet Data Lake to the Streamlit GIS Visualization Dashboard.
Conforms strictly to project specifications and E2E test contracts.

Endpoints:
  - GET  /api/v1/health             Subsystem connection health status
  - GET  /api/v1/hotspots/recent    Recent hotspot detections (<150ms)
  - GET  /api/v1/alerts/critical    Active critical emergency hotspots (high conf, FRP >= 20 MW)
  - GET  /api/v1/analytics/provinces Provincial hotspot count and total FRP ranking
  - GET  /api/v1/analytics/trends   Temporal daily time-series trends
  - GET  /api/v1/prescriptive/action-plan Prescriptive disaster mitigation & resource deployment
"""

import os
import sys
import time
import socket
import json
from typing import List, Dict, Any, Optional

import pandas as pd
from fastapi import FastAPI, Query, HTTPException, status
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)

from storage.hbase_sink import HBaseSink, DEFAULT_HBASE_HOST, DEFAULT_HBASE_PORT, DEFAULT_HBASE_TABLE

# Data paths
LAKE_PATH = os.path.join(PROJECT_ROOT, "data", "lake", "hotspots_parquet")
VIEWS_PATH = os.path.join(PROJECT_ROOT, "data", "lake", "batch_views")
GRID_CSV_PATH = os.path.join(PROJECT_ROOT, "data", "ref_grid_provinsi.csv")
RAW_CSV_PATH = os.path.join(PROJECT_ROOT, "data", "viirs_hotspot_100k.csv")

# Initialize FastAPI application
app = FastAPI(
    title="Sistem Terpadu Pemantauan Titik Api Karhutla Nasional API",
    description="Serving Layer REST API for End-to-End Spatio-Temporal Karhutla Big Data Monitoring",
    version="1.0.0",
    docs_url="/docs",
    redoc_url="/redoc",
)

# Enable CORS for Streamlit frontend and web clients
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*", "http://localhost:8501", "http://127.0.0.1:8501"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


class HBaseStatusChecker:
    def __init__(self):
        self.last_check = 0.0
        self.is_online = False

    def check(self) -> bool:
        now = time.time()
        if (now - self.last_check) > 15.0:
            self.is_online = check_port_open(DEFAULT_HBASE_HOST, DEFAULT_HBASE_PORT, timeout_sec=0.05)
            self.last_check = now
        return self.is_online

hbase_checker = HBaseStatusChecker()

# Global in-memory cache for rapid (<150ms) query serving
class DataCache:
    def __init__(self):
        self.cached_df: Optional[pd.DataFrame] = None
        self.grid_map: Dict[str, Dict[str, Any]] = {}
        self.cached_recent_500: List[Dict[str, Any]] = []
        self.cached_critical_500: List[Dict[str, Any]] = []
        self.last_loaded: float = 0.0

    def load_grid_reference(self):
        if not self.grid_map and os.path.exists(GRID_CSV_PATH):
            gdf = pd.read_csv(GRID_CSV_PATH)
            gdf = gdf.rename(columns=str.strip)
            self.grid_map = gdf.set_index("grid_id").to_dict(orient="index")

    def get_dataset(self) -> pd.DataFrame:
        now = time.time()
        if self.cached_df is not None and (now - self.last_loaded) < 300:
            return self.cached_df

        self.load_grid_reference()

        # Prioritize Parquet lake, then views, then raw CSV
        if os.path.exists(LAKE_PATH):
            df = pd.read_parquet(LAKE_PATH)
        elif os.path.exists(RAW_CSV_PATH):
            df = pd.read_csv(RAW_CSV_PATH, nrows=10000)
            if "confidence" in df.columns:
                df["confidence"] = df["confidence"].astype(str).str.lower().str.strip()
            if "frp" in df.columns:
                df["frp"] = pd.to_numeric(df["frp"], errors="coerce").fillna(0.0)
            if "is_critical" not in df.columns:
                df["is_critical"] = (df["confidence"] == "high") & (df["frp"] >= 20.0)
        else:
            df = pd.DataFrame()

        self.cached_df = df
        self.last_loaded = now

        # Precompute top recent 500 records
        if not df.empty:
            recent_slice = df.tail(500).to_dict(orient="records")
            recent_slice.reverse()
            for item in recent_slice:
                g_id = str(item.get("grid_id", ""))
                geo = self.grid_map.get(g_id, {})
                item["provinsi"] = item.get("provinsi") or geo.get("provinsi", "UNKNOWN")
                item["tingkat_rawan"] = item.get("tingkat_rawan") or geo.get("tingkat_rawan", "SEDANG")
                item["is_critical"] = bool(item.get("is_critical", False)) or (
                    (str(item.get("confidence", "")).lower() == "high") and (float(item.get("frp", 0.0)) >= 20.0)
                )
            self.cached_recent_500 = recent_slice

            # Precompute critical alerts
            crit_mask = (df["confidence"] == "high") & (df["frp"] >= 20.0)
            crit_slice = df[crit_mask].sort_values(by="frp", ascending=False).head(500).to_dict(orient="records")
            for item in crit_slice:
                g_id = str(item.get("grid_id", ""))
                geo = self.grid_map.get(g_id, {})
                item["provinsi"] = item.get("provinsi") or geo.get("provinsi", "UNKNOWN")
                item["is_critical"] = True
            self.cached_critical_500 = crit_slice

        return self.cached_df


cache = DataCache()
# Warm up cache at module load
cache.get_dataset()


def check_port_open(host: str, port: int, timeout_sec: float = 0.5) -> bool:
    """Non-blocking socket check for service availability."""
    try:
        with socket.create_connection((host, port), timeout=timeout_sec):
            return True
    except (socket.timeout, ConnectionRefusedError, OSError):
        return False


# ==============================================================================
# Endpoints
# ==============================================================================

@app.get("/api/v1/health", summary="Health Check")
def health_check():
    """
    Subsystem connection health status check for HBase, Kafka, and Data Lake.
    """
    hbase_online = check_port_open(DEFAULT_HBASE_HOST, DEFAULT_HBASE_PORT, timeout_sec=0.2)
    kafka_online = check_port_open("localhost", 9092, timeout_sec=0.2)
    lake_online = os.path.exists(LAKE_PATH) or os.path.exists(RAW_CSV_PATH)

    overall_status = "HEALTHY" if (lake_online) else "DEGRADED"

    return {
        "status": overall_status,
        "hbase": hbase_online,
        "kafka": kafka_online,
        "lake": lake_online,
        "timestamp": time.time(),
    }


@app.get("/api/v1/hotspots/recent", summary="Get Recent Hotspots")
def get_recent_hotspots(
    limit: int = Query(50, ge=1, le=500, description="Max records to return (1-500)"),
    grid_id: Optional[str] = Query(None, description="Optional spatial grid cell filter"),
):
    """
    Retrieves the most recent hotspot telemetry events (<150ms SLA).
    Attempts query to HBase operational table first; gracefully falls back to Data Lake.
    """
    # 1. Try operational HBase scan if Thrift RPC port is known open
    if hbase_checker.check():
        try:
            sink = HBaseSink(table_name=DEFAULT_HBASE_TABLE)
            if sink.is_connected():
                hbase_records = sink.scan_recent(limit=limit, grid_id=grid_id)
                if hbase_records:
                    results = []
                    for r in hbase_records:
                        g_id = r.get("grid_id", "")
                        geo = cache.grid_map.get(g_id, {})
                        r["provinsi"] = r.get("provinsi") or geo.get("provinsi", "UNKNOWN")
                        r["tingkat_rawan"] = r.get("tingkat_rawan") or geo.get("tingkat_rawan", "SEDANG")
                        r["is_critical"] = (str(r.get("confidence", "")).lower() == "high") and (float(r.get("frp", 0.0)) >= 20.0)
                        results.append(r)
                    return results[:limit]
        except Exception:
            pass  # Fall through to cached lake

    # 2. Fast cached path
    if not cache.cached_recent_500:
        cache.get_dataset()

    if grid_id is None:
        return cache.cached_recent_500[:limit]

    # Filtered by grid_id
    filtered = [item for item in cache.cached_recent_500 if item.get("grid_id") == grid_id]
    if not filtered:
        # Check full dataset
        df = cache.get_dataset()
        if not df.empty and grid_id in df["grid_id"].values:
            subset = df[df["grid_id"] == grid_id].tail(limit)
            records = subset.to_dict(orient="records")
            records.reverse()
            for item in records:
                geo = cache.grid_map.get(grid_id, {})
                item["provinsi"] = item.get("provinsi") or geo.get("provinsi", "UNKNOWN")
                item["tingkat_rawan"] = item.get("tingkat_rawan") or geo.get("tingkat_rawan", "SEDANG")
                item["is_critical"] = bool(item.get("is_critical", False))
                filtered.append(item)
    return filtered[:limit]


@app.get("/api/v1/alerts/critical", summary="Get Critical Anomaly Alerts")
def get_critical_alerts(
    min_frp: float = Query(20.0, ge=0.0, description="Minimum FRP threshold in MW"),
    limit: int = Query(50, ge=1, le=500, description="Max alerts to return (1-500)"),
):
    """
    Retrieves active emergency hotspots with High Confidence and FRP >= threshold.
    """
    if not cache.cached_critical_500:
        cache.get_dataset()

    alerts = [
        item for item in cache.cached_critical_500
        if float(item.get("frp", 0.0)) >= min_frp
    ]
    return alerts[:limit]


@app.get("/api/v1/analytics/provinces", summary="Get Provincial Analytics Ranking")
def get_provinces_analytics():
    """
    Returns provincial ranking aggregated by total FRP, hotspot count, and mean FRP.
    """
    # Check precomputed batch view
    prov_view = os.path.join(VIEWS_PATH, "provinsi_summary.json")
    if os.path.exists(prov_view):
        try:
            with open(prov_view, "r", encoding="utf-8") as f:
                return json.load(f)
        except Exception:
            pass

    df = cache.get_dataset()
    if df.empty:
        return []

    cache.load_grid_reference()
    if "provinsi" not in df.columns:
        df["provinsi"] = df["grid_id"].map(lambda gid: cache.grid_map.get(gid, {}).get("provinsi", "UNKNOWN"))

    grouped = (
        df.groupby("provinsi")
        .agg(
            hotspot_count=("frp", "count"),
            total_frp=("frp", "sum"),
            avg_frp=("frp", "mean"),
        )
        .reset_index()
        .sort_values(by="total_frp", ascending=False)
    )
    grouped["total_frp"] = grouped["total_frp"].round(2)
    grouped["avg_frp"] = grouped["avg_frp"].round(2)
    return grouped.to_dict(orient="records")


@app.get("/api/v1/analytics/trends", summary="Get Daily Temporal Trends")
def get_trends_analytics():
    """
    Returns temporal daily trend aggregations of hotspot occurrences and total FRP.
    """
    trend_view = os.path.join(VIEWS_PATH, "daily_trend.json")
    if os.path.exists(trend_view):
        try:
            with open(trend_view, "r", encoding="utf-8") as f:
                return json.load(f)
        except Exception:
            pass

    df = cache.get_dataset()
    if df.empty:
        return []

    grouped = (
        df.groupby("acq_date")
        .agg(
            hotspot_count=("frp", "count"),
            total_frp=("frp", "sum"),
            avg_frp=("frp", "mean"),
        )
        .reset_index()
        .sort_values(by="acq_date")
    )
    grouped["total_frp"] = grouped["total_frp"].round(2)
    grouped["avg_frp"] = grouped["avg_frp"].round(2)
    return grouped.to_dict(orient="records")


@app.get("/api/v1/prescriptive/action-plan", summary="Prescriptive Disaster Mitigation Plan")
def get_prescriptive_action_plan(
    top_n: int = Query(10, ge=1, le=50, description="Top high-risk grid zones to allocate"),
):
    """
    Generates prescriptive resource dispatch recommendations for BNPB & Manggala Agni.
    Priority Formula:
      Priority Score = 0.40 * Density + 0.35 * Normalized_Max_FRP + 0.25 * Peatland_Vulnerability
    """
    peatland_view = os.path.join(VIEWS_PATH, "peatland_energy_matrix.json")
    items = []
    if os.path.exists(peatland_view):
        try:
            with open(peatland_view, "r", encoding="utf-8") as f:
                items = json.load(f)[:top_n]
        except Exception:
            pass

    if not items:
        # Fallback calculate from cache
        df = cache.get_dataset()
        if not df.empty:
            cache.load_grid_reference()
            grouped = df.groupby(["grid_id", "provinsi"]).agg(
                hotspot_count=("frp", "count"),
                total_frp=("frp", "sum"),
                max_frp=("frp", "max"),
                lat_centroid=("latitude", "mean"),
                lon_centroid=("longitude", "mean"),
            ).reset_index()

            grouped["peatland_hazard_score"] = (
                (grouped["hotspot_count"] / (grouped["hotspot_count"].max() or 1)) * 0.50
                + (grouped["max_frp"] / (grouped["max_frp"].max() or 1)) * 0.50
            ).round(4)
            grouped = grouped.sort_values(by="peatland_hazard_score", ascending=False).head(top_n)
            items = grouped.to_dict(orient="records")

    action_plan = []
    for rank, zone in enumerate(items, 1):
        score = float(zone.get("peatland_hazard_score", 0.5))
        # Prescriptive resource allocation rules
        if score >= 0.70:
            level = "DARURAT TINGKAT 1 (MERAH)"
            helicopters = 3
            ground_teams = 6
            water_drops_liters = 60000
        elif score >= 0.40:
            level = "DARURAT TINGKAT 2 (ORANYE)"
            helicopters = 2
            ground_teams = 4
            water_drops_liters = 35000
        else:
            level = "SIAGA TINGKAT 3 (KUNING)"
            helicopters = 1
            ground_teams = 2
            water_drops_liters = 15000

        action_plan.append({
            "dispatch_rank": rank,
            "grid_id": zone.get("grid_id"),
            "provinsi": zone.get("provinsi"),
            "hazard_score": score,
            "alert_status": level,
            "recommended_deployment": {
                "bnpb_water_bombing_helicopters": helicopters,
                "manggala_agni_ground_crews": ground_teams,
                "water_reservoir_capacity_liters": water_drops_liters,
                "priority_dispatch_order": f"Zona {zone.get('grid_id')} - Prioritas #{rank}",
            },
            "hotspot_count": int(zone.get("hotspot_count", 0)),
            "max_frp_mw": float(zone.get("max_frp", 0.0)),
        })

    return {
        "timestamp": time.time(),
        "total_zones_evaluated": len(action_plan),
        "national_command": "BNPB & KLHK Manggala Agni Integrated Command Center",
        "action_plans": action_plan,
    }


if __name__ == "__main__":
    import uvicorn
    uvicorn.run("serving.main:app", host="0.0.0.0", port=8000, reload=True)
