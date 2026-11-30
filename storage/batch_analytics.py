#!/usr/bin/env python3
"""
storage/batch_analytics.py
Big Data Final Project — Milestone 2 (Batch Layer & Parquet Data Lake)

Batch Analytics Engine computing historical aggregations, peatland vulnerability matrices,
and spatial risk rankings using PyArrow/DuckDB/PySpark.
Features:
- Provincial aggregation: Total hotspots, Sum FRP, Mean FRP, Peak FRP
- Peatland Thermal Energy Accumulation Matrix (MW & Radiative Energy)
- Temporal trends: Daily and hourly fire intensity distribution
- Prescriptive Priority Index calculation:
    Priority = 0.40 * Density + 0.35 * Peak_FRP + 0.25 * Peatland_Vulnerability
- Exports materialized batch views to 'data/lake/batch_views/' for fast serving
"""

import os
import sys
import json
import time
import argparse
from typing import Dict, Any, List
import pandas as pd
import pyarrow.parquet as pq

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)

DEFAULT_LAKE_DIR = os.path.join(PROJECT_ROOT, "data", "lake", "hotspots_parquet")
DEFAULT_VIEWS_DIR = os.path.join(PROJECT_ROOT, "data", "lake", "batch_views")
DEFAULT_GRID_CSV = os.path.join(PROJECT_ROOT, "data", "ref_grid_provinsi.csv")


def run_batch_analytics(
    lake_dir: str = DEFAULT_LAKE_DIR,
    views_dir: str = DEFAULT_VIEWS_DIR,
    grid_csv: str = DEFAULT_GRID_CSV,
) -> Dict[str, Any]:
    """
    Executes full batch analytics pipeline on the Parquet Data Lake.
    """
    start_time = time.time()
    print(f"[INFO] Initializing Batch Layer Analytics...")
    print(f"       Lake Source : {lake_dir}")
    print(f"       Views Sink  : {views_dir}")

    os.makedirs(views_dir, exist_ok=True)

    # 1. Read from Parquet Data Lake
    if not os.path.exists(lake_dir):
        raise FileNotFoundError(f"Parquet Lake directory does not exist: {lake_dir}")

    t_read = time.time()
    table = pq.read_table(lake_dir)
    df = table.to_pandas()
    read_sec = time.time() - t_read
    print(f"[INFO] Read {len(df):,} records from lake in {read_sec:.2f}s")

    # Load grid metadata for peatland hectares if needed
    if os.path.exists(grid_csv):
        grid_df = pd.read_csv(grid_csv)
        grid_df = grid_df.rename(columns=str.strip)
        if "luas_gambut_ha" in grid_df.columns and "luas_gambut_ha" not in df.columns:
            df = df.merge(grid_df[["grid_id", "luas_gambut_ha"]], on="grid_id", how="left")
            df["luas_gambut_ha"] = df["luas_gambut_ha"].fillna(0.0)

    # 2. Provincial Aggregations
    print("[INFO] Computing Provincial Aggregations (Total FRP, Mean FRP, Peak FRP)...")
    prov_agg = df.groupby("provinsi").agg(
        hotspot_count=("frp", "count"),
        total_frp=("frp", "sum"),
        avg_frp=("frp", "mean"),
        max_frp=("frp", "max"),
        critical_count=("is_critical", "sum"),
    ).reset_index()

    prov_agg["total_frp"] = prov_agg["total_frp"].round(2)
    prov_agg["avg_frp"] = prov_agg["avg_frp"].round(2)
    prov_agg["max_frp"] = prov_agg["max_frp"].round(2)
    prov_agg = prov_agg.sort_values(by="total_frp", ascending=False)

    prov_path = os.path.join(views_dir, "provinsi_summary.parquet")
    prov_agg.to_parquet(prov_path, compression="snappy")
    prov_json_path = os.path.join(views_dir, "provinsi_summary.json")
    prov_agg.to_json(prov_json_path, orient="records", indent=2)

    # 3. Peatland Thermal Energy Accumulation Matrix
    print("[INFO] Computing Peatland Thermal Energy Accumulation Matrix...")
    if "luas_gambut_ha" not in df.columns:
        df["luas_gambut_ha"] = 150000.0  # fallback baseline

    # Radiative energy accumulation per grid
    grid_agg = df.groupby(["grid_id", "provinsi"]).agg(
        hotspot_count=("frp", "count"),
        total_frp=("frp", "sum"),
        avg_frp=("frp", "mean"),
        max_frp=("frp", "max"),
        lat_centroid=("latitude", "mean"),
        lon_centroid=("longitude", "mean"),
        luas_gambut_ha=("luas_gambut_ha", "max"),
    ).reset_index()

    # Peatland vulnerability energy metric
    # Cumulative Thermal Energy = FRP (MW) * estimated duration factor (hours)
    # Energy in Mega-Joules: 1 MW = 1 MJ/s = 3600 MJ/hour
    grid_agg["energy_accum_gj"] = (grid_agg["total_frp"] * 3.6).round(2)
    grid_agg["peatland_hazard_score"] = (
        (grid_agg["hotspot_count"] / grid_agg["hotspot_count"].max()) * 0.40
        + (grid_agg["max_frp"] / grid_agg["max_frp"].max()) * 0.35
        + (grid_agg["luas_gambut_ha"] / (grid_agg["luas_gambut_ha"].max() or 1.0)) * 0.25
    ).round(4)

    grid_agg = grid_agg.sort_values(by="peatland_hazard_score", ascending=False)
    peatland_path = os.path.join(views_dir, "peatland_energy_matrix.parquet")
    grid_agg.to_parquet(peatland_path, compression="snappy")
    peatland_json_path = os.path.join(views_dir, "peatland_energy_matrix.json")
    grid_agg.head(50).to_json(peatland_json_path, orient="records", indent=2)

    # 4. Temporal Trends (Daily & Diurnal Day/Night)
    print("[INFO] Computing Temporal Trends...")
    trend_agg = df.groupby("acq_date").agg(
        hotspot_count=("frp", "count"),
        total_frp=("frp", "sum"),
        avg_frp=("frp", "mean"),
        critical_count=("is_critical", "sum"),
    ).reset_index()
    trend_agg["total_frp"] = trend_agg["total_frp"].round(2)
    trend_agg["avg_frp"] = trend_agg["avg_frp"].round(2)
    trend_agg = trend_agg.sort_values(by="acq_date")

    trend_path = os.path.join(views_dir, "daily_trend.parquet")
    trend_agg.to_parquet(trend_path, compression="snappy")
    trend_json_path = os.path.join(views_dir, "daily_trend.json")
    trend_agg.to_json(trend_json_path, orient="records", indent=2)

    # Diurnal (Day/Night) distribution
    diurnal_agg = df.groupby("daynight").agg(
        count=("frp", "count"),
        total_frp=("frp", "sum"),
        avg_frp=("frp", "mean"),
    ).reset_index()
    diurnal_agg["total_frp"] = diurnal_agg["total_frp"].round(2)
    diurnal_agg["avg_frp"] = diurnal_agg["avg_frp"].round(2)
    diurnal_json_path = os.path.join(views_dir, "diurnal_distribution.json")
    diurnal_agg.to_json(diurnal_json_path, orient="records", indent=2)

    elapsed = time.time() - start_time
    summary = {
        "status": "SUCCESS",
        "total_records_analyzed": len(df),
        "provinces_count": len(prov_agg),
        "grids_evaluated": len(grid_agg),
        "dates_analyzed": len(trend_agg),
        "top_province": prov_agg.iloc[0]["provinsi"],
        "top_province_frp": float(prov_agg.iloc[0]["total_frp"]),
        "elapsed_seconds": round(elapsed, 2),
        "views_generated": [
            prov_path,
            peatland_path,
            trend_path,
            prov_json_path,
            peatland_json_path,
            trend_json_path,
            diurnal_json_path,
        ],
    }

    print("\n" + "=" * 60)
    print("BATCH LAYER ANALYTICS SUMMARY")
    print("=" * 60)
    print(f" Records Analyzed         : {summary['total_records_analyzed']:,}")
    print(f" Provinces Covered        : {summary['provinces_count']}")
    print(f" Top Hotspot Province     : {summary['top_province']} ({summary['top_province_frp']} MW)")
    print(f" Grids Evaluated          : {summary['grids_evaluated']}")
    print(f" Materialized Views Saved : {len(summary['views_generated'])} files")
    print(f" Execution Duration       : {summary['elapsed_seconds']} s")
    print("=" * 60 + "\n")

    return summary


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Run Batch Layer Analytics on Parquet Lake")
    parser.add_argument("--lake", default=DEFAULT_LAKE_DIR, help="Path to Parquet Lake")
    parser.add_argument("--views", default=DEFAULT_VIEWS_DIR, help="Destination directory for batch views")
    parser.add_argument("--grid", default=DEFAULT_GRID_CSV, help="Path to reference grid CSV")
    args = parser.parse_args()

    run_batch_analytics(args.lake, args.views, args.grid)
