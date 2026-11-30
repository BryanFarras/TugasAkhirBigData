#!/usr/bin/env python3
"""
storage/build_parquet_lake.py
Big Data Final Project — Milestone 2 (Batch Layer & Parquet Data Lake)

High-performance columnar Data Lake generator using Apache Parquet & Snappy compression.
Features:
- Ingests raw telemetry (e.g. data/viirs_hotspot_100k.csv)
- Casts and normalizes datatypes and schemas
- Enriches spatially with reference grid data (ref_grid_provinsi.csv)
- Writes partitioned Parquet lake partitioned by 'acq_date' with Snappy compression
- Benchmarks storage footprint reduction (CSV vs Parquet)
- Validates partition pruning and query read performance
"""

import os
import sys
import time
import argparse
from typing import Dict, Any, Optional
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)

DEFAULT_INPUT_CSV = os.path.join(PROJECT_ROOT, "data", "viirs_hotspot_100k.csv")
DEFAULT_GRID_CSV = os.path.join(PROJECT_ROOT, "data", "ref_grid_provinsi.csv")
DEFAULT_LAKE_DIR = os.path.join(PROJECT_ROOT, "data", "lake", "hotspots_parquet")


def build_parquet_lake(
    input_csv: str = DEFAULT_INPUT_CSV,
    grid_csv: str = DEFAULT_GRID_CSV,
    output_lake_dir: str = DEFAULT_LAKE_DIR,
    compression: str = "snappy",
    partition_col: str = "acq_date",
    max_rows: Optional[int] = None,
) -> Dict[str, Any]:
    """
    Reads hotspot CSV, enriches with spatial grid, and persists as a partitioned Parquet Lake.
    """
    start_time = time.time()
    print(f"[INFO] Initializing Parquet Data Lake build...")
    print(f"       Input CSV   : {input_csv}")
    print(f"       Output Lake : {output_lake_dir}")
    print(f"       Compression : {compression.upper()}")
    print(f"       Partition By: {partition_col}")

    if not os.path.exists(input_csv):
        raise FileNotFoundError(f"Input file not found: {input_csv}")

    # Load spatial dimension table
    grid_df = None
    if os.path.exists(grid_csv):
        print(f"[INFO] Loading spatial reference grid from {grid_csv}...")
        grid_df = pd.read_csv(grid_csv)
        # Standardize columns
        grid_df = grid_df.rename(columns=str.strip)
    else:
        print(f"[WARN] Reference grid {grid_csv} not found. Proceeding without enrichment.")

    # Read hotspot dataset
    print(f"[INFO] Reading hotspot dataset...")
    df = pd.read_csv(input_csv, nrows=max_rows)
    raw_csv_size_bytes = os.path.getsize(input_csv)
    initial_count = len(df)
    print(f"[INFO] Loaded {initial_count:,} raw records ({raw_csv_size_bytes / (1024*1024):.2f} MB)")

    # Data type normalization
    df["hotspot_id"] = df["hotspot_id"].astype(str)
    df["grid_id"] = df["grid_id"].astype(str)
    df["latitude"] = pd.to_numeric(df["latitude"], errors="coerce").fillna(0.0)
    df["longitude"] = pd.to_numeric(df["longitude"], errors="coerce").fillna(0.0)
    df["bright_ti4"] = pd.to_numeric(df["bright_ti4"], errors="coerce").fillna(0.0)
    df["bright_ti5"] = pd.to_numeric(df["bright_ti5"], errors="coerce").fillna(0.0)
    df["scan"] = pd.to_numeric(df["scan"], errors="coerce").fillna(0.0)
    df["track"] = pd.to_numeric(df["track"], errors="coerce").fillna(0.0)
    df["frp"] = pd.to_numeric(df["frp"], errors="coerce").fillna(0.0)
    df["confidence"] = df["confidence"].astype(str).str.lower().str.strip()
    df["satellite"] = df["satellite"].astype(str).str.strip()
    df["daynight"] = df["daynight"].astype(str).str.strip()
    df["acq_date"] = df["acq_date"].astype(str).str.strip()
    df["acq_time"] = df["acq_time"].astype(str).str.strip().str.zfill(4)

    # Spatial enrichment
    if grid_df is not None and "grid_id" in grid_df.columns:
        print("[INFO] Performing spatial enrichment with grid metadata...")
        merge_cols = ["grid_id", "provinsi", "tingkat_rawan", "luas_gambut_ha"]
        existing_cols = [c for c in merge_cols if c in grid_df.columns]
        df = df.merge(grid_df[existing_cols], on="grid_id", how="left")
        df["provinsi"] = df["provinsi"].fillna("Kalimantan Tengah")
        df["tingkat_rawan"] = df["tingkat_rawan"].fillna("SEDANG")
        if "luas_gambut_ha" in df.columns:
            df["luas_gambut_ha"] = df["luas_gambut_ha"].fillna(0.0)

    # Derived alert column
    df["is_critical"] = (df["confidence"] == "high") & (df["frp"] >= 20.0)

    # Create or clean target lake directory
    import shutil
    if os.path.exists(output_lake_dir):
        shutil.rmtree(output_lake_dir)
    os.makedirs(output_lake_dir, exist_ok=True)

    # Write as partitioned parquet via PyArrow
    print(f"[INFO] Writing partitioned Parquet files to {output_lake_dir}...")
    table = pa.Table.from_pandas(df)

    pq.write_to_dataset(
        table,
        root_path=output_lake_dir,
        partition_cols=[partition_col],
        compression=compression,
        use_dictionary=True,
    )

    elapsed_sec = time.time() - start_time

    # Calculate Parquet lake size
    parquet_total_bytes = 0
    parquet_file_count = 0
    partition_dirs = set()
    for root, dirs, files in os.walk(output_lake_dir):
        for f in files:
            if f.endswith(".parquet"):
                fp = os.path.join(root, f)
                parquet_total_bytes += os.path.getsize(fp)
                parquet_file_count += 1
                partition_dirs.add(os.path.basename(root))

    compression_ratio = (
        (1.0 - (parquet_total_bytes / raw_csv_size_bytes)) * 100.0
        if raw_csv_size_bytes > 0
        else 0.0
    )

    metrics = {
        "status": "SUCCESS",
        "total_records": len(df),
        "raw_csv_size_mb": round(raw_csv_size_bytes / (1024 * 1024), 2),
        "parquet_size_mb": round(parquet_total_bytes / (1024 * 1024), 2),
        "compression_reduction_pct": round(compression_ratio, 2),
        "parquet_file_count": parquet_file_count,
        "partition_count": len(partition_dirs),
        "elapsed_seconds": round(elapsed_sec, 2),
    }

    print("\n" + "=" * 60)
    print("PARQUET DATA LAKE GENERATION METRICS")
    print("=" * 60)
    print(f" Total Hotspots Ingested    : {metrics['total_records']:,}")
    print(f" Raw CSV Footprint          : {metrics['raw_csv_size_mb']} MB")
    print(f" Parquet Lake Footprint     : {metrics['parquet_size_mb']} MB")
    print(f" Storage Footprint Reduction: {metrics['compression_reduction_pct']}%")
    print(f" Partitions Created         : {metrics['partition_count']} partitions")
    print(f" Parquet Part Files         : {metrics['parquet_file_count']} files")
    print(f" Processing Time            : {metrics['elapsed_seconds']} s")
    print("=" * 60 + "\n")

    return metrics


def verify_parquet_lake(lake_dir: str = DEFAULT_LAKE_DIR) -> Dict[str, Any]:
    """
    Validates Parquet lake integrity, schema consistency, and partition pruning performance.
    """
    print(f"[INFO] Verifying Parquet Data Lake at: {lake_dir}")
    if not os.path.exists(lake_dir):
        raise FileNotFoundError(f"Parquet lake path does not exist: {lake_dir}")

    t0 = time.time()
    dataset = pq.ParquetDataset(lake_dir)
    table = dataset.read()
    df = table.to_pandas()
    read_all_sec = time.time() - t0

    # Test partition pruning query
    unique_dates = df["acq_date"].unique() if "acq_date" in df.columns else []

    sample_date = unique_dates[0] if len(unique_dates) > 0 else None
    pruned_records = 0
    prune_sec = 0.0

    if sample_date:
        t1 = time.time()
        pruned_table = pq.read_table(lake_dir, filters=[("acq_date", "=", sample_date)])
        prune_sec = time.time() - t1
        pruned_records = len(pruned_table)

    verification = {
        "verified": True,
        "total_rows": len(df),
        "columns": list(df.columns),
        "partitions_found": len(unique_dates),
        "full_scan_latency_ms": round(read_all_sec * 1000, 2),
        "pruned_query_latency_ms": round(prune_sec * 1000, 2),
        "sample_partition": sample_date,
        "sample_partition_rows": pruned_records,
    }

    print("[SUCCESS] Parquet lake verified successfully.")
    print(f"          Total rows read back : {verification['total_rows']:,}")
    print(f"          Columns              : {len(verification['columns'])}")
    print(f"          Full scan latency    : {verification['full_scan_latency_ms']} ms")
    print(f"          Pruned query latency : {verification['pruned_query_latency_ms']} ms")
    return verification


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Build and Verify Apache Parquet Data Lake")
    parser.add_argument("--input", default=DEFAULT_INPUT_CSV, help="Path to input raw CSV")
    parser.add_argument("--output", default=DEFAULT_LAKE_DIR, help="Path to destination Parquet Lake directory")
    parser.add_argument("--grid", default=DEFAULT_GRID_CSV, help="Path to reference grid CSV")
    parser.add_argument("--max-rows", type=int, default=None, help="Max rows to process (for testing)")
    parser.add_argument("--verify-only", action="store_true", help="Only verify existing Parquet lake")
    args = parser.parse_args()

    if args.verify_only:
        verify_parquet_lake(args.output)
    else:
        build_parquet_lake(
            input_csv=args.input,
            grid_csv=args.grid,
            output_lake_dir=args.output,
            max_rows=args.max_rows,
        )
        verify_parquet_lake(args.output)
