"""
streaming/broadcast_lookup.py
In-Memory Broadcast Spatial Lookup Module for Karhutla Monitoring Pipeline.
Enriches active hotspot events with provincial boundaries, island groups,
fire hazard risk levels, and peatland coverage metrics from ref_grid_provinsi.csv.
"""

import os
import csv
from typing import Dict, Any, Optional

try:
    from pyspark.sql import SparkSession, DataFrame
    from pyspark.sql.functions import broadcast, col, lit, coalesce
    from pyspark.sql.types import StructType, StructField, StringType, IntegerType
    HAS_PYSPARK = True
except ImportError:
    HAS_PYSPARK = False


# Reference Grid Schema Definition
if HAS_PYSPARK:
    REF_GRID_SCHEMA = StructType([
        StructField("grid_id", StringType(), False),
        StructField("provinsi", StringType(), True),
        StructField("pulau", StringType(), True),
        StructField("tingkat_rawan", StringType(), True),
        StructField("luas_gambut_ha", IntegerType(), True),
    ])
else:
    REF_GRID_SCHEMA = None

DEFAULT_CSV_PATH = os.path.join(
    os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
    "data",
    "ref_grid_provinsi.csv"
)


def load_reference_grid_df(spark: "SparkSession", csv_path: Optional[str] = None) -> "DataFrame":
    """
    Loads ref_grid_provinsi.csv into a cached Spark DataFrame.
    """
    if not HAS_PYSPARK:
        raise ImportError("pyspark is required to call load_reference_grid_df")

    path = csv_path or DEFAULT_CSV_PATH
    if not os.path.exists(path):
        raise FileNotFoundError(f"Reference grid CSV not found at: {path}")

    ref_df = (
        spark.read
        .option("header", "true")
        .schema(REF_GRID_SCHEMA)
        .csv(path)
        .cache()
    )
    return ref_df


def join_with_reference(hotspots_df: "DataFrame", ref_df: "DataFrame") -> "DataFrame":
    """
    Executes an in-memory broadcast hash join between incoming hotspot stream
    and the 239 static reference grid cells on 'grid_id'.
    """
    if not HAS_PYSPARK:
        raise ImportError("pyspark is required to call join_with_reference")

    joined_df = hotspots_df.join(
        broadcast(ref_df),
        on="grid_id",
        how="left"
    )

    # Impute missing values for unmatched / border points
    enriched_df = (
        joined_df
        .withColumn("provinsi", coalesce(col("provinsi"), lit("UNKNOWN")))
        .withColumn("pulau", coalesce(col("pulau"), lit("UNKNOWN")))
        .withColumn("tingkat_rawan", coalesce(col("tingkat_rawan"), lit("RENDAH")))
        .withColumn("luas_gambut_ha", coalesce(col("luas_gambut_ha"), lit(0)))
    )
    return enriched_df


def load_reference_grid_dict(csv_path: Optional[str] = None) -> Dict[str, Dict[str, Any]]:
    """
    Pure-Python in-memory dictionary lookup for offline testing and fast non-Spark lookups.
    Returns: {grid_id: {"provinsi": ..., "pulau": ..., "tingkat_rawan": ..., "luas_gambut_ha": ...}}
    """
    path = csv_path or DEFAULT_CSV_PATH
    if not os.path.exists(path):
        raise FileNotFoundError(f"Reference grid CSV not found at: {path}")

    lookup = {}
    with open(path, mode="r", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for row in reader:
            grid_id = row["grid_id"].strip()
            lookup[grid_id] = {
                "provinsi": row.get("provinsi", "UNKNOWN").strip(),
                "pulau": row.get("pulau", "UNKNOWN").strip(),
                "tingkat_rawan": row.get("tingkat_rawan", "RENDAH").strip(),
                "luas_gambut_ha": int(row.get("luas_gambut_ha", 0)),
            }
    return lookup
