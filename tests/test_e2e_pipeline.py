"""
tests/test_e2e_pipeline.py
Tier 3 Cross-Feature Integration Suite (5 Tests).
Validates end-to-end pipeline dataflow across all 5 architectural layers:
Ingestion (Kafka) -> Streaming (Spark) -> Storage (HBase & Parquet) -> Serving (FastAPI) -> Prescriptive DSS.
Dual execution: works with pytest and as standalone script.
"""

import os
import sys
import json
import shutil
import tempfile
import pandas as pd
import pytest

# Ensure project root in sys.path
PROJECT_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)

from tests.conftest import (
    MockKafkaProducer,
    MockHappyBaseConnection,
    get_sample_telemetry_record,
    get_critical_hotspot_record,
    get_ref_grid_df,
    generate_rowkey,
    is_critical_anomaly,
    calculate_cri,
    allocate_resources,
    broadcast_spatial_join,
    run_tests_standalone
)


# ==============================================================================
# Tier 3: Cross-Feature Pairwise Integration Tests (5 Tests)
# ==============================================================================

@pytest.mark.tier3
def test_e2e_telemetry_to_hbase_sink_roundtrip(mock_kafka, mock_hbase, ref_grid_df):
    """
    Tier 3: Ingestion -> Streaming -> HBase Storage Roundtrip.
    Pushes telemetry to Kafka topic 'hotspot-stream', enriches with broadcast lookup,
    filters critical anomalies, and persists to HBase operational table 'hotspot'.
    """
    producer = mock_kafka
    conn = mock_hbase
    table = conn.table("hotspot")

    # Step 1: Emit 5 test records (3 nominal, 2 critical)
    records = [
        get_sample_telemetry_record(),
        get_critical_hotspot_record(),
        dict(get_sample_telemetry_record(), hotspot_id="g086111#79739078#0631#23499", frp=5.0, confidence="nominal"),
        dict(get_critical_hotspot_record(), hotspot_id="g086113#79739076#0542#10999", frp=120.0, confidence="high"),
        dict(get_sample_telemetry_record(), hotspot_id="g086111#79739078#0631#23500", frp=15.0, confidence="nominal")
    ]

    for r in records:
        payload = json.dumps(r)
        producer.produce(topic="hotspot-stream", key=r["grid_id"], value=payload)

    assert len(producer.messages_sent) == 5

    # Step 2: Streaming micro-batch consumes from Kafka & executes spatial join + filter
    consumed = [m["value"] for m in producer.messages_sent]
    enriched = broadcast_spatial_join(consumed, ref_grid_df)

    assert len(enriched) == 5

    # Step 3: Stream sink writes to HBase table 'hotspot' with reverse-date RowKeys
    for item in enriched:
        rk = generate_rowkey(item["grid_id"], item["acq_date"], item["acq_time"], item["hotspot_id"])
        data = {
            b"d:latitude": str(item["latitude"]).encode("utf-8"),
            b"d:longitude": str(item["longitude"]).encode("utf-8"),
            b"d:frp": str(item["frp"]).encode("utf-8"),
            b"d:confidence": str(item["confidence"]).encode("utf-8"),
            b"g:provinsi": item["provinsi"].encode("utf-8"),
            b"g:tingkat_rawan": item["tingkat_rawan"].encode("utf-8"),
            b"a:is_critical": str(item["is_critical"]).lower().encode("utf-8"),
            b"a:alert_level": item["alert_level"].encode("utf-8")
        }
        table.put(rk, data)

    # Step 4: Validate HBase storage
    all_rows = list(table.scan())
    assert len(all_rows) == 5

    # Verify critical alerts in HBase
    critical_rows = [r for k, r in all_rows if r.get(b"a:is_critical") == b"true"]
    assert len(critical_rows) == 3  # get_sample_telemetry_record frp=25.4 (high), plus the two get_critical_hotspot_record


@pytest.mark.tier3
def test_e2e_hbase_to_fastapi_serving_consistency(mock_hbase):
    """
    Tier 3: HBase Storage -> FastAPI Serving Consistency.
    Verifies that records stored in HBase can be retrieved via the Serving layer with
    exact field preservation, type casting, and descending chronological ordering.
    """
    conn = mock_hbase
    table = conn.table("hotspot")

    # Populate 3 distinct dates in cell g086113
    rk_old = generate_rowkey("g086113", "2026-09-19", "0500", "id1")
    rk_mid = generate_rowkey("g086113", "2026-09-22", "0500", "id2")
    rk_new = generate_rowkey("g086113", "2026-09-25", "0500", "id3")

    table.put(rk_old, {b"d:frp": b"10.0", b"d:date": b"2026-09-19", b"a:is_critical": b"false"})
    table.put(rk_mid, {b"d:frp": b"45.0", b"d:date": b"2026-09-22", b"a:is_critical": b"true"})
    table.put(rk_new, {b"d:frp": b"85.0", b"d:date": b"2026-09-25", b"a:is_critical": b"true"})

    # Emulate FastAPI retrieval query: prefix scan on g086113#
    scanned = list(table.scan(row_prefix=b"g086113#"))
    assert len(scanned) == 3

    # Verify reverse-chronological ordering: 2026-09-25 -> 2026-09-22 -> 2026-09-19
    dates_retrieved = [r[b"d:date"].decode("utf-8") for _, r in scanned]
    assert dates_retrieved == ["2026-09-25", "2026-09-22", "2026-09-19"]

    # Filter critical alerts
    critical_alerts = [r for _, r in scanned if r.get(b"a:is_critical") == b"true"]
    assert len(critical_alerts) == 2


@pytest.mark.tier3
def test_e2e_parquet_lake_partitioning_and_query():
    """
    Tier 3: Batch Storage -> Columnar Parquet Data Lake & Hive Partitioning.
    Writes records partitioned by acq_date=YYYY-MM-DD in Snappy Parquet, then reads back
    with column pruning, verifying schema consistency and partition projection.
    """
    temp_dir = tempfile.mkdtemp(prefix="karhutla_parquet_lake_")
    try:
        # Sample dataset spanning multiple dates
        data = [
            {"hotspot_id": "h1", "grid_id": "g086111", "acq_date": "2026-09-21", "frp": 25.4, "confidence": "high"},
            {"hotspot_id": "h2", "grid_id": "g086111", "acq_date": "2026-09-21", "frp": 12.0, "confidence": "nominal"},
            {"hotspot_id": "h3", "grid_id": "g086113", "acq_date": "2026-09-22", "frp": 80.5, "confidence": "high"},
            {"hotspot_id": "h4", "grid_id": "g088110", "acq_date": "2026-09-23", "frp": 35.2, "confidence": "high"}
        ]
        df = pd.DataFrame(data)

        # Write partitioned Snappy Parquet data lake
        for date_val, group in df.groupby("acq_date"):
            part_dir = os.path.join(temp_dir, f"acq_date={date_val}")
            os.makedirs(part_dir, exist_ok=True)
            part_path = os.path.join(part_dir, "part-0000.snappy.parquet")
            group.drop(columns=["acq_date"]).to_parquet(part_path, compression="snappy", index=False)

        # Verify physical partition directories exist
        subdirs = os.listdir(temp_dir)
        assert "acq_date=2026-09-21" in subdirs
        assert "acq_date=2026-09-22" in subdirs
        assert "acq_date=2026-09-23" in subdirs

        # Query single partition (Partition Pruning emulation)
        p21_file = os.path.join(temp_dir, "acq_date=2026-09-21", "part-0000.snappy.parquet")
        p21_df = pd.read_parquet(p21_file, columns=["hotspot_id", "frp"])
        assert len(p21_df) == 2
        assert list(p21_df.columns) == ["hotspot_id", "frp"]
        assert p21_df["frp"].sum() == pytest.approx(37.4)

    finally:
        shutil.rmtree(temp_dir, ignore_errors=True)


@pytest.mark.tier3
def test_e2e_fastapi_to_dss_recommendation_flow(ref_grid_df):
    """
    Tier 3: Serving API -> Prescriptive Decision Support System.
    Aggregates active fire metrics per grid cell, computes Composite Risk Index (CRI),
    and validates tactical resource deployment (Water-bombing helis & Manggala Agni brigades).
    Specifically verifies emergency cluster cell g086113 in Kalimantan Tengah.
    """
    # Grid cell metrics: g086113 has peak FRP 366.04, high count, 96,000 ha peat
    g086113_count = 5160
    g086113_peak_frp = 366.04
    g086113_peat_ha = 96000.0

    # Calculate CRI score
    cri = calculate_cri(g086113_count, g086113_peak_frp, g086113_peat_ha)
    assert cri >= 75.0, f"Expected DARURAT CRI (>=75.0), got {cri}"
    assert round(cri, 1) == 84.5  # Ground truth value: 84.51

    # Allocate tactical firefighting resources
    allocation = allocate_resources(cri, g086113_peak_frp, g086113_count, g086113_peat_ha)

    assert allocation["level"] == "DARURAT"
    assert allocation["water_bombing_helis"] == 5  # Max fleet limit
    assert allocation["manggala_agni_brigades"] == 10  # Max brigade limit


@pytest.mark.tier3
def test_e2e_corrupt_data_quarantine_resilience(mock_kafka, mock_hbase, ref_grid_df):
    """
    Tier 3: Resilience under Malformed / Corrupt Input Stream.
    Streams a batch with 3 valid and 2 corrupt messages (missing FRP, invalid JSON).
    Verifies valid records reach HBase and corrupt records are safely quarantined
    without crashing the streaming engine.
    """
    producer = mock_kafka
    conn = mock_hbase
    table = conn.table("hotspot")

    valid_rec = get_sample_telemetry_record()
    corrupt_rec = dict(valid_rec)
    del corrupt_rec["frp"]

    batch_inputs = [
        {"valid": True, "data": valid_rec},
        {"valid": False, "data": corrupt_rec},
        {"valid": True, "data": dict(valid_rec, hotspot_id="h_valid_2", frp=30.0)},
        {"valid": False, "data": {"corrupted": "bad_json"}},
        {"valid": True, "data": dict(valid_rec, hotspot_id="h_valid_3", frp=45.0)}
    ]

    quarantine_log = []
    processed_count = 0

    for item in batch_inputs:
        rec = item["data"]
        # Validation filter in streaming consumer
        if "frp" not in rec or "grid_id" not in rec:
            quarantine_log.append({"error": "SchemaValidationError", "raw": rec})
            continue

        try:
            frp = float(rec["frp"])
            rk = generate_rowkey(rec["grid_id"], rec["acq_date"], rec["acq_time"], rec["hotspot_id"])
            table.put(rk, {b"d:frp": str(frp).encode("utf-8")})
            processed_count += 1
        except Exception as e:
            quarantine_log.append({"error": type(e).__name__, "raw": rec})

    # Assertions
    assert processed_count == 3
    assert len(quarantine_log) == 2
    assert len(list(table.scan())) == 3


# Standalone execution
if __name__ == "__main__":
    sys.exit(run_tests_standalone(globals(), __file__))
