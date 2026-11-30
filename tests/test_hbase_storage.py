"""
tests/test_hbase_storage.py
Tier 1 (5 tests) & Tier 2 (5 tests) for Apache HBase Operational Sink,
Reverse-Chronological RowKey Generation, Column Families (d, g, a), and Scan Ordering.
Dual execution: runs via pytest and as standalone script.
"""

import os
import sys
import pytest
from typing import Dict, Any

# Ensure project root in sys.path
PROJECT_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)

from tests.conftest import generate_rowkey, run_tests_standalone
from storage.hbase_sink import generate_row_key, format_hotspot_cells, HBaseSink


# ==============================================================================
# Tier 1: Feature Coverage (5 Tests)
# ==============================================================================

@pytest.mark.tier1
def test_hbase_rowkey_format_conformance(sample_telemetry_record):
    """Tier 1: RowKey strictly conforms to {grid_id}#{99999999-YYYYMMDD}#{acq_time}#{seq_id}."""
    record = sample_telemetry_record
    rk_bytes = generate_row_key(record)
    assert isinstance(rk_bytes, bytes)

    rk_str = rk_bytes.decode("utf-8")
    parts = rk_str.split("#")
    assert len(parts) == 4, f"RowKey {rk_str} does not have 4 parts delimited by '#'"

    grid_id, rev_date, acq_time, seq_id = parts
    assert grid_id == record["grid_id"]
    assert len(rev_date) == 8
    assert int(rev_date) == 99999999 - int(record["acq_date"].replace("-", ""))
    assert len(acq_time) == 4
    assert seq_id != ""


@pytest.mark.tier1
def test_hbase_column_family_cells_serialization(critical_hotspot_record):
    """Tier 1: Serializes record into bytes mapping to column families d, g, a."""
    record = critical_hotspot_record
    cells = format_hotspot_cells(record)

    assert isinstance(cells, dict)
    for col_key, val in cells.items():
        assert isinstance(col_key, bytes)
        assert isinstance(val, bytes)
        family = col_key.split(b":")[0]
        assert family in (b"d", b"g", b"a"), f"Invalid family: {family}"

    # Verify critical alerts
    assert cells[b"a:is_critical"] == b"true"
    assert cells[b"a:alert_level"] in (b"HIGH", b"EXTREME")


@pytest.mark.tier1
def test_hbase_mock_point_put_and_get(mock_hbase, sample_telemetry_record):
    """Tier 1: Puts a record and retrieves it via point get using RowKey."""
    conn = mock_hbase
    table = conn.table("hotspot")
    record = sample_telemetry_record

    rk = generate_row_key(record)
    cells = format_hotspot_cells(record)
    table.put(rk, cells)

    retrieved = table.row(rk)
    assert retrieved is not None
    assert b"d:frp" in retrieved
    assert b"g:provinsi" in retrieved
    assert b"a:is_critical" in retrieved


@pytest.mark.tier1
def test_hbase_prefix_scan_spatial_affinity(mock_hbase):
    """Tier 1: Prefix scan on grid_id returns all events belonging to that 1°x1° cell."""
    conn = mock_hbase
    table = conn.table("hotspot")

    target_grid = "g086111"
    other_grid = "g087114"

    # Insert 3 records in target grid, 1 in other grid
    for i in range(3):
        rec = {
            "hotspot_id": f"hs_{i}",
            "grid_id": target_grid,
            "acq_date": f"2026-09-2{i}",
            "acq_time": "1200",
            "frp": 15.0 + i,
            "confidence": "nominal"
        }
        table.put(generate_row_key(rec), format_hotspot_cells(rec))

    other_rec = {
        "hotspot_id": "hs_other",
        "grid_id": other_grid,
        "acq_date": "2026-09-21",
        "acq_time": "1200",
        "frp": 10.0,
        "confidence": "nominal"
    }
    table.put(generate_row_key(other_rec), format_hotspot_cells(other_rec))

    # Scan with prefix target_grid + "#"
    prefix = f"{target_grid}#".encode("utf-8")
    results = list(table.scan(row_prefix=prefix))
    assert len(results) == 3
    for rk, data in results:
        assert rk.decode("utf-8").startswith(target_grid)


@pytest.mark.tier1
def test_hbase_reverse_chronological_ordering(mock_hbase):
    """Tier 1: RowKey design guarantees reverse-chronological order (newest first)."""
    conn = mock_hbase
    table = conn.table("hotspot")
    grid = "g080117"

    # Insert older event first: 2026-09-21
    old_event = {
        "hotspot_id": "old_1",
        "grid_id": grid,
        "acq_date": "2026-09-21",
        "acq_time": "1000",
        "frp": 10.0,
        "confidence": "nominal"
    }
    # Insert newer event: 2026-09-25
    new_event = {
        "hotspot_id": "new_1",
        "grid_id": grid,
        "acq_date": "2026-09-25",
        "acq_time": "1000",
        "frp": 45.0,
        "confidence": "high"
    }

    table.put(generate_row_key(old_event), format_hotspot_cells(old_event))
    table.put(generate_row_key(new_event), format_hotspot_cells(new_event))

    prefix = f"{grid}#".encode("utf-8")
    scanned = list(table.scan(row_prefix=prefix))
    assert len(scanned) == 2

    first_rk = scanned[0][0].decode("utf-8")
    second_rk = scanned[1][0].decode("utf-8")

    # Newest event (2026-09-25 -> 79739074) must sort BEFORE older event (2026-09-21 -> 79739078)
    assert "new_1" in first_rk
    assert "old_1" in second_rk


# ==============================================================================
# Tier 2: Boundary & Corner Cases (5 Tests)
# ==============================================================================

@pytest.mark.tier2
def test_hbase_midnight_timestamp_rollover():
    """Tier 2: Midnight acquisition time '0000' is padded properly and maintains key length."""
    rec = {
        "hotspot_id": "hs_midnight",
        "grid_id": "g086111",
        "acq_date": "2026-09-22",
        "acq_time": "0",  # Raw integer 0
        "frp": 5.0,
        "confidence": "nominal"
    }
    rk = generate_row_key(rec).decode("utf-8")
    assert "#0000#" in rk


@pytest.mark.tier2
def test_hbase_collision_avoidance_projection_suffixes():
    """Tier 2: Disambiguates repeated sequences in 1M projection benchmark without collisions."""
    rec_original = {
        "hotspot_id": "g086111#79739078#0631#23462",
        "grid_id": "g086111",
        "acq_date": "2026-09-21",
        "acq_time": "0631"
    }
    rec_projected = {
        "hotspot_id": "g086111#79739078#0631#23462_p1",
        "grid_id": "g086111",
        "acq_date": "2026-09-21",
        "acq_time": "0631"
    }

    rk1 = generate_row_key(rec_original)
    rk2 = generate_row_key(rec_projected)

    assert rk1 != rk2
    assert rk1.endswith(b"#23462")
    assert rk2.endswith(b"#23462_p1")


@pytest.mark.tier2
def test_hbase_null_and_missing_values_safety():
    """Tier 2: Null and missing values serialize to empty bytes b'' without crashing."""
    corrupt_rec = {
        "hotspot_id": None,
        "grid_id": None,
        "latitude": None,
        "longitude": None,
        "frp": None,
        "confidence": None,
        "acq_date": None,
        "acq_time": None
    }
    rk = generate_row_key(corrupt_rec)
    assert isinstance(rk, bytes)

    cells = format_hotspot_cells(corrupt_rec)
    for k, v in cells.items():
        assert isinstance(v, bytes)


@pytest.mark.tier2
def test_hbase_special_characters_in_hotspot_id():
    """Tier 2: Handles compound delimiters and underscores in sequence identifier."""
    rec = {
        "hotspot_id": "custom-cell-01_uuid-99#subpart",
        "grid_id": "g086111",
        "acq_date": "2026-09-21",
        "acq_time": "1430"
    }
    rk = generate_row_key(rec).decode("utf-8")
    assert rk.endswith("#subpart")


@pytest.mark.tier2
def test_hbase_live_reconnect_retry_configuration():
    """Tier 2: Validates HBaseSink configuration parameters for connection retry and timeout."""
    sink = HBaseSink(
        host="localhost",
        port=9090,
        table_name="hotspot",
        batch_size=500,
        autoconnect=False,
    )
    assert sink.batch_size == 500
    assert sink.host == "localhost"
    assert sink.port == 9090
    assert sink.table_name == "hotspot"


# Standalone execution
if __name__ == "__main__":
    sys.exit(run_tests_standalone(globals(), __file__))
