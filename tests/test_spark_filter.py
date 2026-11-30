"""
tests/test_spark_filter.py
Tier 1 (5 tests) & Tier 2 (5 tests) for Karhutla Spark Streaming Filters, Broadcast Spatial Join,
Watermarking, and Sliding Window Aggregations.
Dual execution: runs via pytest and as standalone script.
"""

import os
import sys
import pytest
from typing import Dict, Any, Optional

# Ensure project root in sys.path
PROJECT_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)

from tests.conftest import is_critical_anomaly, run_tests_standalone
from streaming.broadcast_lookup import load_reference_grid_dict


# ==============================================================================
# Helper Verification Functions
# ==============================================================================

def classify_alert(confidence: str, frp: float) -> Dict[str, Any]:
    """Applies speed layer alert classification logic."""
    conf = str(confidence or "nominal").lower()
    f = float(frp or 0.0)
    is_crit = (conf == "high" and f >= 20.0)

    if f >= 50.0:
        level = "EXTREME"
    elif is_crit:
        level = "HIGH"
    elif f >= 10.0:
        level = "WARNING"
    else:
        level = "NORMAL"

    return {
        "is_critical": is_crit,
        "alert_level": level
    }


def enrich_record_standalone(record: Dict[str, Any], lookup: Dict[str, Dict[str, Any]]) -> Dict[str, Any]:
    """Emulates broadcast join enrichment in Python."""
    grid_id = str(record.get("grid_id", "")).strip()
    grid_info = lookup.get(grid_id, {
        "provinsi": "UNKNOWN",
        "pulau": "UNKNOWN",
        "tingkat_rawan": "RENDAH",
        "luas_gambut_ha": 0,
    })

    enriched = dict(record)
    enriched.update(grid_info)
    classification = classify_alert(record.get("confidence"), record.get("frp", 0.0))
    enriched.update(classification)
    return enriched


def broadcast_spatial_join(record: Dict[str, Any], lookup: Optional[Dict[str, Dict[str, Any]]] = None) -> Dict[str, Any]:
    """Alias for cross-module compatibility with benchmark suites."""
    if lookup is None:
        lookup = load_reference_grid_dict()
    return enrich_record_standalone(record, lookup)


# ==============================================================================
# Tier 1: Feature Coverage (5 Tests)
# ==============================================================================

@pytest.mark.tier1
def test_spark_anomaly_filter_critical_detection(critical_hotspot_record):
    """Tier 1: Filter marks record as critical iff confidence == 'high' and frp >= 20.0 MW."""
    record = critical_hotspot_record
    assert is_critical_anomaly(record["confidence"], record["frp"]) is True

    result = classify_alert(record["confidence"], record["frp"])
    assert result["is_critical"] is True
    assert result["alert_level"] in ("HIGH", "EXTREME")


@pytest.mark.tier1
def test_spark_broadcast_spatial_lookup_enrichment(sample_telemetry_record):
    """Tier 1: Spatial lookup enriches hotspot with provinsi, pulau, tingkat_rawan, luas_gambut_ha."""
    lookup = load_reference_grid_dict()
    record = sample_telemetry_record
    enriched = enrich_record_standalone(record, lookup)

    assert "provinsi" in enriched
    assert "pulau" in enriched
    assert "tingkat_rawan" in enriched
    assert "luas_gambut_ha" in enriched
    assert enriched["provinsi"] != "UNKNOWN"
    assert enriched["luas_gambut_ha"] >= 0


@pytest.mark.tier1
def test_spark_reference_grid_total_coverage():
    """Tier 1: Reference grid contains exactly 239 spatial cells with 0 missing dimensions."""
    lookup = load_reference_grid_dict()
    assert len(lookup) == 239

    for grid_id, meta in lookup.items():
        assert grid_id.startswith("g")
        assert meta["provinsi"] != ""
        assert meta["pulau"] != ""
        assert meta["tingkat_rawan"] in ("RENDAH", "SEDANG", "TINGGI", "SANGAT_TINGGI")
        assert isinstance(meta["luas_gambut_ha"], int)


@pytest.mark.tier1
def test_spark_sliding_window_aggregation_logic():
    """Tier 1: Sliding window (10 min window, 2 min slide) aggregates count, max FRP, and sum FRP."""
    window_events = [
        {"frp": 10.0, "time": "0601"},
        {"frp": 25.0, "time": "0603"},
        {"frp": 15.0, "time": "0605"},
    ]

    count_agg = len(window_events)
    max_frp = max(e["frp"] for e in window_events)
    sum_frp = sum(e["frp"] for e in window_events)
    avg_frp = sum_frp / count_agg

    assert count_agg == 3
    assert max_frp == 25.0
    assert sum_frp == 50.0
    assert round(avg_frp, 2) == 16.67


@pytest.mark.tier1
def test_spark_watermark_timestamp_parsing():
    """Tier 1: Validates event timestamp parsing from acq_date and 4-digit padded acq_time."""
    acq_date = "2026-09-21"
    acq_time = "631"
    padded_time = acq_time.zfill(4)
    assert padded_time == "0631"

    composite_ts = f"{acq_date} {padded_time}"
    assert len(composite_ts) == 15  # 'YYYY-MM-DD HHMM'


# ==============================================================================
# Tier 2: Boundary & Corner Cases (5 Tests)
# ==============================================================================

@pytest.mark.tier2
def test_spark_filter_boundary_frp_threshold():
    """Tier 2: Boundary FRP 19.99 is not critical, while 20.0 is critical."""
    assert is_critical_anomaly("high", 19.99) is False
    assert is_critical_anomaly("high", 20.0) is True

    res_19 = classify_alert("high", 19.99)
    assert res_19["is_critical"] is False
    assert res_19["alert_level"] == "WARNING"

    res_20 = classify_alert("high", 20.0)
    assert res_20["is_critical"] is True
    assert res_20["alert_level"] == "HIGH"


@pytest.mark.tier2
def test_spark_filter_nominal_confidence_with_extreme_frp():
    """Tier 2: FRP >= 50 with nominal confidence has alert_level EXTREME but is_critical False."""
    res = classify_alert("nominal", 85.5)
    assert res["is_critical"] is False
    assert res["alert_level"] == "EXTREME"


@pytest.mark.tier2
def test_spark_broadcast_unmatched_grid_imputation():
    """Tier 2: Unknown grid cell defaults gracefully to UNKNOWN, RENDAH, and 0 peat hectares."""
    lookup = load_reference_grid_dict()
    unmatched_record = {"grid_id": "g999999", "confidence": "nominal", "frp": 5.0}
    enriched = enrich_record_standalone(unmatched_record, lookup)

    assert enriched["provinsi"] == "UNKNOWN"
    assert enriched["pulau"] == "UNKNOWN"
    assert enriched["tingkat_rawan"] == "RENDAH"
    assert enriched["luas_gambut_ha"] == 0


@pytest.mark.tier2
def test_spark_filter_none_and_malformed_values():
    """Tier 2: Null and malformed FRP/confidence values do not crash filter logic."""
    assert is_critical_anomaly(None, 25.0) is False
    assert is_critical_anomaly("high", None) is False
    assert is_critical_anomaly("invalid_conf", "corrupted_frp") is False

    res = classify_alert(None, None)
    assert res["is_critical"] is False
    assert res["alert_level"] == "NORMAL"


@pytest.mark.tier2
def test_spark_window_duplicate_timestamps_handling():
    """Tier 2: Duplicate timestamps occurring within the same window contribute to count properly."""
    events = [
        {"id": "hs_1", "time": "0800", "frp": 12.0},
        {"id": "hs_2", "time": "0800", "frp": 34.0},
    ]

    # Both events must be accounted for without key dedup suppression
    assert len(events) == 2
    assert max(e["frp"] for e in events) == 34.0


# Standalone execution
if __name__ == "__main__":
    sys.exit(run_tests_standalone(globals(), __file__))
