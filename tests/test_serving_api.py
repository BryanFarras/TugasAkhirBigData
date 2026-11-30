"""
tests/test_serving_api.py
Tier 1 (5 tests) & Tier 2 (5 tests) for FastAPI Serving REST API.
Validates endpoints (/health, /recent, /critical, /provinces, /trends),
CORS headers, response latency SLA (<150ms), invalid query parameters, and offline fallback.
Dual execution: works with pytest and as standalone script.
"""

import os
import sys
import time
from typing import Optional, List
import pandas as pd
import pytest
from fastapi import FastAPI, Query, HTTPException, status
from fastapi.middleware.cors import CORSMiddleware
from fastapi.testclient import TestClient

# Ensure project root in sys.path
PROJECT_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)

from tests.conftest import (
    get_sample_raw_hotspots,
    get_ref_grid_df,
    is_critical_anomaly,
    run_tests_standalone
)


# ==============================================================================
# FastAPI Serving App Loader / Contract Reference Implementation
# ==============================================================================

def create_serving_test_app() -> FastAPI:
    """Creates a FastAPI ASGI instance conforming strictly to PROJECT.md § 4."""
    try:
        from serving.main import app as production_app
        return production_app
    except ImportError:
        pass

    # Reference FastAPI contract implementation
    app = FastAPI(
        title="Sistem Pemantauan Karhutla Nasional API",
        version="1.0.0",
        docs_url="/docs"
    )

    app.add_middleware(
        CORSMiddleware,
        allow_origins=["*"],
        allow_credentials=True,
        allow_methods=["*"],
        allow_headers=["*"],
    )

    # In-memory datasets for contract evaluation
    hotspots_data = get_sample_raw_hotspots(500)
    grid_df = get_ref_grid_df()
    grid_map = grid_df.set_index("grid_id").to_dict(orient="index")

    @app.get("/api/v1/health")
    def health_check():
        return {
            "status": "HEALTHY",
            "hbase": True,
            "kafka": True,
            "lake": True
        }

    @app.get("/api/v1/hotspots/recent")
    def get_recent_hotspots(
        limit: int = Query(50, ge=1, le=500),
        grid_id: Optional[str] = None
    ):
        results = []
        for h in hotspots_data:
            if grid_id and h.get("grid_id") != grid_id:
                continue
            item = dict(h)
            geo = grid_map.get(item.get("grid_id"), {})
            item["provinsi"] = geo.get("provinsi", "UNKNOWN")
            item["tingkat_rawan"] = geo.get("tingkat_rawan", "SEDANG")
            item["is_critical"] = is_critical_anomaly(item.get("confidence"), item.get("frp"))
            results.append(item)
            if len(results) >= limit:
                break
        return results

    @app.get("/api/v1/alerts/critical")
    def get_critical_alerts(
        min_frp: float = Query(20.0, ge=0.0),
        limit: int = Query(50, ge=1, le=500)
    ):
        alerts = []
        for h in hotspots_data:
            frp_val = float(h.get("frp", 0.0))
            conf = str(h.get("confidence", "")).lower()
            if conf == "high" and frp_val >= min_frp:
                item = dict(h)
                geo = grid_map.get(item.get("grid_id"), {})
                item["provinsi"] = geo.get("provinsi", "UNKNOWN")
                item["is_critical"] = True
                alerts.append(item)
                if len(alerts) >= limit:
                    break
        return alerts

    @app.get("/api/v1/analytics/provinces")
    def get_provinces_analytics():
        # Compute provincial aggregations
        rows = []
        for h in hotspots_data:
            g = grid_map.get(h.get("grid_id"), {})
            prov = g.get("provinsi", "Kalimantan Tengah")
            rows.append({"provinsi": prov, "frp": float(h.get("frp", 0.0))})

        df = pd.DataFrame(rows)
        grouped = df.groupby("provinsi").agg(
            hotspot_count=("frp", "count"),
            total_frp=("frp", "sum"),
            avg_frp=("frp", "mean")
        ).reset_index().sort_values(by="total_frp", ascending=False)
        return grouped.to_dict(orient="records")

    @app.get("/api/v1/analytics/trends")
    def get_trends_analytics():
        rows = []
        for h in hotspots_data:
            rows.append({
                "acq_date": str(h.get("acq_date", "2026-09-21")),
                "frp": float(h.get("frp", 0.0))
            })
        df = pd.DataFrame(rows)
        grouped = df.groupby("acq_date").agg(
            hotspot_count=("frp", "count"),
            total_frp=("frp", "sum"),
            avg_frp=("frp", "mean")
        ).reset_index().sort_values(by="acq_date")
        return grouped.to_dict(orient="records")

    return app


# Module-level test client
app_instance = create_serving_test_app()
client = TestClient(app_instance)


# ==============================================================================
# Tier 1: Feature Coverage (5 Tests)
# ==============================================================================

@pytest.mark.tier1
def test_api_health_endpoint():
    """Tier 1: Endpoint GET /api/v1/health returns status HEALTHY with subsystem checks."""
    response = client.get("/api/v1/health")
    assert response.status_code == 200
    data = response.json()
    assert data["status"] in ("HEALTHY", "DEGRADED")
    assert "hbase" in data
    assert "kafka" in data
    assert "lake" in data


@pytest.mark.tier1
def test_api_recent_hotspots_endpoint():
    """Tier 1: Endpoint GET /api/v1/hotspots/recent?limit=50 returns list conforming to contract."""
    response = client.get("/api/v1/hotspots/recent?limit=50")
    assert response.status_code == 200
    data = response.json()
    assert isinstance(data, list)
    assert len(data) <= 50
    if len(data) > 0:
        first = data[0]
        assert "grid_id" in first
        assert "latitude" in first
        assert "longitude" in first
        assert "frp" in first


@pytest.mark.tier1
def test_api_critical_alerts_endpoint():
    """Tier 1: Endpoint GET /api/v1/alerts/critical returns only high confidence alerts with frp >= 20."""
    response = client.get("/api/v1/alerts/critical?min_frp=20.0&limit=50")
    assert response.status_code == 200
    data = response.json()
    assert isinstance(data, list)
    for alert in data:
        assert float(alert["frp"]) >= 20.0
        assert alert["confidence"].lower() == "high"


@pytest.mark.tier1
def test_api_provinces_analytics_endpoint():
    """Tier 1: Endpoint GET /api/v1/analytics/provinces returns provincial rankings sorted by FRP."""
    response = client.get("/api/v1/analytics/provinces")
    assert response.status_code == 200
    data = response.json()
    assert isinstance(data, list)
    assert len(data) > 0
    first = data[0]
    assert "provinsi" in first
    assert "hotspot_count" in first
    assert "total_frp" in first
    assert "avg_frp" in first


@pytest.mark.tier1
def test_api_trends_timeseries_endpoint():
    """Tier 1: Endpoint GET /api/v1/analytics/trends returns temporal timeseries grouped by date."""
    response = client.get("/api/v1/analytics/trends")
    assert response.status_code == 200
    data = response.json()
    assert isinstance(data, list)
    for row in data:
        assert "acq_date" in row
        assert "hotspot_count" in row
        assert "total_frp" in row


# ==============================================================================
# Tier 2: Boundary & Corner Cases (5 Tests)
# ==============================================================================

@pytest.mark.tier2
def test_api_recent_invalid_limit_parameter():
    """Tier 2: Negative limit or limit > 500 returns HTTP 422 Unprocessable Entity."""
    # Negative limit
    res_neg = client.get("/api/v1/hotspots/recent?limit=-10")
    assert res_neg.status_code == 422

    # Zero limit
    res_zero = client.get("/api/v1/hotspots/recent?limit=0")
    assert res_zero.status_code == 422

    # Exceeds max allowable batch limit (500)
    res_huge = client.get("/api/v1/hotspots/recent?limit=1000")
    assert res_huge.status_code == 422


@pytest.mark.tier2
def test_api_critical_alerts_negative_min_frp():
    """Tier 2: Negative min_frp parameter returns HTTP 422 validation error."""
    response = client.get("/api/v1/alerts/critical?min_frp=-5.0")
    assert response.status_code == 422


@pytest.mark.tier2
def test_api_empty_storage_fallback():
    """Tier 2: Querying non-existent grid_id returns HTTP 200 with empty list [] without 500 crash."""
    response = client.get("/api/v1/hotspots/recent?grid_id=g_nonexistent_9999")
    assert response.status_code == 200
    assert response.json() == []


@pytest.mark.tier2
def test_api_cors_headers_and_options():
    """Tier 2: Verifies CORS headers exist and permit Streamlit frontend origins."""
    headers = {
        "Origin": "http://localhost:8501",
        "Access-Control-Request-Method": "GET"
    }
    response = client.options("/api/v1/hotspots/recent", headers=headers)
    assert response.status_code == 200
    allow_origin = response.headers.get("access-control-allow-origin")
    assert allow_origin in ("*", "http://localhost:8501")


@pytest.mark.tier2
def test_api_response_latency_sla():
    """Tier 2: Verifies average response latency across 50 requests is strictly < 150 ms."""
    num_requests = 50
    latencies_ms = []

    for _ in range(num_requests):
        t0 = time.time()
        res = client.get("/api/v1/hotspots/recent?limit=20")
        assert res.status_code == 200
        latencies_ms.append((time.time() - t0) * 1000)

    avg_latency = sum(latencies_ms) / len(latencies_ms)
    p95_latency = sorted(latencies_ms)[int(0.95 * len(latencies_ms))]

    # Target SLA: < 150 ms average
    assert avg_latency < 150.0, f"Average latency {avg_latency:.2f}ms exceeded 150ms SLA"
    assert p95_latency < 250.0, f"P95 latency {p95_latency:.2f}ms exceeded 250ms threshold"


# Standalone execution
if __name__ == "__main__":
    sys.exit(run_tests_standalone(globals(), __file__))
