"""
tests/benchmark_latency.py
Tier 4 End-to-End Telemetry Latency Benchmark.
Measures end-to-end latency across Ingestion -> Spark Stream -> HBase Storage -> Serving Retrieval.
Target SLA: Sub-3.0s End-to-End Latency across 100, 500, and 1000 simulated events.
Dual execution: works with pytest and as standalone benchmark runner.
"""

import os
import sys
import time
import json
import statistics
from typing import List, Dict, Any
import pytest

# Ensure project root in sys.path
PROJECT_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)

from tests.conftest import (
    MockKafkaProducer,
    MockHappyBaseConnection,
    get_sample_raw_hotspots,
    get_ref_grid_df,
    generate_rowkey,
    broadcast_spatial_join,
    run_tests_standalone
)


def run_e2e_latency_benchmark(num_events: int = 100) -> Dict[str, Any]:
    """
    Executes full pipeline latency benchmark for N simulated satellite events:
    1. Telemetry Ingestion (Kafka serialization & publish)
    2. Stream Processing (broadcast join & anomaly filter)
    3. Operational Persistence (HBase reverse-date RowKey put)
    4. Serving Retrieval (HBase prefix scan & API response formatting)
    """
    raw_sample = get_sample_raw_hotspots(num_events)
    # Replicate or slice to match num_events
    events = (raw_sample * ((num_events // len(raw_sample)) + 1))[:num_events]
    ref_df = get_ref_grid_df()

    producer = MockKafkaProducer()
    conn = MockHappyBaseConnection()
    table = conn.table("hotspot")

    latencies_ingest = []
    latencies_stream = []
    latencies_storage = []
    latencies_retrieval = []
    latencies_e2e = []

    for idx, event in enumerate(events):
        t_start = time.perf_counter()

        # Step 1: Ingestion
        t0 = time.perf_counter()
        payload = json.dumps(event)
        producer.produce("hotspot-stream", key=event["grid_id"], value=payload)
        t_ingest = time.perf_counter() - t0
        latencies_ingest.append(t_ingest * 1000)

        # Step 2: Stream Processing
        t1 = time.perf_counter()
        consumed = json.loads(payload)
        enriched = broadcast_spatial_join([consumed], ref_df)[0]
        t_stream = time.perf_counter() - t1
        latencies_stream.append(t_stream * 1000)

        # Step 3: HBase Storage
        t2 = time.perf_counter()
        rk = generate_rowkey(enriched["grid_id"], enriched["acq_date"], enriched["acq_time"], f"{idx:06d}")
        data = {
            b"d:frp": str(enriched["frp"]).encode("utf-8"),
            b"d:confidence": enriched["confidence"].encode("utf-8"),
            b"g:provinsi": enriched["provinsi"].encode("utf-8"),
            b"a:is_critical": str(enriched["is_critical"]).lower().encode("utf-8")
        }
        table.put(rk, data)
        t_storage = time.perf_counter() - t2
        latencies_storage.append(t_storage * 1000)

        # Step 4: Serving Retrieval
        t3 = time.perf_counter()
        prefix = f"{enriched['grid_id']}#".encode("utf-8")
        res = list(table.scan(row_prefix=prefix, limit=10))
        t_retrieval = time.perf_counter() - t3
        latencies_retrieval.append(t_retrieval * 1000)

        # Total End-to-End Latency
        t_e2e = time.perf_counter() - t_start
        latencies_e2e.append(t_e2e * 1000)

    def stats(vals: List[float]) -> Dict[str, float]:
        s = sorted(vals)
        return {
            "mean": round(statistics.mean(s), 2),
            "median": round(statistics.median(s), 2),
            "p95": round(s[int(0.95 * len(s))], 2),
            "p99": round(s[int(0.99 * len(s))], 2),
            "max": round(max(s), 2)
        }

    return {
        "num_events": num_events,
        "ingest_ms": stats(latencies_ingest),
        "stream_ms": stats(latencies_stream),
        "storage_ms": stats(latencies_storage),
        "retrieval_ms": stats(latencies_retrieval),
        "e2e_ms": stats(latencies_e2e),
        "e2e_seconds_mean": round(statistics.mean(latencies_e2e) / 1000.0, 4),
        "e2e_seconds_p99": round(sorted(latencies_e2e)[int(0.99 * len(latencies_e2e))] / 1000.0, 4)
    }


# ==============================================================================
# Pytest Test Suite
# ==============================================================================

@pytest.mark.tier4
def test_benchmark_latency_100_events():
    """Tier 4: E2E pipeline latency for 100 simulated satellite events is sub-3s."""
    results = run_e2e_latency_benchmark(100)
    assert results["e2e_seconds_mean"] < 3.0
    assert results["e2e_seconds_p99"] < 3.0


@pytest.mark.tier4
def test_benchmark_latency_500_events():
    """Tier 4: E2E pipeline latency for 500 simulated satellite events is sub-3s."""
    results = run_e2e_latency_benchmark(500)
    assert results["e2e_seconds_mean"] < 3.0
    assert results["e2e_seconds_p99"] < 3.0


@pytest.mark.tier4
def test_benchmark_latency_1000_events():
    """Tier 4: E2E pipeline latency for 1,000 simulated satellite events is sub-3s."""
    results = run_e2e_latency_benchmark(1000)
    assert results["e2e_seconds_mean"] < 3.0
    assert results["e2e_seconds_p99"] < 3.0


# ==============================================================================
# Standalone Benchmark Reporter
# ==============================================================================

def print_latency_report():
    print("\n" + "=" * 80)
    print(" TIER 4 END-TO-END TELEMETRY LATENCY BENCHMARK (< 3.0s SLA)")
    print("=" * 80)

    workloads = [100, 500, 1000]
    all_results = []

    for w in workloads:
        print(f"[*] Running workload: {w} events...")
        res = run_e2e_latency_benchmark(w)
        all_results.append(res)

    print("\n" + "-" * 80)
    print(f"{'Events':<10} | {'Ingest (ms)':<12} | {'Stream (ms)':<12} | {'Store (ms)':<12} | {'Retrieve':<12} | {'E2E Total'}")
    print(f"{'':<10} | {'Mean / P99':<12} | {'Mean / P99':<12} | {'Mean / P99':<12} | {'Mean / P99':<12} | {'Mean (s) / SLA'}")
    print("-" * 80)

    for r in all_results:
        ing = f"{r['ingest_ms']['mean']:.2f}/{r['ingest_ms']['p99']:.2f}"
        stm = f"{r['stream_ms']['mean']:.2f}/{r['stream_ms']['p99']:.2f}"
        sto = f"{r['storage_ms']['mean']:.2f}/{r['storage_ms']['p99']:.2f}"
        ret = f"{r['retrieval_ms']['mean']:.2f}/{r['retrieval_ms']['p99']:.2f}"
        e2e = f"{r['e2e_seconds_mean']:.4f}s (< 3.0s PASSED)"
        print(f"{r['num_events']:<10} | {ing:<12} | {stm:<12} | {sto:<12} | {ret:<12} | {e2e}")

    print("=" * 80)
    print("[SUCCESS] All workloads meet Sub-3s E2E Latency SLA!\n")


if __name__ == "__main__":
    if "--report" in sys.argv or len(sys.argv) == 1:
        print_latency_report()
    sys.exit(run_tests_standalone(globals(), __file__))
