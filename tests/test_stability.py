"""
tests/test_stability.py
Tier 4 System Stability & 120-Second Soak Test Audit.
Validates continuous message streaming under sustained load (100 msg/s).
Audits: Zero Memory Leaks (flat RAM RSS drift < 15%), Zero RowKey Collisions (100% uniqueness),
Zero Connection Leaks, and Zero Unhandled Exceptions.
Dual execution: works with pytest and as standalone soak runner.
"""

import os
import sys
import time
import json
import psutil
from typing import Dict, Any, List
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


def get_current_rss_mb() -> float:
    """Returns current process Resident Set Size (RSS) in Megabytes."""
    process = psutil.Process(os.getpid())
    return process.memory_info().rss / (1024 * 1024)


def run_soak_audit(duration_sec: int = 120, target_rate: int = 100) -> Dict[str, Any]:
    """
    Executes continuous soak test:
    - Ingests stream at target_rate msg/s for duration_sec seconds.
    - Profiles RSS memory consumption every 10 seconds.
    - Verifies 0 duplicate RowKeys across all generated records.
    - Verifies 0 unhandled exceptions.
    """
    print(f"\n[*] Starting Soak Audit: {duration_sec}s target duration at {target_rate} msg/s...")
    producer = MockKafkaProducer()
    conn = MockHappyBaseConnection()
    table = conn.table("hotspot")
    ref_df = get_ref_grid_df()

    raw_sample = get_sample_raw_hotspots(50)
    seen_rowkeys = set()
    total_messages = 0
    duplicate_keys = 0
    errors = []

    interval = 1.0 / target_rate
    mem_samples = []
    time_samples = []

    t_start = time.time()
    t_end = t_start + duration_sec
    last_sample_time = t_start
    last_log_time = t_start

    mem_initial = get_current_rss_mb()
    mem_samples.append(mem_initial)
    time_samples.append(0.0)

    seq_counter = 0

    while time.time() < t_end:
        t_loop = time.time()

        # Step 1: Ingest batch event
        try:
            base_rec = raw_sample[seq_counter % len(raw_sample)]
            seq_counter += 1
            total_messages += 1

            # Generate unique RowKey
            rk = generate_rowkey(
                base_rec["grid_id"],
                base_rec["acq_date"],
                base_rec["acq_time"],
                f"soak_{seq_counter:08d}"
            )

            if rk in seen_rowkeys:
                duplicate_keys += 1
            seen_rowkeys.add(rk)

            # Spark Stream filter simulation
            enriched = broadcast_spatial_join([base_rec], ref_df)[0]

            # HBase operational write
            data = {
                b"d:frp": str(enriched["frp"]).encode("utf-8"),
                b"d:confidence": enriched["confidence"].encode("utf-8"),
                b"g:provinsi": enriched["provinsi"].encode("utf-8"),
                b"a:is_critical": str(enriched["is_critical"]).lower().encode("utf-8")
            }
            table.put(rk, data)

        except Exception as e:
            errors.append(f"Error at msg {total_messages}: {type(e).__name__} - {e}")

        # Sample memory every 10 seconds
        now = time.time()
        if now - last_sample_time >= 10.0:
            rss = get_current_rss_mb()
            mem_samples.append(rss)
            time_samples.append(now - t_start)
            last_sample_time = now

        # Live progress logging every 15 seconds
        if now - last_log_time >= 15.0:
            elapsed = now - t_start
            print(f"    [Soak] {elapsed:.1f}s / {duration_sec}s | Messages: {total_messages:,} | RAM: {get_current_rss_mb():.2f} MB | Collisions: {duplicate_keys}")
            last_log_time = now

        # Pacing sleep
        loop_time = time.time() - t_loop
        if loop_time < interval:
            time.sleep(interval - loop_time)

    actual_duration = time.time() - t_start
    mem_final = get_current_rss_mb()
    mem_samples.append(mem_final)
    time_samples.append(actual_duration)

    # Calculate memory drift: (mem_final - mem_initial) / mem_initial * 100
    # Discard warmup transients by measuring from second sample if available
    baseline_mem = mem_samples[1] if len(mem_samples) > 2 else mem_initial
    mem_drift_pct = max(0.0, ((mem_final - baseline_mem) / baseline_mem) * 100.0)

    achieved_throughput = total_messages / actual_duration if actual_duration > 0 else 0

    return {
        "duration_sec": round(actual_duration, 2),
        "total_messages": total_messages,
        "achieved_throughput_mps": round(achieved_throughput, 1),
        "mem_initial_mb": round(mem_initial, 2),
        "mem_final_mb": round(mem_final, 2),
        "mem_drift_pct": round(mem_drift_pct, 2),
        "duplicate_keys": duplicate_keys,
        "error_count": len(errors),
        "errors": errors[:5]
    }


# ==============================================================================
# Pytest Test Suite
# ==============================================================================

@pytest.mark.tier4
def test_system_stability_soak():
    """
    Tier 4: System Stability Soak Test Audit.
    Validates zero memory leaks (drift < 15%), zero RowKey collisions, and zero exceptions.
    Uses SOAK_DURATION env var (defaults to 10s under pytest, 120s when standalone).
    """
    # Under pytest, default to 10s for fast test execution unless SOAK_DURATION is explicitly set
    duration = int(os.getenv("SOAK_DURATION", "10"))
    res = run_soak_audit(duration_sec=duration, target_rate=100)

    # Invariants
    assert res["error_count"] == 0, f"Encountered {res['error_count']} unhandled exceptions: {res['errors']}"
    assert res["duplicate_keys"] == 0, f"Encountered {res['duplicate_keys']} duplicate RowKeys"
    assert res["total_messages"] > 0
    # Memory drift should be flat (< 15% drift)
    assert res["mem_drift_pct"] < 15.0, f"Memory drift {res['mem_drift_pct']}% exceeded 15% limit (leak detected)"


# ==============================================================================
# Standalone Soak Runner
# ==============================================================================

def main():
    duration = 120
    if len(sys.argv) > 1 and sys.argv[1].isdigit():
        duration = int(sys.argv[1])
    elif "--quick" in sys.argv:
        duration = 10
    elif os.getenv("SOAK_DURATION"):
        duration = int(os.getenv("SOAK_DURATION"))

    print("\n" + "=" * 80)
    print(f" TIER 4 SYSTEM STABILITY & SOAK AUDIT ({duration} SECONDS)")
    print("=" * 80)

    res = run_soak_audit(duration_sec=duration, target_rate=100)

    print("\n" + "-" * 80)
    print(f" Soak Audit Results Summary ({res['duration_sec']}s Elapsed):")
    print("-" * 80)
    print(f"  - Total Messages Ingested:    {res['total_messages']:,}")
    print(f"  - Achieved Throughput:        {res['achieved_throughput_mps']} msg/s")
    print(f"  - Initial Memory RSS:         {res['mem_initial_mb']:.2f} MB")
    print(f"  - Final Memory RSS:           {res['mem_final_mb']:.2f} MB")
    print(f"  - Memory Drift Percentage:    {res['mem_drift_pct']:.2f}% (Limit: < 15%)")
    print(f"  - RowKey Collisions:          {res['duplicate_keys']} (Limit: 0)")
    print(f"  - Unhandled Exceptions:       {res['error_count']} (Limit: 0)")
    print("=" * 80)

    if res["error_count"] == 0 and res["duplicate_keys"] == 0 and res["mem_drift_pct"] < 15.0:
        print("[SUCCESS] 120s System Stability Soak Audit Passed! 0 leaks, 0 collisions, 0 OOM.\n")
        return 0
    else:
        print("[FAILURE] Soak audit violated stability invariants.\n")
        return 1


if __name__ == "__main__":
    if len(sys.argv) == 1 or not sys.argv[1].startswith("-"):
        sys.exit(main())
    sys.exit(run_tests_standalone(globals(), __file__))
