"""
tests/conftest.py
High-Fidelity In-Memory Emulators, Shared Fixtures, Port Probes, and Dual-Mode Helpers.
Supports both isolated in-memory test execution and live container services (Kafka, HBase, Hive).
"""

import os
import sys
import json
import time
import socket
import inspect
from typing import Dict, Any, List, Tuple, Generator, Optional
import pandas as pd
import pytest

# Ensure project root is in sys.path
PROJECT_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)

# Flag for live container integration testing
USE_LIVE_SERVICES = os.getenv("TEST_USE_LIVE_SERVICES", "0").lower() in ("1", "true", "yes")


def is_port_open(host: str, port: int, timeout: float = 0.5) -> bool:
    """Probes if a TCP port is actively listening."""
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True
    except (socket.timeout, ConnectionRefusedError, OSError):
        return False


# ==============================================================================
# Reference Algorithms & Formulas (Contract Invariants)
# ==============================================================================

def generate_rowkey(grid_id: str, acq_date: str, acq_time: str, hotspot_id: str) -> str:
    """
    Synthesizes reverse-chronological HBase RowKey:
    {grid_id}#{99999999-YYYYMMDD}#{acq_time}#{hotspot_id}
    """
    clean_date = acq_date.replace("-", "").strip()
    rev_date = 99999999 - int(clean_date)
    # Ensure acq_time is 4 digits
    time_str = str(acq_time).strip().zfill(4)
    # Extract sequence or unique suffix from hotspot_id if already composite
    seq = hotspot_id.split("#")[-1] if "#" in hotspot_id else hotspot_id
    return f"{grid_id}#{rev_date}#{time_str}#{seq}"


def is_critical_anomaly(confidence: str, frp: float) -> bool:
    """
    Real-time anomaly filter invariant:
    Hotspot is critical iff confidence == 'high' and frp >= 20.0 MW
    """
    if confidence is None or frp is None:
        return False
    try:
        f = float(frp)
        return str(confidence).lower() == "high" and f >= 20.0
    except (ValueError, TypeError):
        return False


def calculate_cri(count: float, peak_frp: float, peat_ha: float, min_max: Optional[Dict[str, Tuple[float, float]]] = None) -> float:
    """
    Calculates Composite Risk Index (CRI) in range [0.0, 100.0]:
    CRI = 100 * (0.35 * Norm(Count) + 0.35 * Norm(PeakFRP) + 0.30 * Norm(PeatHa))
    """
    if min_max is None:
        # Exact empirical min-max across all 239 cells from viirs_hotspot_100k.csv
        min_max = {
            "count": (1.0, 9250.0),
            "frp": (0.17, 366.04),
            "peat": (0.0, 96000.0)
        }

    c_min, c_max = min_max.get("count", (0.0, 1.0))
    f_min, f_max = min_max.get("frp", (0.0, 1.0))
    p_min, p_max = min_max.get("peat", (0.0, 1.0))

    norm_c = 0.0 if c_max == c_min else max(0.0, min(1.0, (count - c_min) / (c_max - c_min)))
    norm_f = 0.0 if f_max == f_min else max(0.0, min(1.0, (peak_frp - f_min) / (f_max - f_min)))
    norm_p = 0.0 if p_max == p_min else max(0.0, min(1.0, (peat_ha - p_min) / (p_max - p_min)))

    cri = 100.0 * (0.35 * norm_c + 0.35 * norm_f + 0.30 * norm_p)
    return round(cri, 2)


def allocate_resources(cri: float, peak_frp: float, count: int, peat_ha: float) -> Dict[str, Any]:
    """
    Tactical resource allocation model:
    - CRI >= 75: DARURAT (Red Alert) -> Helicopters min(5, max(2, floor(frp/50))), Brigades min(10, max(1, ceil(count/10) + floor(peat/20000)))
    - 50 <= CRI < 75: WASPADA (Yellow Alert) -> 1 Heli, max(1, ceil(count/20)) Brigades
    - CRI < 50: AMAN / MONITORING (Green) -> 0 Helis, 0-1 Brigades
    """
    if cri >= 75.0:
        level = "DARURAT"
        helis = min(5, max(2, int(peak_frp // 50.0)))
        import math
        brigades = min(10, max(1, math.ceil(count / 10.0) + int(peat_ha // 20000.0)))
    elif cri >= 50.0:
        level = "WASPADA"
        helis = 1
        import math
        brigades = min(5, max(1, math.ceil(count / 20.0)))
    else:
        level = "AMAN"
        helis = 0
        brigades = 1 if count > 0 else 0

    return {
        "level": level,
        "cri": cri,
        "water_bombing_helis": helis,
        "manggala_agni_brigades": brigades
    }


def broadcast_spatial_join(hotspots: list, ref_df: Any = None) -> list:
    """Enriches list of hotspot dicts with spatial metadata and anomaly flags."""
    if ref_df is None:
        ref_df = get_ref_grid_df()

    if isinstance(ref_df, pd.DataFrame):
        grid_map = ref_df.set_index("grid_id").to_dict(orient="index")
    elif isinstance(ref_df, dict):
        grid_map = ref_df
    else:
        grid_map = {}

    enriched = []
    for h in hotspots:
        rec = dict(h)
        gid = str(rec.get("grid_id", "")).strip()
        geo = grid_map.get(gid, {})
        rec["provinsi"] = geo.get("provinsi", "UNKNOWN")
        rec["pulau"] = geo.get("pulau", "UNKNOWN")
        rec["tingkat_rawan"] = geo.get("tingkat_rawan", "SEDANG")
        rec["luas_gambut_ha"] = geo.get("luas_gambut_ha", 0)

        is_crit = is_critical_anomaly(rec.get("confidence"), rec.get("frp"))
        rec["is_critical"] = is_crit
        frp_val = float(rec.get("frp", 0.0) or 0.0)
        if frp_val >= 50.0:
            rec["alert_level"] = "EXTREME"
        elif is_crit:
            rec["alert_level"] = "HIGH"
        elif frp_val >= 10.0:
            rec["alert_level"] = "WARNING"
        else:
            rec["alert_level"] = "NORMAL"

        enriched.append(rec)
    return enriched



# ==============================================================================
# 1. High-Fidelity In-Memory Mock Kafka Producer
# ==============================================================================

class MockKafkaProducer:
    """In-memory Kafka Producer emulator capturing topics, keys, values, and callbacks."""
    def __init__(self, config: Optional[Dict[str, Any]] = None):
        self.config = config or {}
        self.messages_sent: List[Dict[str, Any]] = []
        self.fail_mode = False
        self.flush_called = False

    def produce(self, topic: str, key: Any = None, value: Any = None, callback: Any = None):
        if self.fail_mode:
            raise ConnectionError("Simulated Kafka Broker Unreachable: Connection refused on port 9092")

        if isinstance(key, (bytes, bytearray)):
            clean_key = key.decode("utf-8")
        else:
            clean_key = str(key) if key is not None else None

        if isinstance(value, (bytes, bytearray)):
            decoded_val = json.loads(value.decode("utf-8"))
        elif isinstance(value, str):
            decoded_val = json.loads(value)
        elif isinstance(value, dict):
            decoded_val = value
        else:
            raise TypeError(f"Unsupported payload type: {type(value)}")

        record = {
            "topic": topic,
            "key": clean_key,
            "value": decoded_val,
            "timestamp": time.time(),
            "offset": len(self.messages_sent)
        }
        self.messages_sent.append(record)

        if callback:
            class MockMessage:
                def __init__(self, t, p, o, k):
                    self._t = t
                    self._p = p
                    self._o = o
                    self._k = k
                def topic(self): return self._t
                def partition(self): return self._p
                def offset(self): return self._o
                def key(self): return self._k

            msg = MockMessage(topic, hash(clean_key) % 3 if clean_key else 0, record["offset"], clean_key)
            callback(None, msg)

    def poll(self, timeout: float = 0.0) -> int:
        return 0

    def flush(self, timeout: Optional[float] = None) -> int:
        self.flush_called = True
        return 0


# ==============================================================================
# 2. High-Fidelity Mock HappyBase (HBase Thrift RPC) Emulation
# ==============================================================================

class MockHBaseTable:
    """In-memory HBase Table simulating column families and lexicographical scan."""
    def __init__(self, name: str, families: Dict[str, Any]):
        self.name = name
        self.families = families
        # Storage: rows[bytes_rowkey] = {bytes_col: bytes_val}
        self.rows: Dict[bytes, Dict[bytes, bytes]] = {}

    def put(self, rowkey: Any, data: Dict[Any, Any]):
        rk = rowkey.encode("utf-8") if isinstance(rowkey, str) else bytes(rowkey)
        encoded_data = {}
        for col, val in data.items():
            k = col.encode("utf-8") if isinstance(col, str) else bytes(col)
            v = str(val).encode("utf-8") if not isinstance(val, (bytes, bytearray)) else bytes(val)
            encoded_data[k] = v

        if rk not in self.rows:
            self.rows[rk] = {}
        self.rows[rk].update(encoded_data)

    def row(self, rowkey: Any) -> Dict[bytes, bytes]:
        rk = rowkey.encode("utf-8") if isinstance(rowkey, str) else bytes(rowkey)
        return self.rows.get(rk, {})

    def rows_dict(self) -> Dict[bytes, Dict[bytes, bytes]]:
        return self.rows

    def scan(self, row_prefix: Optional[Any] = None, limit: Optional[int] = None) -> Generator[Tuple[bytes, Dict[bytes, bytes]], None, None]:
        """Lexicographically sorted scan matching HBase native byte ordering."""
        prefix_bytes = None
        if row_prefix is not None:
            prefix_bytes = row_prefix.encode("utf-8") if isinstance(row_prefix, str) else bytes(row_prefix)

        sorted_keys = sorted(self.rows.keys())
        count = 0
        for k in sorted_keys:
            if prefix_bytes and not k.startswith(prefix_bytes):
                continue
            yield k, self.rows[k]
            count += 1
            if limit and count >= limit:
                break

    def delete(self, rowkey: Any):
        rk = rowkey.encode("utf-8") if isinstance(rowkey, str) else bytes(rowkey)
        if rk in self.rows:
            del self.rows[rk]


class MockHappyBaseConnection:
    """In-memory HappyBase connection emulator."""
    def __init__(self, host: str = "localhost", port: int = 9090, timeout: Optional[int] = None):
        self.host = host
        self.port = port
        self.timeout = timeout
        self.is_open = True
        self.tables_dict: Dict[str, MockHBaseTable] = {}
        # Pre-create default 'hotspot' table with column families d, g, a
        self.create_table("hotspot", {"d": {}, "g": {}, "a": {}})

    def tables(self) -> List[bytes]:
        if not self.is_open:
            raise ConnectionError("HappyBase Thrift connection is closed.")
        return [t.encode("utf-8") for t in self.tables_dict.keys()]

    def create_table(self, name: str, families: Dict[str, Any]):
        if not self.is_open:
            raise ConnectionError("HappyBase Thrift connection is closed.")
        self.tables_dict[name] = MockHBaseTable(name, families)

    def table(self, name: str) -> MockHBaseTable:
        if not self.is_open:
            raise ConnectionError("HappyBase Thrift connection is closed.")
        if name not in self.tables_dict:
            self.create_table(name, {"d": {}, "g": {}, "a": {}})
        return self.tables_dict[name]

    def open(self):
        self.is_open = True

    def close(self):
        self.is_open = False


# ==============================================================================
# 3. Raw Data Factories (Callable directly or by fixtures)
# ==============================================================================

def get_ref_grid_df() -> pd.DataFrame:
    """Loads 239 spatial grid cells from data/ref_grid_provinsi.csv."""
    path = os.path.join(PROJECT_ROOT, "data", "ref_grid_provinsi.csv")
    if os.path.exists(path):
        return pd.read_csv(path)
    return pd.DataFrame([
        {"grid_id": "g086111", "provinsi": "Kalimantan Tengah", "pulau": "Kalimantan", "tingkat_rawan": "SANGAT_TINGGI", "luas_gambut_ha": 96000},
        {"grid_id": "g086113", "provinsi": "Kalimantan Tengah", "pulau": "Kalimantan", "tingkat_rawan": "SANGAT_TINGGI", "luas_gambut_ha": 96000},
        {"grid_id": "g088110", "provinsi": "Kalimantan Barat", "pulau": "Kalimantan", "tingkat_rawan": "TINGGI", "luas_gambut_ha": 5200}
    ])


def get_sample_raw_hotspots(limit: int = 100) -> List[Dict[str, Any]]:
    """Loads first N sample telemetry rows from CSV."""
    path = os.path.join(PROJECT_ROOT, "data", "viirs_hotspot_100k.csv")
    if os.path.exists(path):
        df = pd.read_csv(path, nrows=limit)
        return df.to_dict(orient="records")
    return [get_sample_telemetry_record()]


def get_sample_telemetry_record() -> Dict[str, Any]:
    """Single valid NASA FIRMS VIIRS telemetry record (14 fields)."""
    return {
        "hotspot_id": "g086111#79739078#0631#23462",
        "grid_id": "g086111",
        "latitude": -3.47306,
        "longitude": 111.92799,
        "bright_ti4": 327.38,
        "scan": 0.39,
        "track": 0.36,
        "acq_date": "2026-09-21",
        "acq_time": "0631",
        "satellite": "N20",
        "confidence": "high",
        "bright_ti5": 292.95,
        "frp": 25.40,
        "daynight": "D"
    }


def get_critical_hotspot_record() -> Dict[str, Any]:
    """Record meeting critical criteria: confidence=='high' and frp>=20.0 MW."""
    return {
        "hotspot_id": "g086113#79739076#0542#10992",
        "grid_id": "g086113",
        "latitude": -2.85412,
        "longitude": 113.12543,
        "bright_ti4": 366.50,
        "scan": 0.40,
        "track": 0.38,
        "acq_date": "2026-09-23",
        "acq_time": "0542",
        "satellite": "N20",
        "confidence": "high",
        "bright_ti5": 305.20,
        "frp": 78.50,
        "daynight": "D"
    }


def get_nominal_hotspot_record() -> Dict[str, Any]:
    """Record with nominal confidence: should not trigger critical alert."""
    return {
        "hotspot_id": "g086111#79739078#0631#23463",
        "grid_id": "g086111",
        "latitude": -3.48100,
        "longitude": 111.93200,
        "bright_ti4": 312.10,
        "scan": 0.39,
        "track": 0.36,
        "acq_date": "2026-09-21",
        "acq_time": "0631",
        "satellite": "N20",
        "confidence": "nominal",
        "bright_ti5": 288.40,
        "frp": 12.30,
        "daynight": "D"
    }


def get_mock_kafka_producer() -> MockKafkaProducer:
    return MockKafkaProducer()


def get_mock_hbase_connection() -> MockHappyBaseConnection:
    return MockHappyBaseConnection()


# ==============================================================================
# 4. Pytest Fixtures (Wrapping raw factories)
# ==============================================================================

@pytest.fixture(scope="session")
def ref_grid_df() -> pd.DataFrame:
    return get_ref_grid_df()


@pytest.fixture(scope="session")
def sample_raw_hotspots() -> List[Dict[str, Any]]:
    return get_sample_raw_hotspots(100)


@pytest.fixture
def sample_telemetry_record() -> Dict[str, Any]:
    return get_sample_telemetry_record()


@pytest.fixture
def critical_hotspot_record() -> Dict[str, Any]:
    return get_critical_hotspot_record()


@pytest.fixture
def nominal_hotspot_record() -> Dict[str, Any]:
    return get_nominal_hotspot_record()


@pytest.fixture
def mock_kafka() -> MockKafkaProducer:
    return get_mock_kafka_producer()


@pytest.fixture
def mock_hbase() -> MockHappyBaseConnection:
    return get_mock_hbase_connection()


# Fixture dispatch map for standalone runner
FIXTURE_MAP = {
    "sample_telemetry_record": get_sample_telemetry_record,
    "critical_hotspot_record": get_critical_hotspot_record,
    "nominal_hotspot_record": get_nominal_hotspot_record,
    "mock_kafka": get_mock_kafka_producer,
    "mock_hbase": get_mock_hbase_connection,
    "ref_grid_df": get_ref_grid_df,
    "sample_raw_hotspots": lambda: get_sample_raw_hotspots(100),
}


# ==============================================================================
# 5. Standalone Test Runner Helper
# ==============================================================================

def run_tests_standalone(globals_dict: Dict[str, Any], file_name: str) -> int:
    """Lightweight test executor running test_* functions when invoked directly."""
    print(f"\n======================================================================")
    print(f"[*] Running standalone test runner: {os.path.basename(file_name)}")
    print(f"======================================================================")

    test_funcs = [
        (name, func) for name, func in globals_dict.items()
        if (name.startswith("test_") or name.startswith("benchmark_")) and callable(func)
    ]

    passed = 0
    failed = 0
    t0 = time.time()

    for name, func in test_funcs:
        try:
            start = time.time()
            sig = inspect.signature(func)
            kwargs = {}
            for param_name in sig.parameters:
                if param_name in FIXTURE_MAP:
                    kwargs[param_name] = FIXTURE_MAP[param_name]()

            func(**kwargs)
            elapsed = (time.time() - start) * 1000
            print(f"  [PASS] {name:<50} ({elapsed:.2f} ms)")
            passed += 1
        except Exception as e:
            elapsed = (time.time() - start) * 1000
            print(f"  [FAIL] {name:<50} ({elapsed:.2f} ms) -> {type(e).__name__}: {e}")
            failed += 1

    total_time = time.time() - t0
    print(f"----------------------------------------------------------------------")
    print(f"Result: {passed} passed, {failed} failed in {total_time:.3f}s")
    print(f"======================================================================\n")
    return 0 if failed == 0 else 1
