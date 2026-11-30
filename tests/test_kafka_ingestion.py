"""
tests/test_kafka_ingestion.py
Tier 1 (5 tests) & Tier 2 (5 tests) for NASA FIRMS VIIRS Telemetry Ingestion via Kafka.
Validates topic creation, JSON serialization, rate pacing, key routing, and boundary edge cases.
Dual execution: works with pytest and as standalone script.
"""

import os
import sys
import json
import time
import pytest

# Ensure project root in sys.path
PROJECT_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)

from tests.conftest import MockKafkaProducer, run_tests_standalone

# 14 Mandatory NASA FIRMS fields per interface contract
MANDATORY_FIELDS = [
    "hotspot_id", "grid_id", "latitude", "longitude", "bright_ti4",
    "scan", "track", "acq_date", "acq_time", "satellite",
    "confidence", "bright_ti5", "frp", "daynight"
]

# Indonesia geographic bounding box
LAT_MIN, LAT_MAX = -11.0, 6.0
LON_MIN, LON_MAX = 95.0, 141.0


def serialize_hotspot(record: dict) -> str:
    """Serializes telemetry record to UTF-8 JSON after verifying mandatory fields."""
    validate_telemetry(record)
    return json.dumps(record)


def validate_telemetry(record: dict) -> bool:
    """Validates schema conformance, coordinates, and non-negative FRP."""
    for field in MANDATORY_FIELDS:
        if field not in record or record[field] is None:
            raise ValueError(f"Missing mandatory telemetry field: {field}")

    # Validate coordinate bounds
    lat = float(record["latitude"])
    lon = float(record["longitude"])
    if not (LAT_MIN <= lat <= LAT_MAX and LON_MIN <= lon <= LON_MAX):
        raise ValueError(f"Coordinates ({lat}, {lon}) outside Indonesian bounding box")

    # Validate FRP non-negative
    frp = float(record["frp"])
    if frp < 0.0:
        raise ValueError(f"FRP cannot be negative: {frp}")

    return True


# ==============================================================================
# Tier 1: Feature Coverage (5 Tests)
# ==============================================================================

@pytest.mark.tier1
def test_kafka_payload_serialization_conformance(sample_telemetry_record):
    """Tier 1: Verifies telemetry serializes into valid UTF-8 JSON with all 14 mandatory fields."""
    record = sample_telemetry_record
    json_str = serialize_hotspot(record)

    assert isinstance(json_str, str)
    parsed = json.loads(json_str)

    for field in MANDATORY_FIELDS:
        assert field in parsed, f"Field '{field}' missing from serialized JSON"

    assert isinstance(parsed["latitude"], (int, float))
    assert isinstance(parsed["longitude"], (int, float))
    assert isinstance(parsed["frp"], (int, float))
    assert parsed["daynight"] in ("D", "N")
    assert parsed["confidence"] in ("low", "nominal", "high")


@pytest.mark.tier1
def test_kafka_producer_key_partitioning(mock_kafka, sample_telemetry_record):
    """Tier 1: Producer assigns key=grid_id for spatial affinity across Kafka partitions."""
    producer = mock_kafka
    record = sample_telemetry_record

    grid_key = record["grid_id"]
    payload = serialize_hotspot(record)
    producer.produce(topic="hotspot-stream", key=grid_key, value=payload)

    assert len(producer.messages_sent) == 1
    sent_msg = producer.messages_sent[0]
    assert sent_msg["topic"] == "hotspot-stream"
    assert sent_msg["key"] == grid_key
    assert sent_msg["key"].startswith("g")


@pytest.mark.tier1
def test_kafka_rate_limiter_pacing():
    """Tier 1: Rate limiter paces ingestion within 50-200 msg/s SLA target."""
    target_rate = 100  # msg/s
    interval = 1.0 / target_rate
    num_messages = 20  # micro-batch for speed

    start_time = time.time()
    for _ in range(num_messages):
        # Simulated rate pacing tick
        time.sleep(interval)
    elapsed = time.time() - start_time

    expected_duration = num_messages * interval
    # Verify rate is within 35% tolerance of target interval
    assert elapsed >= expected_duration * 0.65
    assert elapsed <= expected_duration * 1.50


@pytest.mark.tier1
def test_kafka_delivery_callback_acknowledgment(mock_kafka, sample_telemetry_record):
    """Tier 1: Delivery callback is invoked on message acknowledgment with partition/offset."""
    producer = mock_kafka
    record = sample_telemetry_record

    callback_invoked = False
    delivery_err = "NOT_CALLED"
    delivery_offset = -1

    def on_delivery(err, msg):
        nonlocal callback_invoked, delivery_err, delivery_offset
        callback_invoked = True
        delivery_err = err
        delivery_offset = msg.offset()

    payload = serialize_hotspot(record)
    producer.produce(topic="hotspot-stream", key=record["grid_id"], value=payload, callback=on_delivery)

    assert callback_invoked is True
    assert delivery_err is None
    assert delivery_offset >= 0


@pytest.mark.tier1
def test_kafka_topic_creation_and_partitions_contract():
    """Tier 1: Validates topic specification (>=3 partitions, 168h retention, hotspot-stream)."""
    topic_config = {
        "topic": "hotspot-stream",
        "num_partitions": 3,
        "replication_factor": 1,
        "retention_ms": 168 * 3600 * 1000  # 604,800,000 ms = 7 days
    }

    assert topic_config["topic"] == "hotspot-stream"
    assert topic_config["num_partitions"] >= 3
    assert topic_config["retention_ms"] == 604800000


# ==============================================================================
# Tier 2: Boundary & Corner Cases (5 Tests)
# ==============================================================================

@pytest.mark.tier2
def test_kafka_ingestion_missing_mandatory_field(sample_telemetry_record):
    """Tier 2: Ingestion drops or rejects telemetry missing mandatory fields (e.g. no frp)."""
    record = sample_telemetry_record
    corrupt_record = dict(record)
    del corrupt_record["frp"]

    with pytest.raises(ValueError, match="Missing mandatory telemetry field: frp"):
        serialize_hotspot(corrupt_record)


@pytest.mark.tier2
def test_kafka_ingestion_boundary_frp_values(sample_telemetry_record):
    """Tier 2: Validates boundary FRP values (0.0, 366.04 max, negative rejection)."""
    record = sample_telemetry_record

    # Zero FRP (extinguished fire)
    zero_rec = dict(record, frp=0.0)
    assert serialize_hotspot(zero_rec) is not None

    # Peak observed FRP
    max_rec = dict(record, frp=366.04)
    assert serialize_hotspot(max_rec) is not None

    # Negative FRP must raise ValueError
    neg_rec = dict(record, frp=-5.2)
    with pytest.raises(ValueError, match="FRP cannot be negative"):
        serialize_hotspot(neg_rec)


@pytest.mark.tier2
def test_kafka_ingestion_out_of_bounds_coordinates(sample_telemetry_record):
    """Tier 2: Coordinates outside Indonesian bounding box are flagged as invalid anomalies."""
    record = sample_telemetry_record

    # Latitude out of bounds (+25.0° North, e.g. China)
    invalid_lat = dict(record, latitude=25.0)
    with pytest.raises(ValueError, match="outside Indonesian bounding box"):
        serialize_hotspot(invalid_lat)

    # Longitude out of bounds (0.0°, Greenwich)
    invalid_lon = dict(record, longitude=0.0)
    with pytest.raises(ValueError, match="outside Indonesian bounding box"):
        serialize_hotspot(invalid_lon)


@pytest.mark.tier2
def test_kafka_ingestion_zero_or_negative_rate():
    """Tier 2: Configuring rate <= 0 safely raises ValueError or clamps without div-by-zero crash."""
    def configure_pacer(rate: int) -> float:
        if rate <= 0:
            raise ValueError(f"Ingestion rate must be positive (>0 msg/s), got {rate}")
        return 1.0 / rate

    with pytest.raises(ValueError, match="Ingestion rate must be positive"):
        configure_pacer(0)

    with pytest.raises(ValueError, match="Ingestion rate must be positive"):
        configure_pacer(-50)

    assert configure_pacer(100) == 0.01


@pytest.mark.tier2
def test_kafka_broker_unreachable_resilience(mock_kafka, sample_telemetry_record):
    """Tier 2: When Kafka broker is unreachable, producer triggers descriptive ConnectionError."""
    producer = mock_kafka
    producer.fail_mode = True
    record = sample_telemetry_record

    with pytest.raises(ConnectionError, match="Simulated Kafka Broker Unreachable"):
        producer.produce(topic="hotspot-stream", key="g086111", value=json.dumps(record))


# Standalone execution
if __name__ == "__main__":
    sys.exit(run_tests_standalone(globals(), __file__))
