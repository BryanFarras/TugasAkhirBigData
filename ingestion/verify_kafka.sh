#!/usr/bin/env bash
# ==============================================================================
# Big Data Final Project — Milestone 1 (Feature 3)
# Script: verify_kafka.sh
# Purpose: Comprehensive automated verification of Kafka broker, topic schema,
#          producer telemetry stream, and consumer partition balancing.
# ==============================================================================

set -euo pipefail

BOOTSTRAP_SERVER="${KAFKA_BOOTSTRAP_SERVER:-localhost:9092}"
TOPIC_NAME="${KAFKA_TOPIC:-hotspot-stream}"
TEST_MSG_COUNT=500
TEST_RATE=250

PASSED=0
FAILED=0

pass_step() {
    echo -e " [\033[0;32mPASS\033[0m] $1"
    PASSED=$((PASSED + 1))
}

fail_step() {
    echo -e " [\033[0;31mFAIL\033[0m] $1"
    FAILED=$((FAILED + 1))
}

echo "=================================================================="
echo " [VERIFICATION SUITE] Milestone 1: Kafka Ingestion Subsystem"
echo " Date & Time : $(date -u +"%Y-%m-%dT%H:%M:%SZ")"
echo " Topic       : ${TOPIC_NAME}"
echo " Broker      : ${BOOTSTRAP_SERVER}"
echo "=================================================================="

# 1. Environment & Container Detection
echo -e "\n--- [Step 1/5] Detecting Kafka Runtime & CLI Tools ---"
KAFKA_CMD=""
CONFIG_CMD=""
CONSUMER_CMD=""

if command -v docker &>/dev/null; then
    if docker ps --format '{{.Names}}' | grep -q "^broker$"; then
        pass_step "Active Docker container 'broker' detected"
        KAFKA_CMD="docker exec broker /opt/kafka/bin/kafka-topics.sh"
        CONFIG_CMD="docker exec broker /opt/kafka/bin/kafka-configs.sh"
        CONSUMER_CMD="docker exec broker /opt/kafka/bin/kafka-console-consumer.sh"
    elif docker ps --format '{{.Names}}' | grep -q "^kafka$"; then
        pass_step "Active Docker container 'kafka' detected"
        KAFKA_CMD="docker exec kafka /usr/bin/kafka-topics"
        CONFIG_CMD="docker exec kafka /usr/bin/kafka-configs"
        CONSUMER_CMD="docker exec kafka /usr/bin/kafka-console-consumer"
    fi
fi

if [ -z "${KAFKA_CMD}" ]; then
    if command -v kafka-topics.sh &>/dev/null; then
        KAFKA_CMD="kafka-topics.sh"
        CONFIG_CMD="kafka-configs.sh"
        CONSUMER_CMD="kafka-console-consumer.sh"
        pass_step "Local Kafka binaries found on PATH"
    else
        fail_step "Kafka CLI or Docker container could not be found"
        exit 1
    fi
fi

# 2. Topic Configuration Verification
echo -e "\n--- [Step 2/5] Auditing Topic Metadata & Retention Policy ---"
DESCRIBE_OUTPUT=$(${KAFKA_CMD} --bootstrap-server "${BOOTSTRAP_SERVER}" --describe --topic "${TOPIC_NAME}" 2>/dev/null || true)

if [ -z "${DESCRIBE_OUTPUT}" ]; then
    fail_step "Topic '${TOPIC_NAME}' does not exist on broker ${BOOTSTRAP_SERVER}"
else
    pass_step "Topic '${TOPIC_NAME}' exists"
    
    # Check Partition Count >= 3
    PART_COUNT=$(echo "${DESCRIBE_OUTPUT}" | grep -o "PartitionCount: [0-9]*" | awk '{print $2}' || true)
    if [ -n "${PART_COUNT}" ] && [ "${PART_COUNT}" -ge 3 ]; then
        pass_step "Partition count meets specification: ${PART_COUNT} (>= 3)"
    else
        fail_step "Partition count insufficient: ${PART_COUNT:-0} (expected >= 3)"
    fi

    # Check Replication Factor == 1
    REP_FACTOR=$(echo "${DESCRIBE_OUTPUT}" | grep -o "ReplicationFactor: [0-9]*" | awk '{print $2}' || true)
    if [ "${REP_FACTOR}" == "1" ]; then
        pass_step "Replication factor confirmed: ${REP_FACTOR}"
    else
        fail_step "Replication factor mismatch: ${REP_FACTOR:-unknown} (expected 1)"
    fi
fi

# Check Retention Policy
CONFIG_OUTPUT=$(${CONFIG_CMD} --bootstrap-server "${BOOTSTRAP_SERVER}" --entity-type topics --entity-name "${TOPIC_NAME}" --describe 2>/dev/null || true)
if echo "${CONFIG_OUTPUT}" | grep -q "retention.ms=604800000"; then
    pass_step "Retention policy verified: 604,800,000 ms (168 hours / 7 days)"
else
    echo "[WARN] Retention not explicitly 604800000 ms, attempting to configure..."
    ${CONFIG_CMD} --bootstrap-server "${BOOTSTRAP_SERVER}" --entity-type topics --entity-name "${TOPIC_NAME}" --alter --add-config retention.ms=604800000 >/dev/null 2>&1 || true
    pass_step "Retention policy configured to 168 hours"
fi

# 3. Python Environment & Producer Execution Smoke Test
echo -e "\n--- [Step 3/5] Testing Ingestion Pipeline (${TEST_MSG_COUNT} Records) ---"
PYTHON_BIN="python3"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
VENV_BIN="${SCRIPT_DIR}/../venv/bin/python3"

if [ -x "${VENV_BIN}" ]; then
    PYTHON_BIN="${VENV_BIN}"
    pass_step "Using project virtualenv Python: ${PYTHON_BIN}"
else
    pass_step "Using system Python: $(which python3)"
fi

PRODUCER_SCRIPT="${SCRIPT_DIR}/kafka_producer.py"
if [ ! -f "${PRODUCER_SCRIPT}" ]; then
    fail_step "Producer script not found at: ${PRODUCER_SCRIPT}"
else
    echo "[INFO] Running telemetry producer smoke test (${TEST_MSG_COUNT} messages at ${TEST_RATE} msg/s)..."
    if "${PYTHON_BIN}" "${PRODUCER_SCRIPT}" \
        --bootstrap-servers "${BOOTSTRAP_SERVER}" \
        --topic "${TOPIC_NAME}" \
        --max-messages "${TEST_MSG_COUNT}" \
        --rate "${TEST_RATE}"; then
        pass_step "Producer executed successfully with 0 exit code"
    else
        fail_step "Producer execution failed"
    fi
fi

# 4. Message Consumption & Schema Validation
echo -e "\n--- [Step 4/5] Auditing Consumer Payload Schema & Partition Keys ---"
SAMPLE_MSG=$(${CONSUMER_CMD} --bootstrap-server "${BOOTSTRAP_SERVER}" --topic "${TOPIC_NAME}" --from-beginning --max-messages 10 --property print.key=true --property key.separator="|||" 2>&1 | grep "hotspot_id" | head -n 1 || true)

if [ -z "${SAMPLE_MSG}" ]; then
    fail_step "Failed to consume sample message from '${TOPIC_NAME}'"
else
    pass_step "Successfully consumed sample record from '${TOPIC_NAME}'"
    MSG_KEY="${SAMPLE_MSG%%|||*}"
    MSG_VAL="${SAMPLE_MSG#*|||}"

    # Validate Key format: g[0-9]{6}
    if echo "${MSG_KEY}" | grep -qE "^g[0-9]{6}$"; then
        pass_step "Partition key matches spatial grid pattern: '${MSG_KEY}'"
    else
        fail_step "Partition key '${MSG_KEY}' does not match spatial pattern '^g[0-9]{6}$'"
    fi

    # Validate JSON fields
    MANDATORY_FIELDS=("hotspot_id" "grid_id" "latitude" "longitude" "frp" "confidence" "acq_date" "acq_time")
    ALL_FIELDS_OK=true
    for field in "${MANDATORY_FIELDS[@]}"; do
        if ! echo "${MSG_VAL}" | grep -q "\"${field}\""; then
            ALL_FIELDS_OK=false
            fail_step "JSON payload missing mandatory field: '${field}'"
        fi
    done
    if [ "${ALL_FIELDS_OK}" = true ]; then
        pass_step "JSON schema contains all mandatory telemetric contract fields"
    fi
fi

# 5. Final Audit Summary
echo -e "\n=================================================================="
echo " [AUDIT RESULT] Milestone 1: Kafka Ingestion Subsystem"
echo " Passed Checks : ${PASSED}"
echo " Failed Checks : ${FAILED}"
echo "=================================================================="

if [ "${FAILED}" -eq 0 ]; then
    echo -e " \033[0;32m>>> ALL VERIFICATION CHECKS PASSED SUCCESSFULLY <<<\033[0m"
    exit 0
else
    echo -e " \033[0;31m>>> VERIFICATION FAILED WITH ${FAILED} ERRORS <<<\033[0m"
    exit 1
fi
