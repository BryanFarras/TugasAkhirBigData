#!/usr/bin/env bash
# ==============================================================================
# Big Data Final Project — Milestone 1 (Feature 1)
# Script: create_topic.sh
# Purpose: Create & configure Kafka topic 'hotspot-stream' with >=3 partitions,
#          replication factor 1, and 168-hour retention policy.
# ==============================================================================

set -euo pipefail

TOPIC_NAME="${KAFKA_TOPIC:-hotspot-stream}"
BOOTSTRAP_SERVER="${KAFKA_BOOTSTRAP_SERVER:-localhost:9092}"
PARTITIONS="${KAFKA_PARTITIONS:-3}"
REPLICATION_FACTOR="${KAFKA_REPLICATION_FACTOR:-1}"
RETENTION_MS="${KAFKA_RETENTION_MS:-604800000}" # 168 hours (7 days)

echo "=================================================================="
echo " [KAFKA SETUP] Initializing Topic: ${TOPIC_NAME}"
echo " Bootstrap Server : ${BOOTSTRAP_SERVER}"
echo " Partitions       : ${PARTITIONS}"
echo " Replication Fact : ${REPLICATION_FACTOR}"
echo " Retention Policy : ${RETENTION_MS} ms (168 Hours)"
echo "=================================================================="

# Detect Kafka execution environment (Direct CLI vs Docker Container)
KAFKA_CMD=""
CONFIG_CMD=""

if command -v kafka-topics.sh &>/dev/null; then
    KAFKA_CMD="kafka-topics.sh"
    CONFIG_CMD="kafka-configs.sh"
elif command -v kafka-topics &>/dev/null; then
    KAFKA_CMD="kafka-topics"
    CONFIG_CMD="kafka-configs"
elif command -v docker &>/dev/null; then
    if docker ps --format '{{.Names}}' | grep -q "^broker$"; then
        echo "[INFO] Detected active Docker container: 'broker' (Apache Kafka KRaft)"
        KAFKA_CMD="docker exec broker /opt/kafka/bin/kafka-topics.sh"
        CONFIG_CMD="docker exec broker /opt/kafka/bin/kafka-configs.sh"
    elif docker ps --format '{{.Names}}' | grep -q "^kafka$"; then
        echo "[INFO] Detected active Docker container: 'kafka' (Confluent Kafka)"
        KAFKA_CMD="docker exec kafka /usr/bin/kafka-topics"
        CONFIG_CMD="docker exec kafka /usr/bin/kafka-configs"
    fi
fi

if [ -z "${KAFKA_CMD}" ]; then
    echo "[ERROR] Unable to locate Kafka CLI tools or running Kafka container."
    echo "Please ensure Kafka container ('broker' or 'kafka') is running."
    exit 1
fi

# Check if topic already exists
echo "[INFO] Checking existing topics..."
EXISTING_TOPICS=$(${KAFKA_CMD} --bootstrap-server "${BOOTSTRAP_SERVER}" --list 2>/dev/null || true)

if echo "${EXISTING_TOPICS}" | grep -q "^${TOPIC_NAME}$"; then
    echo "[INFO] Topic '${TOPIC_NAME}' already exists. Verifying configuration..."
else
    echo "[INFO] Creating topic '${TOPIC_NAME}'..."
    ${KAFKA_CMD} --bootstrap-server "${BOOTSTRAP_SERVER}" \
        --create \
        --topic "${TOPIC_NAME}" \
        --partitions "${PARTITIONS}" \
        --replication-factor "${REPLICATION_FACTOR}" \
        --config retention.ms="${RETENTION_MS}"
    echo "[SUCCESS] Topic '${TOPIC_NAME}' successfully created."
fi

# Ensure dynamic retention config is applied
echo "[INFO] Applying retention policy (${RETENTION_MS} ms)..."
${CONFIG_CMD} --bootstrap-server "${BOOTSTRAP_SERVER}" \
    --entity-type topics \
    --entity-name "${TOPIC_NAME}" \
    --alter \
    --add-config retention.ms="${RETENTION_MS}" >/dev/null

echo "------------------------------------------------------------------"
echo " [TOPIC METADATA & PARTITION MAP]"
echo "------------------------------------------------------------------"
${KAFKA_CMD} --bootstrap-server "${BOOTSTRAP_SERVER}" --describe --topic "${TOPIC_NAME}"

echo "------------------------------------------------------------------"
echo " [DYNAMIC CONFIGURATIONS]"
echo "------------------------------------------------------------------"
${CONFIG_CMD} --bootstrap-server "${BOOTSTRAP_SERVER}" --entity-type topics --entity-name "${TOPIC_NAME}" --describe

echo "=================================================================="
echo " [SUCCESS] Kafka topic '${TOPIC_NAME}' is ready for ingestion."
echo "=================================================================="
