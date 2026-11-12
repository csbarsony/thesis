#!/usr/bin/env bash
# Creates the topic inside the Kafka container (key = symbol -> per-symbol ordering)
set -euo pipefail
TOPIC="${KAFKA_TOPIC:-stock-prices}"
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
 --create --if-not-exists --topic "$TOPIC" --partitions 3 --replication-factor 1
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic "$TOPIC"