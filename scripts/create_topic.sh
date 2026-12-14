#!/usr/bin/env bash
# Creates the topic in a native Kafka installation (key = symbol -> per-symbol ordering).
set -euo pipefail

KAFKA_HOME="${KAFKA_HOME:?Set KAFKA_HOME to the native Kafka installation directory}"
TOPIC="${KAFKA_TOPIC:-stock-prices}"
BOOTSTRAP_SERVER="${KAFKA_BOOTSTRAP:-localhost:9092}"

"$KAFKA_HOME/bin/kafka-topics.sh" --bootstrap-server "$BOOTSTRAP_SERVER" \
  --create --if-not-exists --topic "$TOPIC" --partitions 3 --replication-factor 1
"$KAFKA_HOME/bin/kafka-topics.sh" --bootstrap-server "$BOOTSTRAP_SERVER" \
  --describe --topic "$TOPIC"