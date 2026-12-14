#!/usr/bin/env bash
# Shows the raw JSON messages arriving in native Kafka (useful screenshot for the thesis).
set -euo pipefail

KAFKA_HOME="${KAFKA_HOME:?Set KAFKA_HOME to the native Kafka installation directory}"
TOPIC="${KAFKA_TOPIC:-stock-prices}"
BOOTSTRAP_SERVER="${KAFKA_BOOTSTRAP:-localhost:9092}"

"$KAFKA_HOME/bin/kafka-console-consumer.sh" --bootstrap-server "$BOOTSTRAP_SERVER" \
  --topic "$TOPIC" --property print.key=true --from-beginning