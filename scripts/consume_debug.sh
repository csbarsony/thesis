#!/usr/bin/env bash
# Shows the raw JSON messages arriving in Kafka (useful screenshot for the thesis).
docker exec -it kafka /opt/kafka/bin/kafka-console-consumer.sh --boostrap-server localhost:9092 \
 -- topic "${KAFKA_TOPIC:-stock-prices}" --property print.key=true --from-beginning