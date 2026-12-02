#!/usr/bin/env bash
# Publishes a few sample log messages (one valid JSON document per line) to the local compose Kafka.
# Usage: scripts/produce-sample-logs.sh [topic]
set -euo pipefail
TOPIC="${1:-app-logs}"

docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server kafka:29092 --topic "$TOPIC" <<'JSON'
{"eventType":"user.login","content":"User 42 logged in","timestamp":"2026-12-02T10:15:00Z","metadata":{"userId":42,"ip":"10.0.0.7","host":"web-01"}}
{"eventType":"order.failed","content":{"orderId":"A-1001","error":"PaymentDeclined"},"metadata":{"service":"checkout","region":"eu-west"}}
{"eventType":"heartbeat","content":"ok"}
{"eventType":"","content":"invalid: empty event type"}
not json at all
JSON
echo "Sent sample messages to '$TOPIC'."
