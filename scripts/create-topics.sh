#!/usr/bin/env bash
set -euo pipefail

# Idempotent topic creation.
# Non-obvious: we intentionally keep replication-factor=1 for local dev.

BOOTSTRAP="${KAFKA_BOOTSTRAP_SERVERS:-kafka:9092}"

create_topic () {
  local topic="$1"
  local partitions="$2"
  local retention_ms="$3"

  # Kafka can be up but not yet accepting admin operations; retry with backoff.
  for i in $(seq 1 30); do
    if kafka-topics --bootstrap-server "$BOOTSTRAP" \
      --create --if-not-exists \
      --topic "$topic" \
      --partitions "$partitions" \
      --replication-factor 1 \
      --config "retention.ms=$retention_ms"; then
      return 0
    fi
    sleep 1
  done

  echo "Failed creating topic after retries: $topic" >&2
  return 1
}

# Raw trades: higher throughput and useful for backfill -> retain 24h by default.
create_topic "raw_trades" 3 $((24 * 60 * 60 * 1000))

# OHLCV bars: compact -> retain 7d.
create_topic "ohlcv_1m" 3 $((7 * 24 * 60 * 60 * 1000))
create_topic "ohlcv_5m" 3 $((30 * 24 * 60 * 60 * 1000))
create_topic "ohlcv_15m" 3 $((60 * 24 * 60 * 60 * 1000))

# Anomalies: low volume -> retain 30d.
create_topic "volume_anomalies" 3 $((30 * 24 * 60 * 60 * 1000))

