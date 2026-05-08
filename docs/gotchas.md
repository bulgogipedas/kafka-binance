# kryptick — Gotchas / Failure Modes

## WebSocket reconnect logic
- **Symptom**: producer stops emitting after network hiccup.
- **Root causes**:
  - ping/pong timeouts not handled
  - reconnect loop without jitter -> synchronized reconnect storms
- **Mitigation**:
  - exponential backoff + jitter (implemented)
  - consider buffering + backpressure if Kafka becomes unavailable

## Consumer lag spikes
- **Symptom**: `kafka_consumergroup_lag` jumps and never returns to baseline.
- **Root causes**:
  - sink inserts too slowly (ClickHouse batching too small/too frequent)
  - processor windowing/serialization overhead
  - consumer group rebalances due to restarts
- **Mitigation**:
  - monitor throughput + lag together
  - increase ClickHouse insert batch size or flush interval
  - ensure consumers commit only after durable sink writes

## Late / out-of-order events in windowing
- **Symptom**: OHLCV window values drift or appear inconsistent vs expected candles.
- **Root causes**:
  - windowing based on event time + out-of-order arrival
  - emitting window close on “next trade seen” is best-effort, not watermark-driven
- **Mitigation**:
  - define a late policy (drop / update prior windows / side output)
  - in production, use watermarks or durable state + late updates

## JMX port vs Prometheus scrape port confusion
- **Symptom**: Prometheus scrape fails or shows no Kafka broker metrics.
- **Root causes**:
  - JMX port (e.g. `9999`) is **not** the scrape port
  - Prometheus scrapes the **Java agent HTTP port** (here `7071`)
- **Mitigation**:
  - keep these clearly separated in compose:
    - `KAFKA_JMX_PORT=9999` (JMX)
    - `-javaagent=...=7071:...yml` (Prometheus scrape)

## Dead Letter Queue (DLQ) pattern
- **Symptom**: consumer crashes or blocks on a single bad message.
- **Root causes**:
  - decode errors (schema mismatch, corrupted payload)
  - unexpected nulls / missing fields
- **Mitigation**:
  - add `dlq_raw_trades` / `dlq_ohlcv` topics
  - on decode failure: emit original payload + error metadata; continue

## ClickHouse insert batching
- **Symptom**: high CPU or poor throughput; or high end-to-end latency.
- **Tradeoff**:
  - small batches: lower latency, higher overhead
  - large batches: higher throughput, more latency + bigger replay on failure
- **Recommendation (local start)**:
  - flush every 5s or 1000 rows, then tune from observed lag/throughput

## Schema Registry compatibility
- **Symptom**: schema registration fails after change.
- **Root causes**:
  - incompatible schema evolution mode vs field changes
- **Mitigation**:
  - for learning: start with BACKWARD compatibility and only add optional fields
  - avoid renames/removals early

