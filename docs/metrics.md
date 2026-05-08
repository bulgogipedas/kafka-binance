# kryptick — Prometheus Metrics to Watch

This project exposes metrics via:

- **kafka_exporter** (`danielqsj/kafka-exporter`) for consumer group lag + offsets
- **JMX Exporter Java agent** on Kafka broker for broker + JVM metrics

## Core Metrics (per your target list)

### `kafka_consumergroup_lag`
- **Source**: kafka_exporter
- **What it means**: messages behind the head offset for each `(consumergroup, topic, partition)`
- **Interpretation**:
  - sustained growth = consumer can’t keep up
  - spikes + recovery = rebalance/restart/backpressure
- **Typical query**:
  - `sum by (consumergroup, topic) (kafka_consumergroup_lag)`

### `kafka_topic_partition_current_offset`
- **Source**: kafka_exporter
- **What it means**: current log end offset per `(topic, partition)`
- **Interpretation**:
  - flatline = ingestion stopped or topic idle
  - discontinuities after retention = expected if truncation occurs
- **Typical query**:
  - `kafka_topic_partition_current_offset{topic="raw_trades"}`

### `kafka_server_brokertopicmetrics_*`
- **Source**: Kafka JMX Exporter
- **What it means**: broker-side rates/counters such as bytes in/out, messages in, produce/fetch request rates
- **High-signal examples** (names depend on your JMX rules):
  - `rate(kafka_server_brokertopicmetrics_bytesin_total[1m])`
  - `rate(kafka_server_brokertopicmetrics_bytesout_total[1m])`
- **Interpretation**:
  - rising bytes in + rising lag = downstream bottleneck (processor/sink)

### `jvm_memory_bytes_used`
- **Source**: JMX Exporter (JVM)
- **What it means**: heap usage snapshot
- **Interpretation**:
  - steady climb + GC pressure = risk of latency spikes
- **Typical query**:
  - `jvm_memory_bytes_used`

## Useful Additions (recommended)

### Broker request latency / network
- `kafka_network_requestmetrics_*` (produce/fetch latencies)
- `kafka_server_socketserver_networkprocessoravgidlepercent`

### Kafka controller/under-replication (local should be stable)
- `kafka_server_replicamanager_underreplicatedpartitions`

### Producer/consumer app metrics (future)
Add Prometheus client metrics to Python services (publish rate, reconnect count, insert latency) once the pipeline is stable.

