# kryptick

`kryptick` is a local end-to-end streaming data pipeline for live crypto trades. It ingests public Binance trade events, publishes them to Kafka with Avro serialization, computes OHLCV bars, stores the results in ClickHouse, and visualizes market and pipeline health in Grafana.

The project is designed for local development and learning. It runs with Podman Compose or Docker Compose and does not require cloud infrastructure.

## Architecture

```text
Binance WebSocket
  -> Producer
  -> Kafka + Schema Registry
  -> Processor
  -> Kafka processed topics
  -> ClickHouse sink
  -> Grafana dashboards

Kafka / JVM metrics
  -> JMX Exporter + kafka_exporter
  -> Prometheus
  -> Grafana pipeline dashboard
```

## Components

| Component | Purpose |
| --- | --- |
| `producer/` | Connects to Binance WebSocket and publishes raw trades to Kafka as Avro. |
| `processor/` | Consumes raw trades, computes 1m/5m/15m OHLCV bars, and emits volume anomaly events. |
| `sink/` | Consumes raw and processed topics and writes batches into ClickHouse. |
| `schemas/` | Avro schemas for raw trades and OHLCV bars. |
| `clickhouse/` | ClickHouse DDL for time-series tables. |
| `grafana/` | Provisioned datasources and dashboards. |
| `prometheus/` | Prometheus scrape configuration. |
| `kafka/` | Kafka JMX exporter configuration. |
| `docs/` | Notes for metrics, gotchas, and project milestones. |

## Data Flow

Tracked symbols:

- `BTCUSDT`
- `ETHUSDT`
- `SOLUSDT`

Kafka topics:

- `raw_trades`
- `ohlcv_1m`
- `ohlcv_5m`
- `ohlcv_15m`
- `volume_anomalies`

ClickHouse tables:

- `kryptick.raw_trades`
- `kryptick.ohlcv`
- `kryptick.volume_anomalies`

## Quickstart

Start the full stack:

```bash
podman compose up -d --build
```

Check service health:

```bash
podman ps
curl http://localhost:3000/api/health
curl http://localhost:9090/-/ready
curl http://localhost:8123/ping
curl http://localhost:8081/subjects
```

Stop the stack:

```bash
podman compose down
```

## Grafana

Grafana runs at:

```text
http://localhost:3000
```

Default credentials:

```text
admin / admin
```

Dashboards:

- Market: crypto price and volume panels from ClickHouse.
- Pipeline Health: Kafka, JVM, and consumer metrics from Prometheus.

Use a recent time range such as `Last 1 hour` or `Last 6 hours` when validating the market dashboard.

## Local Ports

| Service | Port |
| --- | --- |
| Kafka external listener | `9092` |
| Schema Registry | `8081` |
| ClickHouse HTTP | `8123` |
| ClickHouse native | `9000` |
| Prometheus | `9090` |
| Grafana | `3000` |
| Kafka JMX Exporter | `7071` |
| kafka_exporter | `9308` |

## Development Notes

- Python services use `uv` inside their container builds.
- Avro messages use Confluent wire format with Schema Registry.
- The processor is implemented with `confluent_kafka` for local reliability.
- ClickHouse tables use `MergeTree` and monthly partitions.
- Runtime credentials and local environment values belong in `.env`, which is intentionally ignored by Git.

## Troubleshooting

If Grafana panels show ClickHouse client errors, verify ClickHouse is running:

```bash
podman ps --all | grep kryptick_clickhouse
curl http://localhost:8123/ping
```

If market panels are empty, verify ClickHouse has OHLCV rows:

```bash
podman exec kryptick_clickhouse_1 clickhouse-client --database kryptick \
  --query "SELECT symbol, window_size, count() FROM ohlcv GROUP BY symbol, window_size"
```

If Kafka metrics are missing, check exporter endpoints:

```bash
curl http://localhost:7071/metrics
curl http://localhost:9308/metrics
```

