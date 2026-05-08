import os


def env(name: str, default: str | None = None) -> str:
    value = os.getenv(name, default)
    if value is None:
        raise RuntimeError(f"Missing required env var: {name}")
    return value


KAFKA_BOOTSTRAP_SERVERS = env("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
SCHEMA_REGISTRY_URL = env("SCHEMA_REGISTRY_URL", "http://schema-registry:8081")

CLICKHOUSE_HOST = env("CLICKHOUSE_HOST", "clickhouse")
CLICKHOUSE_PORT = int(env("CLICKHOUSE_PORT", "9000"))
CLICKHOUSE_DB = env("CLICKHOUSE_DB", "kryptick")
CLICKHOUSE_USER = env("CLICKHOUSE_USER", "default")
CLICKHOUSE_PASSWORD = env("CLICKHOUSE_PASSWORD", "")

RAW_TRADES_TOPIC = env("RAW_TRADES_TOPIC", "raw_trades")
OHLCV_TOPICS = [
    env("OHLCV_1M_TOPIC", "ohlcv_1m"),
    env("OHLCV_5M_TOPIC", "ohlcv_5m"),
    env("OHLCV_15M_TOPIC", "ohlcv_15m"),
]
ANOMALIES_TOPIC = env("ANOMALIES_TOPIC", "volume_anomalies")

CONSUMER_GROUP = env("SINK_CONSUMER_GROUP", "kryptick-sink")

