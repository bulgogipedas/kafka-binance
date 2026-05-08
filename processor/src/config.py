import os


def env(name: str, default: str | None = None) -> str:
    value = os.getenv(name, default)
    if value is None or value == "":
        raise RuntimeError(f"Missing required env var: {name}")
    return value


KAFKA_BOOTSTRAP_SERVERS = env("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
SCHEMA_REGISTRY_URL = env("SCHEMA_REGISTRY_URL", "http://schema-registry:8081")

RAW_TRADES_TOPIC = env("RAW_TRADES_TOPIC", "raw_trades")

OHLCV_1M_TOPIC = env("OHLCV_1M_TOPIC", "ohlcv_1m")
OHLCV_5M_TOPIC = env("OHLCV_5M_TOPIC", "ohlcv_5m")
OHLCV_15M_TOPIC = env("OHLCV_15M_TOPIC", "ohlcv_15m")

ANOMALIES_TOPIC = env("ANOMALIES_TOPIC", "volume_anomalies")

PAIRS = [p.strip().upper() for p in env("PAIRS", "BTCUSDT,ETHUSDT,SOLUSDT").split(",") if p.strip()]

