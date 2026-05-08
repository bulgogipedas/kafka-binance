import os


def env(name: str, default: str | None = None) -> str:
    value = os.getenv(name, default)
    if value is None or value == "":
        raise RuntimeError(f"Missing required env var: {name}")
    return value


KAFKA_BOOTSTRAP_SERVERS = env("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
SCHEMA_REGISTRY_URL = env("SCHEMA_REGISTRY_URL", "http://schema-registry:8081")

BINANCE_WS_URL = env("BINANCE_WS_URL", "wss://stream.binance.com:9443/stream")
PAIRS = [p.strip().upper() for p in env("PAIRS", "BTCUSDT,ETHUSDT,SOLUSDT").split(",") if p.strip()]

RAW_TRADES_TOPIC = env("RAW_TRADES_TOPIC", "raw_trades")

