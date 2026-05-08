from __future__ import annotations

import asyncio
import json
import random
from typing import Any

import websockets
from confluent_kafka import Producer

from . import config
from .serialization import build_schema_registry, load_avsc


def build_binance_multiplex_url(base: str, pairs: list[str]) -> str:
    # Binance multiplex: /stream?streams=btcusdt@trade/ethusdt@trade
    streams = "/".join([f"{p.lower()}@trade" for p in pairs])
    return f"{base}?streams={streams}"


def normalize_trade(msg: dict[str, Any]) -> dict[str, Any]:
    """
    Binance trade payload (within `data`):
      s: symbol
      p: price (string)
      q: quantity (string)
      T: trade time (ms)
      m: is buyer maker (bool)
    """
    data = msg.get("data") or {}
    return {
        "symbol": data["s"],
        "price": data["p"],
        "quantity": data["q"],
        "trade_time": int(data["T"]),
        "is_buyer_maker": bool(data["m"]),
    }


async def run() -> None:
    schema_path = "/app/schemas/raw_trade.avsc"
    sr = build_schema_registry(config.SCHEMA_REGISTRY_URL)
    raw_schema_str = load_avsc(schema_path)
    raw_schema_id = sr.register_schema(f"{config.RAW_TRADES_TOPIC}-value", raw_schema_str)

    producer = Producer(
        {
            "bootstrap.servers": config.KAFKA_BOOTSTRAP_SERVERS,
            # Non-obvious: idempotence reduces duplicate risk on reconnect/retry.
            "enable.idempotence": True,
            "acks": "all",
            "linger.ms": 20,
        }
    )

    url = build_binance_multiplex_url(config.BINANCE_WS_URL, config.PAIRS)

    backoff = 1.0
    while True:
        try:
            async with websockets.connect(url, ping_interval=20, ping_timeout=20) as ws:
                backoff = 1.0
                async for raw in ws:
                    msg = json.loads(raw)
                    trade = normalize_trade(msg)

                    payload = sr.encode(raw_schema_id, trade)

                    producer.produce(
                        topic=config.RAW_TRADES_TOPIC,
                        key=trade["symbol"].encode("utf-8"),
                        value=payload,
                        timestamp=trade["trade_time"],
                    )
                    producer.poll(0)
        except Exception:
            # Non-obvious: jitter reduces thundering herd if multiple services restart.
            sleep_s = min(60.0, backoff) + random.random()
            await asyncio.sleep(sleep_s)
            backoff *= 2


def main() -> None:
    asyncio.run(run())


if __name__ == "__main__":
    main()

