from __future__ import annotations

import time
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

from clickhouse_driver import Client
from confluent_kafka import Consumer

from . import config
from .avro_sr import SchemaRegistry


def dt_from_ms(ms: int) -> datetime:
    return datetime.fromtimestamp(ms / 1000.0, tz=timezone.utc)


@dataclass
class Batch:
    raw_trades: list[tuple]
    ohlcv: list[tuple]
    anomalies: list[tuple]


def build_clickhouse() -> Client:
    return Client(
        host=config.CLICKHOUSE_HOST,
        port=config.CLICKHOUSE_PORT,
        user=config.CLICKHOUSE_USER,
        password=config.CLICKHOUSE_PASSWORD,
        database=config.CLICKHOUSE_DB,
        send_receive_timeout=30,
    )


def build_consumer() -> Consumer:
    return Consumer(
        {
            "bootstrap.servers": config.KAFKA_BOOTSTRAP_SERVERS,
            "group.id": config.CONSUMER_GROUP,
            "auto.offset.reset": "earliest",
            # Non-obvious: manual commits reduce loss on ClickHouse insert failures.
            "enable.auto.commit": False,
        }
    )


def insert_batches(ch: Client, batch: Batch) -> None:
    if batch.raw_trades:
        ch.execute(
            "INSERT INTO raw_trades (symbol, trade_time, price, quantity, is_buyer_maker) VALUES",
            batch.raw_trades,
        )
    if batch.ohlcv:
        ch.execute(
            "INSERT INTO ohlcv (symbol, window_size, window_start, window_end, open, high, low, close, volume, trade_count) VALUES",
            batch.ohlcv,
        )
    if batch.anomalies:
        ch.execute(
            "INSERT INTO volume_anomalies (symbol, window_size, window_start, window_end, volume, rolling_avg, spike_ratio, detected_at) VALUES",
            batch.anomalies,
        )


def main() -> None:
    ch = build_clickhouse()
    consumer = build_consumer()
    topics = [config.RAW_TRADES_TOPIC, *config.OHLCV_TOPICS, config.ANOMALIES_TOPIC]
    consumer.subscribe(topics)

    sr = SchemaRegistry(config.SCHEMA_REGISTRY_URL)

    batch = Batch(raw_trades=[], ohlcv=[], anomalies=[])
    last_flush = time.time()
    max_rows = 1000
    flush_every_s = 5.0

    while True:
        msg = consumer.poll(1.0)
        now = time.time()

        if msg is None:
            if now - last_flush >= flush_every_s:
                if batch.raw_trades or batch.ohlcv or batch.anomalies:
                    insert_batches(ch, batch)
                    consumer.commit(asynchronous=False)
                    batch = Batch(raw_trades=[], ohlcv=[], anomalies=[])
                last_flush = now
            continue

        if msg.error():
            continue

        topic = msg.topic()
        payload = msg.value()
        if payload is None:
            continue

        if topic == config.RAW_TRADES_TOPIC:
            decoded = sr.decode(payload)
            rec = decoded.record
            batch.raw_trades.append(
                (
                    rec["symbol"],
                    dt_from_ms(int(rec["trade_time"])),
                    float(rec["price"]),
                    float(rec["quantity"]),
                    1 if bool(rec["is_buyer_maker"]) else 0,
                )
            )
        elif topic.startswith("ohlcv_"):
            decoded = sr.decode(payload)
            data: dict[str, Any] = decoded.record
            batch.ohlcv.append(
                (
                    data["symbol"],
                    data["window_size"],
                    dt_from_ms(int(data["window_start"])),
                    dt_from_ms(int(data["window_end"])),
                    float(data["open"]),
                    float(data["high"]),
                    float(data["low"]),
                    float(data["close"]),
                    float(data["volume"]),
                    int(data["trade_count"]),
                )
            )
        elif topic == config.ANOMALIES_TOPIC:
            # Anomalies are still JSON scaffolding (low volume + easy to inspect).
            # If you want, we can move anomalies to Avro+SR as well.
            import json

            data: dict[str, Any] = json.loads(payload.decode("utf-8"))
            batch.anomalies.append(
                (
                    data["symbol"],
                    data["window_size"],
                    dt_from_ms(int(data["window_start"])),
                    dt_from_ms(int(data["window_end"])),
                    float(data["volume"]),
                    float(data["rolling_avg"]),
                    float(data["spike_ratio"]),
                    dt_from_ms(int(data["detected_at"])),
                )
            )

        if (len(batch.ohlcv) + len(batch.anomalies) + len(batch.raw_trades)) >= max_rows or (now - last_flush) >= flush_every_s:
            if batch.raw_trades or batch.ohlcv or batch.anomalies:
                insert_batches(ch, batch)
                consumer.commit(asynchronous=False)
                batch = Batch(raw_trades=[], ohlcv=[], anomalies=[])
            last_flush = now


if __name__ == "__main__":
    main()

