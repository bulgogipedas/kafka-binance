from __future__ import annotations

import time
from collections import deque
from dataclasses import dataclass
from typing import Any

from confluent_kafka import Consumer, Producer

from . import config
from .avro_sr import SchemaRegistry


@dataclass
class OhlcvState:
    window_start: int
    window_end: int
    open: float
    high: float
    low: float
    close: float
    volume: float
    trade_count: int


def _window_bounds(trade_time_ms: int, window_s: int) -> tuple[int, int]:
    start_s = (trade_time_ms // 1000) // window_s * window_s
    start_ms = start_s * 1000
    end_ms = (start_s + window_s) * 1000
    return start_ms, end_ms


def _update_state(state: OhlcvState | None, price: float, qty: float, start: int, end: int) -> OhlcvState:
    if state is None or state.window_start != start:
        return OhlcvState(
            window_start=start,
            window_end=end,
            open=price,
            high=price,
            low=price,
            close=price,
            volume=qty,
            trade_count=1,
        )
    return OhlcvState(
        window_start=state.window_start,
        window_end=state.window_end,
        open=state.open,
        high=max(state.high, price),
        low=min(state.low, price),
        close=price,
        volume=state.volume + qty,
        trade_count=state.trade_count + 1,
    )


def build_consumer() -> Consumer:
    return Consumer(
        {
            "bootstrap.servers": config.KAFKA_BOOTSTRAP_SERVERS,
            "group.id": "kryptick-processor",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": True,
        }
    )


def build_producer() -> Producer:
    return Producer(
        {
            "bootstrap.servers": config.KAFKA_BOOTSTRAP_SERVERS,
            "enable.idempotence": True,
            "acks": "all",
            "linger.ms": 20,
        }
    )


def main() -> None:
    consumer = build_consumer()
    producer = build_producer()
    consumer.subscribe([config.RAW_TRADES_TOPIC])

    sr = SchemaRegistry(config.SCHEMA_REGISTRY_URL)
    ohlcv_schema_id_by_topic: dict[str, int] = {}

    state_1m: dict[str, OhlcvState | None] = {s: None for s in config.PAIRS}
    state_5m: dict[str, OhlcvState | None] = {s: None for s in config.PAIRS}
    state_15m: dict[str, OhlcvState | None] = {s: None for s in config.PAIRS}
    rolling_1m: dict[str, deque[float]] = {s: deque(maxlen=20) for s in config.PAIRS}

    while True:
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            continue

        decoded = sr.decode(msg.value())
        rec: dict[str, Any] = decoded.record

        sym = rec["symbol"]
        if sym not in state_1m:
            continue

        price = float(rec["price"])
        qty = float(rec["quantity"])
        trade_time = int(rec["trade_time"])

        for window_s, state_map, out_topic, ws_label in [
            (60, state_1m, config.OHLCV_1M_TOPIC, "1m"),
            (300, state_5m, config.OHLCV_5M_TOPIC, "5m"),
            (900, state_15m, config.OHLCV_15M_TOPIC, "15m"),
        ]:
            start, end = _window_bounds(trade_time, window_s)
            prev = state_map[sym]
            state_map[sym] = _update_state(prev, price, qty, start, end)

            if prev is not None and prev.window_start != start:
                bar = {
                    "symbol": sym,
                    "window_size": ws_label,
                    "window_start": int(prev.window_start),
                    "window_end": int(prev.window_end),
                    "open": float(prev.open),
                    "high": float(prev.high),
                    "low": float(prev.low),
                    "close": float(prev.close),
                    "volume": float(prev.volume),
                    "trade_count": int(prev.trade_count),
                }

                if out_topic not in ohlcv_schema_id_by_topic:
                    schema_str = open("/app/schemas/ohlcv.avsc", "r", encoding="utf-8").read()
                    ohlcv_schema_id_by_topic[out_topic] = sr.register_schema(f"{out_topic}-value", schema_str)

                encoded = sr.encode(ohlcv_schema_id_by_topic[out_topic], bar)
                producer.produce(out_topic, key=sym.encode("utf-8"), value=encoded, timestamp=prev.window_end)
                producer.poll(0)

                if ws_label == "1m":
                    rolling_1m[sym].append(prev.volume)
                    if len(rolling_1m[sym]) >= 5:
                        avg = sum(rolling_1m[sym]) / len(rolling_1m[sym])
                        if avg > 0 and (prev.volume / avg) >= 3.0:
                            anomaly = {
                                "symbol": sym,
                                "window_size": "1m",
                                "window_start": int(prev.window_start),
                                "window_end": int(prev.window_end),
                                "volume": float(prev.volume),
                                "rolling_avg": float(avg),
                                "spike_ratio": float(prev.volume / avg),
                                "detected_at": int(time.time() * 1000),
                            }
                            # Keep anomalies JSON for inspectability.
                            import json

                            producer.produce(
                                config.ANOMALIES_TOPIC,
                                key=sym.encode("utf-8"),
                                value=json.dumps(anomaly).encode("utf-8"),
                            )
                            producer.poll(0)


if __name__ == "__main__":
    main()

