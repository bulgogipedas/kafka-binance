from __future__ import annotations

from pathlib import Path

from .avro_sr import SchemaRegistry


def load_avsc(path: str) -> str:
    return Path(path).read_text(encoding="utf-8")


def register_raw_trade_schema(*, schema_registry_url: str, schema_path: str, topic: str) -> int:
    """
    Register RawTrade schema and return schema id.

    Non-obvious: subject convention is `<topic>-value`.
    """
    sr = SchemaRegistry(schema_registry_url)
    schema_str = load_avsc(schema_path)
    return sr.register_schema(f"{topic}-value", schema_str)

def build_schema_registry(schema_registry_url: str) -> SchemaRegistry:
    return SchemaRegistry(schema_registry_url)

