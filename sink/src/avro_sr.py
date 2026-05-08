from __future__ import annotations

import io
import json
from dataclasses import dataclass
from typing import Any

import requests
from fastavro import parse_schema, schemaless_reader


@dataclass(frozen=True)
class DecodedAvro:
    schema_id: int
    record: dict[str, Any]


class SchemaRegistry:
    def __init__(self, url: str) -> None:
        self.url = url.rstrip("/")
        self._cache: dict[int, dict[str, Any]] = {}

    def get_schema(self, schema_id: int) -> dict[str, Any]:
        if schema_id in self._cache:
            return self._cache[schema_id]
        resp = requests.get(f"{self.url}/schemas/ids/{schema_id}", timeout=10)
        resp.raise_for_status()
        schema_str = resp.json()["schema"]
        schema = json.loads(schema_str)
        parsed = parse_schema(schema)
        self._cache[schema_id] = parsed
        return parsed

    def decode(self, payload: bytes) -> DecodedAvro:
        if len(payload) < 5 or payload[0] != 0:
            raise ValueError("Not Confluent Avro payload (missing magic byte).")
        schema_id = int.from_bytes(payload[1:5], "big", signed=False)
        schema = self.get_schema(schema_id)
        bio = io.BytesIO(payload[5:])
        record = schemaless_reader(bio, schema)
        return DecodedAvro(schema_id=schema_id, record=record)

