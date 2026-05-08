from __future__ import annotations

import io
import json
from dataclasses import dataclass
from typing import Any

import requests
from fastavro import parse_schema, schemaless_writer


@dataclass(frozen=True)
class SchemaInfo:
    schema_id: int
    parsed_schema: dict[str, Any]


class SchemaRegistry:
    def __init__(self, url: str) -> None:
        self.url = url.rstrip("/")
        self._cache_by_id: dict[int, dict[str, Any]] = {}

    def register_schema(self, subject: str, schema_str: str) -> int:
        payload = {"schema": schema_str}
        resp = requests.post(f"{self.url}/subjects/{subject}/versions", json=payload, timeout=10)
        resp.raise_for_status()
        return int(resp.json()["id"])

    def get_parsed_schema(self, schema_id: int) -> dict[str, Any]:
        if schema_id in self._cache_by_id:
            return self._cache_by_id[schema_id]
        resp = requests.get(f"{self.url}/schemas/ids/{schema_id}", timeout=10)
        resp.raise_for_status()
        schema_str = resp.json()["schema"]
        schema = json.loads(schema_str)
        parsed = parse_schema(schema)
        self._cache_by_id[schema_id] = parsed
        return parsed

    def encode(self, schema_id: int, record: dict[str, Any]) -> bytes:
        """
        Confluent wire format:
          [0]=0x00 magic
          [1..4]=schema_id (big endian)
          [5..]=Avro schemaless payload
        """
        schema = self.get_parsed_schema(schema_id)
        bio = io.BytesIO()
        bio.write(b"\x00")
        bio.write(int(schema_id).to_bytes(4, "big", signed=False))
        schemaless_writer(bio, schema, record)
        return bio.getvalue()

