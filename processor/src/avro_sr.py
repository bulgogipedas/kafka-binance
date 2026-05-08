from __future__ import annotations

import io
import json
from dataclasses import dataclass
from typing import Any

import requests
from fastavro import parse_schema, schemaless_reader, schemaless_writer


@dataclass(frozen=True)
class DecodedAvro:
    schema_id: int
    record: dict[str, Any]


def _decode_varint(buf: bytes, pos: int) -> tuple[int, int]:
    """
    Confluent wire format is:
      [0]=0x00 magic
      [1..4]=schema_id (big endian)
      [5..]=avro payload
    The avro payload is schemaless; we fetch writer schema by id from SR.
    """
    shift = 0
    result = 0
    while True:
        b = buf[pos]
        pos += 1
        result |= (b & 0x7F) << shift
        if not (b & 0x80):
            return result, pos
        shift += 7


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

    def register_schema(self, subject: str, schema_str: str) -> int:
        """
        Register schema and return schema id.

        Non-obvious: Schema Registry expects the schema as a JSON-escaped string:
          { "schema": "<string>" }
        """
        payload = {"schema": schema_str}
        resp = requests.post(f"{self.url}/subjects/{subject}/versions", json=payload, timeout=10)
        resp.raise_for_status()
        return int(resp.json()["id"])

    def decode(self, payload: bytes) -> DecodedAvro:
        if len(payload) < 5 or payload[0] != 0:
            raise ValueError("Not Confluent Avro payload (missing magic byte).")
        schema_id = int.from_bytes(payload[1:5], "big", signed=False)
        schema = self.get_schema(schema_id)
        bio = io.BytesIO(payload[5:])
        record = schemaless_reader(bio, schema)
        return DecodedAvro(schema_id=schema_id, record=record)

    def encode(self, schema_id: int, record: dict[str, Any]) -> bytes:
        schema = self.get_schema(schema_id)
        bio = io.BytesIO()
        bio.write(b"\x00")
        bio.write(int(schema_id).to_bytes(4, "big", signed=False))
        schemaless_writer(bio, schema, record)
        return bio.getvalue()

