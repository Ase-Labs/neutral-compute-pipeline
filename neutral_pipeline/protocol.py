from __future__ import annotations

import json
import uuid
from multiprocessing.connection import Connection
from typing import Any

from .errors import PipelineValidationError


PROTOCOL_VERSION = 1


def request_id() -> str:
    return uuid.uuid4().hex


def encode_message(message: dict[str, Any]) -> bytes:
    return json.dumps(message, separators=(",", ":"), ensure_ascii=False).encode("utf-8")


def decode_message(payload: bytes) -> dict[str, Any]:
    try:
        value = json.loads(payload.decode("utf-8"))
    except Exception as exc:
        raise PipelineValidationError(f"Invalid JSON message: {exc}") from exc
    if not isinstance(value, dict):
        raise PipelineValidationError("Protocol message must be a JSON object")
    return value


def send_message(conn: Connection, message: dict[str, Any]) -> None:
    conn.send_bytes(encode_message(message))


def recv_message(conn: Connection, max_bytes: int) -> dict[str, Any]:
    try:
        payload = conn.recv_bytes(maxlength=max_bytes)
    except OSError as exc:
        raise PipelineValidationError(f"Message exceeds limit or is malformed: {exc}") from exc
    return decode_message(payload)


def success(req_id: str, **fields: Any) -> dict[str, Any]:
    return {"protocol": PROTOCOL_VERSION, "request_id": req_id, "ok": True, **fields}


def failure(req_id: str, code: str, message: str, **fields: Any) -> dict[str, Any]:
    return {
        "protocol": PROTOCOL_VERSION,
        "request_id": req_id,
        "ok": False,
        "error": {"code": code, "message": message},
        **fields,
    }
