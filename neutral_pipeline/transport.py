from __future__ import annotations

import os
import time
from multiprocessing.connection import Client, Listener
from pathlib import Path
from typing import Any

from .config import PipelineConfig


def address_for(config: PipelineConfig) -> tuple[Any, str]:
    if os.name == "nt":
        return config.pipe_name, "AF_PIPE"
    return str(config.socket_path), "AF_UNIX"


def prepare_listener(config: PipelineConfig, authkey: bytes) -> Listener:
    address, family = address_for(config)
    if family == "AF_UNIX":
        socket_path = Path(address)
        socket_path.parent.mkdir(parents=True, exist_ok=True)
        try:
            socket_path.unlink()
        except FileNotFoundError:
            pass
    return Listener(
        address=address,
        family=family,
        backlog=max(8, config.max_total_pending + 4),
        authkey=authkey,
    )


def connect(config: PipelineConfig, authkey: bytes, timeout_seconds: float = 5.0):
    address, family = address_for(config)
    deadline = time.monotonic() + timeout_seconds
    last_error = None
    while True:
        try:
            return Client(address=address, family=family, authkey=authkey)
        except OSError as exc:
            last_error = exc
            if time.monotonic() >= deadline:
                raise last_error
            time.sleep(0.025)


def cleanup_transport(config: PipelineConfig) -> None:
    if os.name != "nt":
        try:
            config.socket_path.unlink()
        except FileNotFoundError:
            pass
