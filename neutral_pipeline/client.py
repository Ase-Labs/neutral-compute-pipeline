from __future__ import annotations

import getpass
import os
import socket
from pathlib import Path
from typing import Any, Iterable

import numpy as np

from .config import PipelineConfig, load_config
from .errors import (
    PipelineRemoteError,
    PipelineTimeout,
    PipelineUnavailable,
    PipelineValidationError,
)
from .protocol import PROTOCOL_VERSION, recv_message, request_id, send_message
from .schemas import infer_outputs
from .security import ensure_auth_key
from .shared_arrays import checksum_array, create_empty, create_from_array
from .transport import connect


class NeutralPipelineClient:
    def __init__(self, config_path: str | os.PathLike[str] | None = None, client_id: str | None = None):
        if config_path is None:
            config_path = Path(__file__).resolve().parents[1] / "config.json"
        self.config: PipelineConfig = load_config(config_path)
        if self.config.protocol_version != PROTOCOL_VERSION:
            raise PipelineValidationError(
                f"Configured protocol_version {self.config.protocol_version} does not match implementation {PROTOCOL_VERSION}"
            )
        self.authkey = ensure_auth_key(self.config.auth_key_file)
        self.client_id = client_id or f"{socket.gethostname()}:{getpass.getuser()}:{os.getpid()}"

    def _request(self, action: str, **fields: Any) -> dict[str, Any]:
        req_id = request_id()
        message = {
            "protocol": PROTOCOL_VERSION,
            "request_id": req_id,
            "action": action,
            "client_id": self.client_id,
            **fields,
        }
        try:
            conn = connect(self.config, self.authkey)
        except Exception as exc:
            raise PipelineUnavailable(f"Pipeline service is unavailable: {exc}") from exc
        try:
            send_message(conn, message)
            response = recv_message(conn, self.config.max_message_bytes)
        except Exception as exc:
            raise PipelineUnavailable(f"Pipeline connection failed: {exc}") from exc
        finally:
            conn.close()
        if response.get("request_id") != req_id:
            raise PipelineRemoteError("Mismatched response request_id")
        if not response.get("ok"):
            error = dict(response.get("error") or {})
            code = str(error.get("code", "remote_error"))
            message_text = str(error.get("message", "Unknown remote error"))
            if code == "timeout":
                raise PipelineTimeout(message_text)
            raise PipelineRemoteError(f"{code}: {message_text}")
        return response

    def ping(self) -> bool:
        return bool(self._request("ping").get("ok"))

    def status(self) -> dict[str, Any]:
        return self._request("status")

    def shutdown(self) -> bool:
        return bool(self._request("shutdown").get("stopping"))

    def execute(
        self,
        operation: str,
        *arrays: Any,
        options: dict[str, Any] | None = None,
        timeout_seconds: float | None = None,
        worker_id: str | None = None,
        return_metadata: bool = False,
    ):
        if not arrays:
            raise PipelineValidationError("At least one input array is required")
        options = dict(options or {})
        timeout = float(timeout_seconds or self.config.default_timeout_seconds)
        shared_inputs = []
        shared_outputs = []
        try:
            for array in arrays:
                shared_inputs.append(create_from_array(array, self.config.checksum_algorithm))
            output_specs = infer_outputs(operation, [item.descriptor for item in shared_inputs], options)
            for spec in output_specs:
                shared_outputs.append(
                    create_empty(spec["shape"], spec["dtype"], self.config.checksum_algorithm)
                )
            response = self._request(
                "execute",
                operation=operation,
                options=options,
                inputs=[item.descriptor for item in shared_inputs],
                outputs=[item.descriptor for item in shared_outputs],
                timeout_seconds=timeout,
                worker_id=worker_id,
            )
            expected_checksums = list(response.get("output_checksums") or [])
            if len(expected_checksums) != len(shared_outputs):
                raise PipelineRemoteError("Worker returned an invalid checksum list")
            outputs: list[np.ndarray] = []
            for item, expected in zip(shared_outputs, expected_checksums):
                actual = checksum_array(item.array, self.config.checksum_algorithm)
                if expected != actual:
                    raise PipelineRemoteError(
                        f"Output checksum mismatch for {item.descriptor['name']}: {expected} != {actual}"
                    )
                outputs.append(item.array.copy())
            value: Any = outputs[0] if len(outputs) == 1 else tuple(outputs)
            if return_metadata:
                return value, {
                    "worker_id": response.get("worker_id"),
                    "runtime_seconds": response.get("runtime_seconds"),
                    "memory": response.get("memory"),
                }
            return value
        finally:
            for item in shared_inputs + shared_outputs:
                try:
                    item.close()
                finally:
                    item.unlink()

    def execute_with_local_fallback(self, operation: str, *arrays: Any, options: dict[str, Any] | None = None):
        try:
            return self.execute(operation, *arrays, options=options)
        except PipelineUnavailable:
            from .operations import execute_torch

            import torch

            normalized = [np.ascontiguousarray(np.asarray(value)) for value in arrays]
            descriptors = [
                {"shape": list(value.shape), "dtype": str(value.dtype)} for value in normalized
            ]
            infer_outputs(operation, descriptors, options or {})
            tensors = [torch.from_numpy(value) for value in normalized]
            outputs = execute_torch(operation, tensors, dict(options or {}))
            result = [item.detach().cpu().contiguous().numpy() for item in outputs]
            return result[0] if len(result) == 1 else tuple(result)
