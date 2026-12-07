from __future__ import annotations

import json
import os
from dataclasses import dataclass
from pathlib import Path
from typing import Any


@dataclass(frozen=True)
class WorkerSpec:
    worker_id: str
    backend: str
    device_index: int | None


@dataclass(frozen=True)
class PipelineConfig:
    root: Path
    protocol_version: int
    service_name: str
    pipe_name: str
    socket_path: Path
    auth_key_file: Path
    pid_file: Path
    log_file: Path
    python_executable: str
    workers: tuple[WorkerSpec, ...]
    max_pending_per_worker: int
    max_total_pending: int
    max_message_bytes: int
    max_job_bytes: int
    default_timeout_seconds: float
    worker_start_timeout_seconds: float
    worker_restart_limit: int
    cuda_memory_fraction: float
    cuda_warmup: bool
    checksum_algorithm: str


def _abs(root: Path, value: str) -> Path:
    p = Path(os.path.expandvars(value))
    return p if p.is_absolute() else root / p


def load_config(path: str | os.PathLike[str]) -> PipelineConfig:
    config_path = Path(path).resolve()
    raw: dict[str, Any] = json.loads(config_path.read_text(encoding="utf-8"))
    root = config_path.parent

    workers: list[WorkerSpec] = []
    for idx, entry in enumerate(raw.get("workers", [])):
        backend = str(entry.get("backend", "cuda")).lower().strip()
        if backend not in {"cuda", "cpu"}:
            raise ValueError(f"workers[{idx}].backend must be 'cuda' or 'cpu'")
        device_index = entry.get("device_index")
        if backend == "cuda":
            if not isinstance(device_index, int) or device_index < 0:
                raise ValueError(f"workers[{idx}].device_index must be a non-negative integer")
        else:
            device_index = None
        worker_id = str(entry.get("worker_id") or (f"gpu{device_index}" if backend == "cuda" else f"cpu{idx}"))
        workers.append(WorkerSpec(worker_id=worker_id, backend=backend, device_index=device_index))

    if not workers:
        raise ValueError("At least one worker must be configured")

    fraction = float(raw.get("cuda_memory_fraction", 0.80))
    if not 0.05 <= fraction <= 0.95:
        raise ValueError("cuda_memory_fraction must be between 0.05 and 0.95")

    return PipelineConfig(
        root=root,
        protocol_version=int(raw.get("protocol_version", 1)),
        service_name=str(raw.get("service_name", "Neutral Compute Pipeline")),
        pipe_name=str(raw.get("pipe_name", r"\\.\pipe\neutral_compute_pipeline")),
        socket_path=_abs(root, str(raw.get("socket_path", "state/neutral_compute_pipeline.sock"))),
        auth_key_file=_abs(root, str(raw.get("auth_key_file", "state/auth.key"))),
        pid_file=_abs(root, str(raw.get("pid_file", "state/pipeline.pid"))),
        log_file=_abs(root, str(raw.get("log_file", "logs/pipeline.log"))),
        python_executable=os.path.expandvars(str(raw.get("python_executable", ""))).strip(),
        workers=tuple(workers),
        max_pending_per_worker=max(1, int(raw.get("max_pending_per_worker", 4))),
        max_total_pending=max(1, int(raw.get("max_total_pending", 32))),
        max_message_bytes=max(4096, int(raw.get("max_message_bytes", 1_048_576))),
        max_job_bytes=max(1_048_576, int(raw.get("max_job_bytes", 12_884_901_888))),
        default_timeout_seconds=max(1.0, float(raw.get("default_timeout_seconds", 300.0))),
        worker_start_timeout_seconds=max(1.0, float(raw.get("worker_start_timeout_seconds", 45.0))),
        worker_restart_limit=max(0, int(raw.get("worker_restart_limit", 3))),
        cuda_memory_fraction=fraction,
        cuda_warmup=bool(raw.get("cuda_warmup", True)),
        checksum_algorithm=str(raw.get("checksum_algorithm", "blake2b-128")),
    )
