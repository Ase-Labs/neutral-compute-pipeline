from __future__ import annotations

import os
import subprocess
import sys
import time
from pathlib import Path

from .client import NeutralPipelineClient
from .config import load_config
from .errors import PipelineUnavailable


def _python_executable(config_path: Path) -> str:
    config = load_config(config_path)
    candidate = config.python_executable
    if candidate and Path(candidate).exists():
        return candidate
    return sys.executable


def is_running(config_path: Path) -> bool:
    try:
        return NeutralPipelineClient(config_path).ping()
    except Exception:
        return False


def start_background(config_path: str | os.PathLike[str]) -> int:
    config_path = Path(config_path).resolve()
    if is_running(config_path):
        print("Neutral Compute Pipeline is already running.")
        return 0
    root = config_path.parent
    log_path = root / "logs" / "launcher.log"
    log_path.parent.mkdir(parents=True, exist_ok=True)
    command = [
        _python_executable(config_path),
        str(root / "run_pipeline.py"),
        "--config",
        str(config_path),
    ]
    kwargs = {
        "cwd": str(root),
        "stdin": subprocess.DEVNULL,
        "stdout": open(log_path, "ab", buffering=0),
        "stderr": subprocess.STDOUT,
    }
    if os.name == "nt":
        kwargs["creationflags"] = subprocess.DETACHED_PROCESS | subprocess.CREATE_NEW_PROCESS_GROUP
    else:
        kwargs["start_new_session"] = True
    subprocess.Popen(command, **kwargs)
    deadline = time.monotonic() + load_config(config_path).worker_start_timeout_seconds + 10.0
    last_status = None
    while time.monotonic() < deadline:
        if is_running(config_path):
            last_status = NeutralPipelineClient(config_path).status()
            workers = last_status.get("scheduler", {}).get("workers", {})
            ready = [worker_id for worker_id, state in workers.items() if state.get("ready")]
            if ready:
                print(f"Neutral Compute Pipeline started. Ready workers: {', '.join(ready)}")
                return 0
        time.sleep(0.25)
    if last_status is not None:
        workers = last_status.get("scheduler", {}).get("workers", {})
        failed = {wid: state.get("error") for wid, state in workers.items() if state.get("failed")}
        print(f"Pipeline is online, but no worker became ready. Worker errors: {failed}")
    else:
        print(f"Pipeline did not become reachable. See {log_path}")
    return 1


def stop_background(config_path: str | os.PathLike[str]) -> int:
    config_path = Path(config_path).resolve()
    try:
        NeutralPipelineClient(config_path).shutdown()
        print("Neutral Compute Pipeline is stopping.")
        return 0
    except PipelineUnavailable:
        print("Neutral Compute Pipeline is not running.")
        return 0


def print_status(config_path: str | os.PathLike[str]) -> int:
    config_path = Path(config_path).resolve()
    try:
        status = NeutralPipelineClient(config_path).status()
    except PipelineUnavailable as exc:
        print(f"OFFLINE: {exc}")
        return 1
    print(f"ONLINE  PID={status.get('pid')}  uptime={status.get('uptime_seconds', 0):.1f}s")
    scheduler = status.get("scheduler", {})
    print(f"queued={scheduler.get('queued_total', 0)} pending={scheduler.get('pending_total', 0)}")
    for worker_id, state in scheduler.get("workers", {}).items():
        memory = state.get("memory") or {}
        print(
            f"{worker_id}: ready={state.get('ready')} failed={state.get('failed')} "
            f"queue={state.get('queue_depth')} device={state.get('device_name')} "
            f"reserved={memory.get('reserved_bytes')} free={memory.get('free_bytes')}"
        )
    return 0
