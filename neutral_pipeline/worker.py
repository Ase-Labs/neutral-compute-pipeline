from __future__ import annotations

import os
import time
import traceback
from multiprocessing import Queue
from pathlib import Path
from typing import Any

import numpy as np

from .operations import execute_torch
from .shared_arrays import checksum_array, open_descriptor


def _memory_snapshot(torch, backend: str, device_index: int | None) -> dict[str, Any]:
    if backend != "cuda":
        return {"allocated_bytes": 0, "reserved_bytes": 0, "free_bytes": None, "total_bytes": None}
    free_bytes, total_bytes = torch.cuda.mem_get_info(device_index)
    return {
        "allocated_bytes": int(torch.cuda.memory_allocated(device_index)),
        "reserved_bytes": int(torch.cuda.memory_reserved(device_index)),
        "free_bytes": int(free_bytes),
        "total_bytes": int(total_bytes),
    }


def worker_main(
    worker_id: str,
    backend: str,
    device_index: int | None,
    job_queue: Queue,
    result_queue: Queue,
    config: dict[str, Any],
    log_path: str,
) -> None:
    from .logging_utils import configure_logging

    logger = configure_logging(Path(log_path), f"neutral_pipeline.worker.{worker_id}")
    try:
        import torch

        torch.set_grad_enabled(False)
        if backend == "cuda":
            if not torch.cuda.is_available():
                raise RuntimeError("torch.cuda.is_available() is false")
            count = torch.cuda.device_count()
            if device_index is None or device_index >= count:
                raise RuntimeError(f"CUDA device {device_index} unavailable; detected {count} device(s)")
            torch.cuda.set_device(device_index)
            try:
                torch.cuda.set_per_process_memory_fraction(
                    float(config["cuda_memory_fraction"]), device=device_index
                )
            except Exception as exc:
                logger.warning("Could not set CUDA memory fraction: %s", exc)
            device = torch.device(f"cuda:{device_index}")
            stream = torch.cuda.Stream(device=device)
            if bool(config.get("cuda_warmup", True)):
                with torch.cuda.stream(stream):
                    x = torch.ones((256, 256), device=device, dtype=torch.float32)
                    _ = x @ x
                stream.synchronize()
                del x
        else:
            device = torch.device("cpu")
            stream = None
            torch.set_num_threads(max(1, min(4, os.cpu_count() or 1)))

        ready = {
            "kind": "worker_ready",
            "worker_id": worker_id,
            "backend": backend,
            "device_index": device_index,
            "pid": os.getpid(),
            "torch_version": str(torch.__version__),
            "device_name": (
                torch.cuda.get_device_name(device_index) if backend == "cuda" else "CPU"
            ),
            "memory": _memory_snapshot(torch, backend, device_index),
        }
        result_queue.put(ready)
        logger.info("Worker ready: %s", ready)
    except Exception as exc:
        result_queue.put(
            {
                "kind": "worker_failed",
                "worker_id": worker_id,
                "error": f"{type(exc).__name__}: {exc}",
                "traceback": traceback.format_exc(),
            }
        )
        logger.exception("Worker initialization failed")
        raise SystemExit(2)

    while True:
        job = job_queue.get()
        if job is None:
            break
        job_id = str(job.get("job_id", ""))
        started = time.perf_counter()
        opened = []
        try:
            input_arrays = [open_descriptor(desc) for desc in job["inputs"]]
            output_arrays = [open_descriptor(desc) for desc in job["outputs"]]
            opened.extend(input_arrays)
            opened.extend(output_arrays)

            for item in input_arrays:
                expected = item.descriptor.get("checksum")
                actual = checksum_array(item.array, str(config["checksum_algorithm"]))
                if expected != actual:
                    raise RuntimeError(
                        f"Input checksum mismatch for {item.descriptor.get('name')}: {expected} != {actual}"
                    )

            torch_inputs = []
            if backend == "cuda":
                free_bytes, _ = torch.cuda.mem_get_info(device_index)
                if int(job["estimated_bytes"]) > int(free_bytes * 0.90):
                    raise RuntimeError(
                        f"Job estimate {job['estimated_bytes']} exceeds safe free VRAM {int(free_bytes * 0.90)}"
                    )
                with torch.cuda.stream(stream):
                    for item in input_arrays:
                        torch_inputs.append(torch.from_numpy(item.array).to(device=device, non_blocking=False))
                    torch_outputs = execute_torch(job["operation"], torch_inputs, job.get("options", {}))
                stream.synchronize()
            else:
                for item in input_arrays:
                    torch_inputs.append(torch.from_numpy(item.array).to(device=device))
                torch_outputs = execute_torch(job["operation"], torch_inputs, job.get("options", {}))

            if len(torch_outputs) != len(output_arrays):
                raise RuntimeError(
                    f"Operation returned {len(torch_outputs)} outputs, expected {len(output_arrays)}"
                )

            output_checksums: list[str] = []
            for tensor, target in zip(torch_outputs, output_arrays):
                value = tensor.detach().to("cpu").contiguous().numpy()
                if value.shape != target.array.shape or value.dtype != target.array.dtype:
                    raise RuntimeError(
                        f"Output mismatch: produced {value.shape}/{value.dtype}, "
                        f"expected {target.array.shape}/{target.array.dtype}"
                    )
                target.array[...] = value
                output_checksums.append(checksum_array(target.array, str(config["checksum_algorithm"])))

            if backend == "cuda":
                torch.cuda.synchronize(device_index)

            elapsed = time.perf_counter() - started
            result_queue.put(
                {
                    "kind": "job_result",
                    "job_id": job_id,
                    "worker_id": worker_id,
                    "ok": True,
                    "runtime_seconds": elapsed,
                    "output_checksums": output_checksums,
                    "memory": _memory_snapshot(torch, backend, device_index),
                }
            )
        except Exception as exc:
            result_queue.put(
                {
                    "kind": "job_result",
                    "job_id": job_id,
                    "worker_id": worker_id,
                    "ok": False,
                    "runtime_seconds": time.perf_counter() - started,
                    "error": f"{type(exc).__name__}: {exc}",
                    "traceback": traceback.format_exc(),
                    "memory": _memory_snapshot(torch, backend, device_index),
                }
            )
            logger.exception("Job %s failed", job_id)
        finally:
            for item in opened:
                try:
                    item.close()
                except Exception:
                    pass

    logger.info("Worker stopped")
