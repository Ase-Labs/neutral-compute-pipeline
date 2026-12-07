from __future__ import annotations

import os
import signal
import subprocess
import sys
import time
from pathlib import Path

import numpy as np
import pytest

from neutral_pipeline.client import NeutralPipelineClient
from neutral_pipeline.errors import PipelineUnavailable


ROOT = Path(__file__).resolve().parents[1]
CONFIG = ROOT / "tests" / "config_test.json"


def wait_online(timeout=20.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            client = NeutralPipelineClient(CONFIG, client_id="pytest")
            if client.ping():
                status = client.status()
                workers = status.get("scheduler", {}).get("workers", {})
                if any(state.get("ready") for state in workers.values()):
                    return client
        except Exception:
            pass
        time.sleep(0.1)
    raise RuntimeError("test pipeline did not come online with a ready worker")


def test_service_roundtrip():
    process = subprocess.Popen(
        [sys.executable, str(ROOT / "run_pipeline.py"), "--config", str(CONFIG)],
        cwd=ROOT,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    try:
        client = wait_online()
        status = client.status()
        assert status["scheduler"]["workers"]["cpu0"]["ready"] is True

        a = np.arange(12, dtype=np.float32).reshape(3, 4)
        b = np.arange(20, dtype=np.float32).reshape(4, 5)
        result, meta = client.execute("matmul", a, b, return_metadata=True)
        np.testing.assert_allclose(result, a @ b)
        assert meta["worker_id"] == "cpu0"

        values, indices = client.execute("topk", result, options={"k": 2})
        np.testing.assert_array_equal(values, np.sort(result, axis=-1)[:, -2:][:, ::-1])
        assert indices.dtype == np.int64

        np.testing.assert_array_equal(client.execute("copy", a), a)
        np.testing.assert_allclose(client.execute("add", a, a), a + a)
        np.testing.assert_allclose(client.execute("multiply", a, a), a * a)
        np.testing.assert_allclose(client.execute("row_norm", a), np.linalg.norm(a, axis=-1))
        np.testing.assert_allclose(
            client.execute("reduce_mean", a, options={"axis": 1, "keepdims": True}),
            np.mean(a, axis=1, keepdims=True),
        )

        x = np.arange(15, dtype=np.float32).reshape(5, 3)
        y = np.arange(12, dtype=np.float32).reshape(4, 3)
        expected_l2 = np.sqrt(np.sum((x[:, None, :] - y[None, :, :]) ** 2, axis=-1))
        np.testing.assert_allclose(client.execute("pairwise_l2", x, y), expected_l2, rtol=1e-5, atol=1e-5)
        xn = x / np.maximum(np.linalg.norm(x, axis=-1, keepdims=True), 1e-12)
        yn = y / np.maximum(np.linalg.norm(y, axis=-1, keepdims=True), 1e-12)
        np.testing.assert_allclose(client.execute("cosine_matrix", x, y), xn @ yn.T, rtol=1e-5, atol=1e-5)

        from concurrent.futures import ThreadPoolExecutor

        def parallel_job(index):
            c = NeutralPipelineClient(CONFIG, client_id=f"parallel-{index}")
            value = c.execute("matmul", a + index, b)
            return value

        with ThreadPoolExecutor(max_workers=4) as pool:
            parallel = list(pool.map(parallel_job, range(4)))
        for index, value in enumerate(parallel):
            np.testing.assert_allclose(value, (a + index) @ b)

        before = client.status()["scheduler"]["workers"]["cpu0"]
        worker_pid = int(before["pid"])
        os.kill(worker_pid, signal.SIGTERM)
        deadline = time.monotonic() + 15.0
        restarted = None
        while time.monotonic() < deadline:
            state = client.status()["scheduler"]["workers"]["cpu0"]
            if state.get("ready") and int(state.get("pid", worker_pid)) != worker_pid:
                restarted = state
                break
            time.sleep(0.2)
        assert restarted is not None
        assert int(restarted.get("restarts", 0)) >= 1
        np.testing.assert_allclose(client.execute("matmul", a, b), a @ b)

        assert client.shutdown() is True
        process.wait(timeout=10)
        assert process.returncode == 0
    finally:
        if process.poll() is None:
            process.terminate()
            process.wait(timeout=10)
