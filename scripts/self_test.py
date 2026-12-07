from pathlib import Path
import sys
import numpy as np

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from neutral_pipeline.client import NeutralPipelineClient

client = NeutralPipelineClient(ROOT / "config.json", client_id="self-test")
print("ping:", client.ping())
status = client.status()
print("status:", status)
workers = status.get("scheduler", {}).get("workers", {})
not_ready = {worker_id: state for worker_id, state in workers.items() if not state.get("ready")}
if not_ready:
    raise RuntimeError(f"Not all configured workers are ready: {not_ready}")
if not workers:
    raise RuntimeError("No configured worker found")

a = np.arange(12, dtype=np.float32).reshape(3, 4)
b = np.arange(20, dtype=np.float32).reshape(4, 5)
for worker_id in workers:
    value, meta = client.execute("matmul", a, b, worker_id=worker_id, return_metadata=True)
    np.testing.assert_allclose(value, a @ b, rtol=1e-5, atol=1e-5)
    if meta.get("worker_id") != worker_id:
        raise RuntimeError(f"Requested {worker_id}, received {meta.get('worker_id')}")
    print(f"matmul {worker_id}: OK", value.shape, meta)

values, indices = client.execute("topk", a @ b, options={"k": 2})
assert values.shape == indices.shape == (3, 2)
print("topk auto-scheduler: OK", values.shape)
print("SELF-TEST PASSED")
