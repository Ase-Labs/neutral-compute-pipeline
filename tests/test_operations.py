import numpy as np
import torch

from neutral_pipeline.operations import execute_torch


def test_cpu_operations():
    a = torch.arange(12, dtype=torch.float32).reshape(3, 4)
    b = torch.arange(20, dtype=torch.float32).reshape(4, 5)
    out = execute_torch("matmul", [a, b], {})[0]
    np.testing.assert_allclose(out.numpy(), a.numpy() @ b.numpy())

    values, indices = execute_torch("topk", [out], {"k": 2})
    assert values.shape == indices.shape == (3, 2)
    assert indices.dtype == torch.int64
