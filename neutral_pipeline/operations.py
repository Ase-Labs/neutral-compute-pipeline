from __future__ import annotations

from typing import Any



def execute_torch(operation: str, inputs: list[Any], options: dict[str, Any]) -> list[Any]:
    import torch

    if operation == "copy":
        return [inputs[0].clone()]
    if operation == "matmul":
        return [torch.matmul(inputs[0], inputs[1])]
    if operation == "add":
        return [torch.add(inputs[0], inputs[1])]
    if operation == "multiply":
        return [torch.multiply(inputs[0], inputs[1])]
    if operation == "row_norm":
        return [torch.linalg.vector_norm(inputs[0], ord=2, dim=-1)]
    if operation == "reduce_mean":
        axis = int(options.get("axis", -1))
        keepdims = bool(options.get("keepdims", False))
        value = torch.mean(inputs[0], dim=axis, keepdim=keepdims)
        if value.ndim == 0:
            value = value.reshape(1)
        return [value]
    if operation == "pairwise_l2":
        return [torch.cdist(inputs[0], inputs[1], p=2.0)]
    if operation == "cosine_matrix":
        eps = float(options.get("eps", 1e-12))
        left = torch.nn.functional.normalize(inputs[0], p=2.0, dim=-1, eps=eps)
        right = torch.nn.functional.normalize(inputs[1], p=2.0, dim=-1, eps=eps)
        return [left @ right.transpose(0, 1)]
    if operation == "topk":
        values, indices = torch.topk(
            inputs[0],
            k=int(options.get("k", 1)),
            dim=-1,
            largest=bool(options.get("largest", True)),
            sorted=bool(options.get("sorted", True)),
        )
        return [values, indices.to(torch.int64)]
    raise ValueError(f"Unsupported operation: {operation}")
