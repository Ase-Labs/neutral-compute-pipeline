from __future__ import annotations

from typing import Any

import numpy as np

from .errors import PipelineValidationError


SUPPORTED_OPERATIONS = (
    "copy",
    "matmul",
    "add",
    "multiply",
    "row_norm",
    "reduce_mean",
    "pairwise_l2",
    "cosine_matrix",
    "topk",
)


def _shape(desc: dict[str, Any]) -> tuple[int, ...]:
    return tuple(int(x) for x in desc["shape"])


def _dtype(desc: dict[str, Any]) -> str:
    return str(np.dtype(desc["dtype"]))


def _float_dtype(dtype: str) -> str:
    if dtype not in {"float16", "float32", "float64"}:
        raise PipelineValidationError(f"Operation requires floating point input, got {dtype}")
    return dtype


def infer_outputs(
    operation: str,
    inputs: list[dict[str, Any]],
    options: dict[str, Any] | None = None,
) -> list[dict[str, Any]]:
    options = dict(options or {})
    if operation not in SUPPORTED_OPERATIONS:
        raise PipelineValidationError(f"Unsupported operation: {operation}")

    if operation == "copy":
        if len(inputs) != 1:
            raise PipelineValidationError("copy requires exactly one input")
        return [{"shape": list(_shape(inputs[0])), "dtype": _dtype(inputs[0])}]

    if operation in {"add", "multiply"}:
        if len(inputs) != 2:
            raise PipelineValidationError(f"{operation} requires exactly two inputs")
        if _shape(inputs[0]) != _shape(inputs[1]) or _dtype(inputs[0]) != _dtype(inputs[1]):
            raise PipelineValidationError(f"{operation} requires equal shapes and dtypes")
        return [{"shape": list(_shape(inputs[0])), "dtype": _dtype(inputs[0])}]

    if operation == "matmul":
        if len(inputs) != 2:
            raise PipelineValidationError("matmul requires exactly two inputs")
        a, b = _shape(inputs[0]), _shape(inputs[1])
        if len(a) != 2 or len(b) != 2 or a[1] != b[0]:
            raise PipelineValidationError(f"matmul requires (M,K) x (K,N), got {a} x {b}")
        if _dtype(inputs[0]) != _dtype(inputs[1]):
            raise PipelineValidationError("matmul input dtypes must match")
        _float_dtype(_dtype(inputs[0]))
        return [{"shape": [a[0], b[1]], "dtype": _dtype(inputs[0])}]

    if operation == "row_norm":
        if len(inputs) != 1:
            raise PipelineValidationError("row_norm requires exactly one input")
        shape = _shape(inputs[0])
        if len(shape) < 2:
            raise PipelineValidationError("row_norm requires an input with at least two dimensions")
        _float_dtype(_dtype(inputs[0]))
        return [{"shape": list(shape[:-1]), "dtype": _dtype(inputs[0])}]

    if operation == "reduce_mean":
        if len(inputs) != 1:
            raise PipelineValidationError("reduce_mean requires exactly one input")
        shape = _shape(inputs[0])
        _float_dtype(_dtype(inputs[0]))
        axis = int(options.get("axis", -1))
        if axis < 0:
            axis += len(shape)
        if not 0 <= axis < len(shape):
            raise PipelineValidationError(f"reduce_mean axis out of range: {axis}")
        keepdims = bool(options.get("keepdims", False))
        out_shape = list(shape)
        if keepdims:
            out_shape[axis] = 1
        else:
            del out_shape[axis]
        if not out_shape:
            out_shape = [1]
        return [{"shape": out_shape, "dtype": _dtype(inputs[0])}]

    if operation in {"pairwise_l2", "cosine_matrix"}:
        if len(inputs) != 2:
            raise PipelineValidationError(f"{operation} requires exactly two inputs")
        a, b = _shape(inputs[0]), _shape(inputs[1])
        if len(a) != 2 or len(b) != 2 or a[1] != b[1]:
            raise PipelineValidationError(f"{operation} requires (M,D) and (N,D), got {a} and {b}")
        if _dtype(inputs[0]) != _dtype(inputs[1]):
            raise PipelineValidationError(f"{operation} input dtypes must match")
        _float_dtype(_dtype(inputs[0]))
        return [{"shape": [a[0], b[0]], "dtype": _dtype(inputs[0])}]

    if operation == "topk":
        if len(inputs) != 1:
            raise PipelineValidationError("topk requires exactly one input")
        shape = _shape(inputs[0])
        if not shape:
            raise PipelineValidationError("topk input must have at least one dimension")
        k = int(options.get("k", 1))
        if not 1 <= k <= shape[-1]:
            raise PipelineValidationError(f"topk k must be between 1 and {shape[-1]}")
        out_shape = list(shape)
        out_shape[-1] = k
        return [
            {"shape": out_shape, "dtype": _dtype(inputs[0])},
            {"shape": out_shape, "dtype": "int64"},
        ]

    raise AssertionError(operation)
