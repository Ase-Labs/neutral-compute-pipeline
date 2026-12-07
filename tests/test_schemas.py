import pytest

from neutral_pipeline.errors import PipelineValidationError
from neutral_pipeline.schemas import infer_outputs


def d(shape, dtype="float32"):
    return {"shape": list(shape), "dtype": dtype}


def test_matmul_schema():
    assert infer_outputs("matmul", [d((3, 4)), d((4, 5))]) == [
        {"shape": [3, 5], "dtype": "float32"}
    ]


def test_topk_schema():
    assert infer_outputs("topk", [d((3, 7))], {"k": 2}) == [
        {"shape": [3, 2], "dtype": "float32"},
        {"shape": [3, 2], "dtype": "int64"},
    ]


def test_invalid_matmul_rejected():
    with pytest.raises(PipelineValidationError):
        infer_outputs("matmul", [d((3, 4)), d((3, 5))])
