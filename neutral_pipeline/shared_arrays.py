from __future__ import annotations

import hashlib
from dataclasses import dataclass
from multiprocessing import shared_memory
from typing import Any, Iterable

import numpy as np

from .errors import PipelineValidationError


ALLOWED_DTYPES = {
    "float16",
    "float32",
    "float64",
    "int32",
    "int64",
    "uint8",
    "bool",
}


def normalize_array(value: Any) -> np.ndarray:
    array = np.asarray(value)
    if str(array.dtype) not in ALLOWED_DTYPES:
        raise PipelineValidationError(f"Unsupported dtype: {array.dtype}")
    if array.size == 0:
        raise PipelineValidationError("Zero-sized arrays are not supported")
    if not array.flags.c_contiguous:
        array = np.ascontiguousarray(array)
    return array


def checksum_array(array: np.ndarray, algorithm: str = "blake2b-128") -> str:
    if algorithm != "blake2b-128":
        raise PipelineValidationError(f"Unsupported checksum algorithm: {algorithm}")
    contiguous = np.ascontiguousarray(array)
    digest = hashlib.blake2b(contiguous.view(np.uint8), digest_size=16)
    return digest.hexdigest()


@dataclass
class SharedArray:
    shm: shared_memory.SharedMemory
    array: np.ndarray
    descriptor: dict[str, Any]
    owner: bool

    def close(self) -> None:
        self.array = np.empty((1,), dtype=np.uint8)
        self.shm.close()

    def unlink(self) -> None:
        if self.owner:
            try:
                self.shm.unlink()
            except FileNotFoundError:
                pass


def create_from_array(value: Any, checksum_algorithm: str) -> SharedArray:
    array = normalize_array(value)
    shm = shared_memory.SharedMemory(create=True, size=array.nbytes)
    view = np.ndarray(array.shape, dtype=array.dtype, buffer=shm.buf)
    view[...] = array
    descriptor = {
        "name": shm.name,
        "shape": list(array.shape),
        "dtype": str(array.dtype),
        "nbytes": int(array.nbytes),
        "checksum": checksum_array(view, checksum_algorithm),
    }
    return SharedArray(shm=shm, array=view, descriptor=descriptor, owner=True)


def create_empty(shape: Iterable[int], dtype: str, checksum_algorithm: str) -> SharedArray:
    shape_tuple = tuple(int(x) for x in shape)
    if not shape_tuple or any(x <= 0 for x in shape_tuple):
        raise PipelineValidationError(f"Invalid output shape: {shape_tuple}")
    np_dtype = np.dtype(dtype)
    if str(np_dtype) not in ALLOWED_DTYPES:
        raise PipelineValidationError(f"Unsupported output dtype: {dtype}")
    nbytes = int(np.prod(shape_tuple, dtype=np.int64)) * np_dtype.itemsize
    shm = shared_memory.SharedMemory(create=True, size=nbytes)
    view = np.ndarray(shape_tuple, dtype=np_dtype, buffer=shm.buf)
    view.fill(0)
    descriptor = {
        "name": shm.name,
        "shape": list(shape_tuple),
        "dtype": str(np_dtype),
        "nbytes": nbytes,
        "checksum": None,
    }
    return SharedArray(shm=shm, array=view, descriptor=descriptor, owner=True)


def open_descriptor(descriptor: dict[str, Any]) -> SharedArray:
    try:
        shape = tuple(int(x) for x in descriptor["shape"])
        dtype = np.dtype(descriptor["dtype"])
        expected_nbytes = int(descriptor["nbytes"])
        name = str(descriptor["name"])
    except Exception as exc:
        raise PipelineValidationError(f"Invalid shared-memory descriptor: {exc}") from exc
    if not shape or any(x <= 0 for x in shape):
        raise PipelineValidationError(f"Invalid shared-memory shape: {shape}")
    actual_nbytes = int(np.prod(shape, dtype=np.int64)) * dtype.itemsize
    if actual_nbytes != expected_nbytes:
        raise PipelineValidationError(
            f"Descriptor byte count mismatch: expected {expected_nbytes}, computed {actual_nbytes}"
        )
    shm = shared_memory.SharedMemory(name=name, create=False)
    if shm.size < actual_nbytes:
        shm.close()
        raise PipelineValidationError(
            f"Shared memory {name} is too small: {shm.size} < {actual_nbytes}"
        )
    array = np.ndarray(shape, dtype=dtype, buffer=shm.buf)
    return SharedArray(shm=shm, array=array, descriptor=descriptor, owner=False)
