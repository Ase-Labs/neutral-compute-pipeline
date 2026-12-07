"""Neutral Compute Pipeline.

A standalone local background service for persistent CPU/GPU tensor execution.
The service is deliberately domain-neutral and has no knowledge of callers.
"""

from .client import NeutralPipelineClient
from .errors import (
    PipelineError,
    PipelineUnavailable,
    PipelineRemoteError,
    PipelineTimeout,
    PipelineValidationError,
)

__all__ = [
    "NeutralPipelineClient",
    "PipelineError",
    "PipelineUnavailable",
    "PipelineRemoteError",
    "PipelineTimeout",
    "PipelineValidationError",
]

__version__ = "0.1.2"
