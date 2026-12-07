class PipelineError(RuntimeError):
    """Base exception for the neutral compute pipeline."""


class PipelineUnavailable(PipelineError):
    """The background service cannot be reached."""


class PipelineRemoteError(PipelineError):
    """The service or a worker rejected or failed a request."""


class PipelineTimeout(PipelineError):
    """A request exceeded its deadline."""


class PipelineValidationError(PipelineError, ValueError):
    """A request, array, shape, or option is invalid."""
