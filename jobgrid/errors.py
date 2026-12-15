"""Exception types shared by the store, HTTP server, worker and CLI."""

from __future__ import annotations

from typing import Optional


class JobGridError(Exception):
    """Base class for errors that are shown as a one-line ``jobgrid:`` message."""


class ValidationError(JobGridError):
    """Raised for invalid input values such as names, JSON bodies or durations."""


class StorageError(JobGridError):
    """Raised for database I/O, lock, corruption and schema problems."""


class JobNotFound(JobGridError):
    """Raised when a job id does not exist."""

    def __init__(self, job_id: int) -> None:
        super().__init__("job {} not found".format(job_id))
        self.job_id = job_id


class ConflictError(JobGridError):
    """Raised when a lease operation does not match the current owner or state."""


class RemoteError(JobGridError):
    """Raised by the worker when the HTTP server cannot be reached or answers badly."""

    def __init__(self, message: str, status: Optional[int] = None, code: Optional[str] = None):
        super().__init__(message)
        self.status = status
        self.code = code
