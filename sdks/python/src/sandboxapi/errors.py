"""Structured exception hierarchy for the SandboxAPI Python SDK.

Four outcomes are kept strictly separate:
1. Bad local input (`InvalidRequestError`): nothing was sent.
2. Definite API rejection (`APIError` and its status/code-family subclasses).
3. No usable answer (`UnknownOutcomeError`, `ResponseError`, `CancelledError`,
   `RequestTimeoutError`). Check `dispatched`: when it is True the request may
   have run and been billed, so never replay it automatically. When it is False
   the request was not sent.
4. Normal program failure (`ExecutionResult.ok is False` / `exit_code != 0`),
   which is returned as a result rather than raised.
"""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from .models import ExecutionResult, QuotaInfo, ResponseMeta


class SandboxError(Exception):
    """Base exception for all SandboxAPI SDK errors.

    `dispatched` is False only when the request was certainly not sent.
    `request_id` (X-Request-ID) identifies the response for support;
    `account_request_id` (X-Account-Request-ID) is the Direct account's own record.
    """

    dispatched: bool = True
    request_id: str | None = None
    account_request_id: str | None = None
    known_job_id: str | None = None
    known_session_id: str | None = None

    def __str__(self) -> str:
        text = super().__str__()
        return f"{text} (request_id: {self.request_id})" if self.request_id else text


class InvalidRequestError(SandboxError, ValueError):
    """A local argument or configuration problem, found before anything was sent."""

    dispatched = False


class APIError(SandboxError):
    """Definite HTTP 4xx/5xx rejection returned by SandboxAPI or its gateway."""

    def __init__(
        self,
        status: int,
        code: str,
        *,
        message: str = "",
        reason: str | None = None,
        field: str | None = None,
        retry_after: float | None = None,
        retry_after_raw: str | None = None,
        request_id: str | None = None,
        meta: ResponseMeta | None = None,
    ) -> None:
        # Keep str(error) concise and free of arbitrary reflected server prose.
        super().__init__(f"SandboxAPI HTTP {status}: {code}")
        self.status = status
        self.code = code
        self.message = message
        self.reason = reason
        self.field = field
        self.retry_after = retry_after
        self.retry_after_raw = retry_after_raw
        self.request_id = request_id
        self.account_request_id = meta.account_request_id if meta is not None else None
        self.meta = meta

    @property
    def quota(self) -> QuotaInfo | None:
        return self.meta.quota if self.meta is not None else None


class ValidationError(APIError):
    """HTTP 400 validation, schema, language, or package-policy rejection."""


class AuthenticationError(APIError):
    """HTTP 401 missing, malformed, revoked, or expired API credentials."""


class PermissionDeniedError(APIError):
    """HTTP 403 tier entitlement, key-scope, or network/session denial."""


class NotFoundError(APIError):
    """HTTP 404 or 410: missing endpoint, job or workspace file, or a missing or expired session."""


class ExecutionTimeoutError(APIError):
    """HTTP 408 execution or package-installation timeout.

    `result` holds the partial output, id and timing of a run that hit its time
    limit (code EXECUTION_TIMEOUT). It is None for other 408 responses.
    """

    def __init__(
        self,
        status: int,
        code: str,
        *,
        result: ExecutionResult | None = None,
        **kwargs: Any,
    ) -> None:
        super().__init__(status, code, **kwargs)
        self.result = result


class ConflictError(APIError):
    """HTTP 409 conflict (e.g., CANNOT_CANCEL, SESSION_NOT_QUIESCENT, ALREADY_CREATED)."""


class PayloadTooLargeError(APIError):
    """HTTP 413 payload, single-file, or aggregate session storage limit exceeded."""


class RateLimitError(APIError):
    """HTTP 429 burst rate limit, monthly/key quota, or session/install cap reached."""


class ServiceUnavailableError(APIError):
    """HTTP 503 capacity saturation, safety quarantine, or unavailable subsystem."""


class UnknownOutcomeError(SandboxError):
    """The SDK got no usable answer, so it cannot say how the request ended.

    When `dispatched` is True, SandboxAPI may have run or billed the request: never
    resubmit billable work automatically. When it is False, the request was not sent.
    `status` is the HTTP status if response headers did arrive. After HTTP 502, 504 or 52x
    from a gateway, `server_message` holds its cleaned-up text, if any.
    """

    def __init__(
        self,
        message: str,
        *,
        phase: str = "request",
        known_job_id: str | None = None,
        known_session_id: str | None = None,
        cause: BaseException | None = None,
        dispatched: bool = True,
        status: int | None = None,
        server_message: str = "",
    ) -> None:
        super().__init__(message)
        self.phase = phase
        self.known_job_id = known_job_id
        self.known_session_id = known_session_id
        self.cause = cause
        self.dispatched = dispatched
        self.status = status
        self.server_message = server_message


class ResponseError(UnknownOutcomeError):
    """Server returned malformed, truncated, mismatched, or oversized response data."""


class CancelledError(UnknownOutcomeError, OSError):
    """Caller cancelled the request; if `dispatched` is True, completion is unknown."""


class RequestTimeoutError(UnknownOutcomeError, TimeoutError):
    """Client elapsed deadline expired before a complete response arrived."""


class UnsupportedFeatureError(SandboxError):
    """Target server does not support an explicitly requested optional feature."""

    def __init__(
        self,
        message: str,
        *,
        feature: str,
        session_id: str | None = None,
        cleanup: str | None = None,
    ) -> None:
        super().__init__(message)
        self.feature = feature
        self.session_id = session_id
        self.known_session_id = session_id
        self.cleanup = cleanup


_STATUS_CLASS_MAP: dict[int, type[APIError]] = {
    400: ValidationError,
    401: AuthenticationError,
    403: PermissionDeniedError,
    404: NotFoundError,
    408: ExecutionTimeoutError,
    409: ConflictError,
    410: NotFoundError,
    413: PayloadTooLargeError,
    429: RateLimitError,
    503: ServiceUnavailableError,
}

_CODE_CLASS_MAP: dict[str, type[APIError]] = {
    "VALIDATION_ERROR": ValidationError,
    "UNSUPPORTED_LANGUAGE": ValidationError,
    "CODE_TOO_LARGE": ValidationError,
    "STDIN_TOO_LARGE": ValidationError,
    "TIMEOUT_EXCEEDED": ValidationError,
    "INVALID_FILE_PATH": ValidationError,
    "BATCH_NETWORK_UNSUPPORTED": ValidationError,
    "MANAGER_NOT_SUPPORTED": ValidationError,
    "MANAGER_BETA_DISABLED": ValidationError,
    "PACKAGE_NOT_ALLOWED": ValidationError,
    "PACKAGE_NOT_FOUND": ValidationError,
    "TYPOSQUAT_SUSPECTED": ValidationError,
    "OSV_VULNERABILITY": ValidationError,
    "HASH_MISMATCH": ValidationError,
    "UNAUTHORIZED": AuthenticationError,
    "SESSIONS_FORBIDDEN": PermissionDeniedError,
    "NETWORK_ACCESS_FORBIDDEN": PermissionDeniedError,
    "KEY_SCOPE_FORBIDDEN": PermissionDeniedError,
    "NOT_FOUND": NotFoundError,
    "JOB_NOT_FOUND": NotFoundError,
    "SESSION_NOT_FOUND": NotFoundError,
    "FILE_NOT_FOUND": NotFoundError,
    "EXECUTION_TIMEOUT": ExecutionTimeoutError,
    "INSTALL_TIMEOUT": ExecutionTimeoutError,
    "CANNOT_CANCEL": ConflictError,
    "SESSION_NOT_QUIESCENT": ConflictError,
    "ALREADY_CREATED": ConflictError,
    "FILE_TOO_LARGE": PayloadTooLargeError,
    "SESSION_STORAGE_EXCEEDED": PayloadTooLargeError,
    "RATE_LIMITED": RateLimitError,
    "QUOTA_EXCEEDED": RateLimitError,
    "KEY_QUOTA_EXCEEDED": RateLimitError,
    "SESSION_CAPACITY_REACHED": RateLimitError,
    "SESSION_CREATE_RATE_LIMITED": RateLimitError,
    "SESSION_NETWORK_CONCURRENCY_LIMIT": RateLimitError,
    "INSTALL_RATE_LIMITED": RateLimitError,
    "SERVICE_UNAVAILABLE": ServiceUnavailableError,
    "NETWORK_UNAVAILABLE": ServiceUnavailableError,
    "PACKAGE_INSTALL_DISABLED": ServiceUnavailableError,
    "PACKAGE_CATALOG_UNAVAILABLE": ServiceUnavailableError,
    "SESSION_TERMINATED_FOR_SAFETY": ServiceUnavailableError,
    "ACCOUNT_UNAVAILABLE": ServiceUnavailableError,
}


def make_api_error(
    status: int,
    code: str,
    *,
    message: str = "",
    reason: str | None = None,
    field: str | None = None,
    retry_after: float | None = None,
    retry_after_raw: str | None = None,
    request_id: str | None = None,
    meta: ResponseMeta | None = None,
) -> APIError:
    """Instantiate the most specific APIError subclass for the response."""
    cls = _CODE_CLASS_MAP.get(code) or _STATUS_CLASS_MAP.get(status) or APIError
    return cls(
        status,
        code,
        message=message,
        reason=reason,
        field=field,
        retry_after=retry_after,
        retry_after_raw=retry_after_raw,
        request_id=request_id,
        meta=meta,
    )


@contextmanager
def error_context(
    meta: ResponseMeta | None = None,
    *,
    status: int | None = None,
    job_id: str | None = None,
    session_id: str | None = None,
) -> Iterator[None]:
    """Add the HTTP status and the ids needed for follow-up to every SDK error raised inside the block."""
    try:
        yield
    except SandboxError as err:
        if meta is not None and err.request_id is None:
            err.request_id = meta.request_id
            err.account_request_id = meta.account_request_id
        if isinstance(err, UnknownOutcomeError) and err.status is None:
            err.status = status
        err.known_job_id = err.known_job_id or job_id
        err.known_session_id = err.known_session_id or session_id
        raise
