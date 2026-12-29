"""Typed data models for SandboxAPI v1 REST responses (4.3.0+ with v4.4 session fields)."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Literal

InterpreterMode = Literal["fresh", "persistent"]
CleanupStatus = Literal["closed", "already_expired", "unconfirmed"]
StreamOutcomeKind = Literal[
    "stream_result",
    "stream_error",
    "api_error",
    "stream_incomplete",
    "stream_completion_unknown",
    "not_dispatched",
]


@dataclass(frozen=True)
class QuotaInfo:
    """Direct API X-Quota-* header snapshot (preserves 0 vs. absent None)."""

    limit: int | None = None
    remaining: int | None = None
    reset_at: int | None = None
    used: int | None = None

    @property
    def present(self) -> bool:
        return (
            self.limit is not None
            or self.remaining is not None
            or self.reset_at is not None
            or self.used is not None
        )


@dataclass(frozen=True)
class RateLimitInfo:
    """Per-minute X-RateLimit-* header snapshot."""

    limit: int | None = None
    remaining: int | None = None
    reset_at: int | None = None

    @property
    def present(self) -> bool:
        return self.limit is not None or self.remaining is not None or self.reset_at is not None


@dataclass(frozen=True)
class ResponseMeta:
    """HTTP response metadata attached to SDK results and APIError exceptions.

    `request_id` is the X-Request-ID that SandboxAPI sends on every response: quote it
    to support. `account_request_id` (X-Account-Request-ID) is only present on Direct
    API calls that use the account's allowance or change something.
    """

    request_id: str | None = None
    account_request_id: str | None = None
    retry_after: float | None = None
    retry_after_raw: str | None = None
    quota: QuotaInfo = field(default_factory=QuotaInfo)
    rate_limit: RateLimitInfo = field(default_factory=RateLimitInfo)


@dataclass(frozen=True)
class NetworkPolicy:
    """Controlled public HTTPS egress policy."""

    enabled: bool = False
    allowed_domains: tuple[str, ...] | None = None

    def to_payload(self) -> dict[str, Any]:
        payload: dict[str, Any] = {"enabled": bool(self.enabled)}
        if self.allowed_domains is not None:
            payload["allowed_domains"] = list(self.allowed_domains)
        return payload


@dataclass(frozen=True)
class InstallHintRequest:
    manager: str
    packages: tuple[str, ...]


@dataclass(frozen=True)
class InstallHint:
    package: str
    manager: str
    curl_example: str
    api_request: InstallHintRequest
    note: str


@dataclass(frozen=True)
class ExecutionRequest:
    language: str
    code: str
    timeout: int | None = None
    stdin: str | None = None
    network: NetworkPolicy | dict[str, Any] | None = None

    def to_payload(self) -> dict[str, Any]:
        payload: dict[str, Any] = {"language": self.language, "code": self.code}
        if self.timeout is not None:
            payload["timeout"] = self.timeout
        if self.stdin is not None:
            payload["stdin"] = self.stdin
        if self.network is not None:
            if isinstance(self.network, NetworkPolicy):
                payload["network"] = self.network.to_payload()
            elif isinstance(self.network, dict):
                net: dict[str, Any] = {"enabled": bool(self.network.get("enabled", False))}
                if "allowed_domains" in self.network and self.network["allowed_domains"] is not None:
                    net["allowed_domains"] = list(self.network["allowed_domains"])
                payload["network"] = net
            else:
                raise TypeError("network must be a NetworkPolicy or mapping")
        return payload


@dataclass(frozen=True)
class ExecutionResult:
    """Outcome of one run.

    `status` is the server's value; today "completed", "error", "timeout" or
    "memory_exceeded". In a batch, an empty `id` means that the server has no result for
    the item; its `created_at` is then "0001-01-01T00:00:00Z". Usually the item never
    started, but with status "error" it may still have run.
    """

    id: str
    status: str
    language: str
    stdout: str
    stderr: str
    exit_code: int
    execution_time_ms: int = 0
    memory_used_kb: int = 0
    timeout: int = 0
    created_at: str | None = None
    truncated: bool = False
    install_hint: InstallHint | None = None
    meta: ResponseMeta | None = None

    @property
    def ok(self) -> bool:
        return self.status == "completed" and self.exit_code == 0


@dataclass(frozen=True)
class BatchResult:
    results: tuple[ExecutionResult, ...]
    total: int
    completed: int
    failed: int
    meta: ResponseMeta | None = None


@dataclass(frozen=True)
class LanguageInfo:
    id: str
    name: str
    version: str
    aliases: tuple[str, ...] = ()
    file_extension: str = ""
    example: str = ""


@dataclass(frozen=True)
class LanguageList:
    languages: tuple[LanguageInfo, ...]
    meta: ResponseMeta | None = None


@dataclass(frozen=True)
class HealthStatus:
    status: str
    version: str
    docker: str
    redis: str
    managed_https_egress: str
    uptime_seconds: int
    meta: ResponseMeta | None = None


@dataclass(frozen=True)
class CallerLimits:
    sync_timeout_max_seconds: int = 0
    async_timeout_max_seconds: int = 0
    max_batch_items: int = 0
    max_code_size_bytes: int = 0
    max_stdin_size_bytes: int = 0
    max_request_body_bytes: int = 0
    max_output_size_bytes: int = 0
    sessions_enabled: bool = False
    max_concurrent_sessions: int = 0
    session_idle_ttl_max_seconds: int = 0
    session_files_enabled: bool = False
    session_max_file_bytes: int = 0
    session_max_total_file_bytes: int = 0
    package_install_enabled: bool = False
    network_enabled: bool = False
    network_allowed_domains_enabled: bool = False
    network_max_domain_rules: int = 0
    async_enabled: bool = False
    raw: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class CallerQuota:
    known: bool
    limit: int | None = None
    used: int | None = None
    remaining: int | None = None
    reset_at: str | None = None


@dataclass(frozen=True)
class CallerCapabilities:
    channel: str
    billing_channel: str
    tier: str
    languages: tuple[str, ...]
    limits: CallerLimits
    quota: CallerQuota
    billing_rules: dict[str, str]
    meta: ResponseMeta | None = None


@dataclass(frozen=True)
class CatalogPackage:
    name: str
    language: str
    manager: str
    source: str
    version: str = ""


@dataclass(frozen=True)
class CatalogCoverage:
    preinstalled_manifest: bool
    curated_allowlist: bool
    note: str = ""


@dataclass(frozen=True)
class PackageCatalog:
    packages: tuple[CatalogPackage, ...]
    total: int
    returned: int
    truncated: bool
    coverage: CatalogCoverage
    meta: ResponseMeta | None = None


@dataclass(frozen=True)
class AsyncSubmission:
    job_id: str
    status: str
    poll_url: str
    meta: ResponseMeta | None = None


@dataclass(frozen=True)
class AsyncJob:
    job_id: str
    status: str
    language: str = ""
    result: ExecutionResult | None = None
    error_code: str | None = None
    error: str | None = None
    submitted_at: str | None = None
    started_at: str | None = None
    finished_at: str | None = None
    request_id: str | None = None
    meta: ResponseMeta | None = None

    @property
    def is_terminal(self) -> bool:
        return self.status in ("succeeded", "failed", "timeout", "cancelled")


@dataclass(frozen=True)
class SessionInfo:
    id: str
    language: str
    idle_ttl: int
    created_at: str
    expires_at: str
    status: str | None = None
    last_used_at: str | None = None
    remaining_ttl_seconds: int | None = None
    interpreter_mode: str | None = None
    meta: ResponseMeta | None = None

    @property
    def effective_interpreter_mode(self) -> str:
        """The server's value, or "fresh" when an older server does not report one."""
        return self.interpreter_mode or "fresh"


@dataclass(frozen=True)
class SessionList:
    sessions: tuple[SessionInfo, ...]
    total: int
    meta: ResponseMeta | None = None


@dataclass(frozen=True)
class SessionResult:
    session_id: str
    status: str
    stdout: str
    stderr: str
    exit_code: int
    execution_time_ms: int = 0
    memory_used_kb: int = 0
    timeout: int = 0
    expires_at: str = ""
    truncated: bool = False
    install_hint: InstallHint | None = None
    kernel_restarted: bool = False
    meta: ResponseMeta | None = None

    @property
    def ok(self) -> bool:
        return self.status == "completed" and self.exit_code == 0


@dataclass(frozen=True)
class SessionFileInfo:
    path: str
    size_bytes: int
    content_type: str
    modified_at: str | None = None


@dataclass(frozen=True)
class SessionFileList:
    session_id: str
    files: tuple[SessionFileInfo, ...]
    total: int
    total_bytes: int
    truncated: bool
    meta: ResponseMeta | None = None


@dataclass(frozen=True)
class SessionFileUpload:
    path: str
    size_bytes: int
    total_bytes: int
    content_type: str
    modified_at: str | None = None
    meta: ResponseMeta | None = None


@dataclass(frozen=True)
class SessionFileDownload:
    path: str
    data: bytes
    size_bytes: int
    content_type: str
    content_disposition: str | None = None
    nosniff: bool = False
    meta: ResponseMeta | None = None


@dataclass(frozen=True)
class InstalledPackage:
    name: str
    version: str
    source: str


@dataclass(frozen=True)
class SkippedPackage:
    name: str
    reason: str
    spec: str = ""
    detail: str = ""
    suggested_name: str = ""


@dataclass(frozen=True)
class InstallResult:
    session_id: str
    manager: str
    status: str
    installed: tuple[InstalledPackage, ...]
    skipped: tuple[SkippedPackage, ...]
    execution_time_ms: int = 0
    cache_hit_rate: float = 0.0
    meta: ResponseMeta | None = None


@dataclass(frozen=True)
class StreamResult:
    status: str
    exit_code: int
    execution_time_ms: int = 0
    timeout: int = 0
    truncated: bool = False

    @property
    def ok(self) -> bool:
        return self.status == "completed" and self.exit_code == 0


@dataclass(frozen=True)
class StreamOutcome:
    """What `stream()` returns for every way a stream can end, including API errors.

    `kind` is "stream_result" when the run finished and `result` is set. For every other
    kind `error` holds the exception, and `stdout`/`stderr` hold what arrived before it.
    "not_dispatched" means that the request was not sent; after "stream_completion_unknown"
    the code may have run.
    """

    kind: StreamOutcomeKind
    stdout: str
    stderr: str
    result: StreamResult | None = None
    error_code: str | None = None
    error_message: str | None = None
    error: BaseException | None = None
    meta: ResponseMeta | None = None

    @property
    def ok(self) -> bool:
        """True only when the stream finished and the program exited with code 0."""
        return self.result is not None and self.result.ok

    def raise_for_error(self) -> StreamOutcome:
        """Raise `error` if the stream did not deliver a result, else return this outcome.

        A program that ran and failed is not an error here: check `ok` or `result`.
        """
        if self.error is not None:
            raise self.error
        return self
