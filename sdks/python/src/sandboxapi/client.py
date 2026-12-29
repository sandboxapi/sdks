"""Synchronous, zero-dependency Python client for SandboxAPI (/v1 REST)."""

from __future__ import annotations

import http.client
import itertools
import posixpath
import threading
import time
import urllib.parse
from collections.abc import Callable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from functools import partial
from typing import Any

from ._version import MIN_API_VERSION
from .errors import (
    APIError,
    CancelledError,
    ExecutionTimeoutError,
    InvalidRequestError,
    NotFoundError,
    ResponseError,
    SandboxError,
    UnknownOutcomeError,
    UnsupportedFeatureError,
    error_context,
)
from .models import (
    AsyncJob,
    AsyncSubmission,
    BatchResult,
    CallerCapabilities,
    CleanupStatus,
    ExecutionRequest,
    ExecutionResult,
    HealthStatus,
    InstallResult,
    InterpreterMode,
    LanguageList,
    NetworkPolicy,
    PackageCatalog,
    ResponseMeta,
    SessionFileDownload,
    SessionFileList,
    SessionFileUpload,
    SessionInfo,
    SessionList,
    SessionResult,
    StreamOutcome,
)
from .sessions import SessionHandle
from .streaming import DEFAULT_MAX_STREAM_OUTPUT_BYTES, DEFAULT_MAX_STREAM_WIRE_BYTES, stream_execute
from .transport import (
    DEFAULT_USER_AGENT,
    HTTPTransport,
    encode_multipart_file,
    read_bounded_bytes,
)
from .validation import (
    MAX_BATCH_RESPONSE_BYTES,
    MAX_JSON_RESPONSE_BYTES,
    MAX_SESSION_FILE_BYTES,
    clean_session_file_path,
    encode_session_file_path,
    parse_async_job,
    parse_async_submission,
    parse_batch_result,
    parse_caller_capabilities,
    parse_execution_result,
    parse_health_status,
    parse_install_result,
    parse_language_list,
    parse_package_catalog,
    parse_response_meta,
    parse_session_file_list,
    parse_session_file_upload,
    parse_session_info,
    parse_session_list,
    parse_session_result,
    parse_strict_json,
    resolve_auth_and_key,
    serialize_execution_request,
    serialize_network_policy,
    serialize_session_execute_request,
    validate_base_url,
    validate_identifier,
    validate_interpreter_mode,
    validate_max_polls,
    validate_positive_budget,
)

DEFAULT_WAIT_SECONDS = 60.0
_MAX_WAIT_SECONDS = 3600.0


class PollPacer:
    """Decide when to poll an async job again. Shared by the sync and async clients.

    Polls are billed on RapidAPI, so the delay grows from 1 to 5 seconds, and is never
    shorter than the server's Retry-After.
    """

    def __init__(self, job_id: str) -> None:
        self._job_id = job_id
        self._backoff = 1.0
        self._failures = 0

    def after_job(self, job: AsyncJob) -> float:
        self._failures = 0
        return self._next_delay(job.meta.retry_after if job.meta is not None else None)

    def after_error(self, err: SandboxError, remaining: float) -> float:
        """Return the delay before the next try, or raise if `err` is final."""
        retry_after = getattr(err, "retry_after", None)
        if isinstance(err, APIError) and err.status == 429:
            # The server limits status requests too. Wait it out if it says how long, and there is time.
            delay = self._next_delay(retry_after)
            if retry_after is None or delay >= remaining:
                raise err
            self._failures = 0
            return delay
        if isinstance(err, APIError):
            temporary = err.status in (500, 502, 503, 504)
        elif isinstance(err, ResponseError):
            # Cut off halfway is a lost connection; any other unreadable answer is final.
            temporary = isinstance(err.cause, http.client.IncompleteRead)
        else:
            temporary = isinstance(err, UnknownOutcomeError) and not isinstance(err, CancelledError)
        self._failures += 1
        if not temporary or self._failures > 5:
            if err.dispatched:
                raise err
            # Only this poll was not sent. The job was, so do not report `dispatched` False.
            final = CancelledError if isinstance(err, CancelledError) else UnknownOutcomeError
            text = "Async job status could not be read; the job may still run"
            raise final(text, phase="poll", known_job_id=self._job_id, cause=err) from err
        return self._next_delay(retry_after)

    def _next_delay(self, retry_after: float | None) -> float:
        delay = max(self._backoff, retry_after or 0.0)
        self._backoff = min(5.0, self._backoff * 1.5)
        return delay


def polling_exhausted(job_id: str, cause: SandboxError | None) -> UnknownOutcomeError:
    return UnknownOutcomeError(
        "Async job polling budget exhausted before terminal state",
        phase="poll",
        known_job_id=job_id,
        cause=cause,
    )


def unknown_outcome(err: UnknownOutcomeError) -> dict[str, Any]:
    """The `execute_with_outcome()` value for a request without a usable answer."""
    return {"kind": "completion_unknown" if err.dispatched else "not_dispatched", "error": err}


def default_wait_seconds(execution_timeout: int | None) -> float:
    """Give a job its own time limit plus a minute to wait for a free slot."""
    return min(_MAX_WAIT_SECONDS, DEFAULT_WAIT_SECONDS + (execution_timeout or 0))


class SandboxAPI:
    """Official synchronous REST client for SandboxAPI (4.3.0+ with v4.4 session fields).

    `timeout` is the default time limit of one request, in seconds. The `request_timeout` or
    `timeout` of a call replaces it for that call, shorter or longer, up to 3600 seconds.

    Without `api_key` or `direct_key` the key comes from the environment. SANDBOXAPI_DIRECT_KEY
    and SANDBOXAPI_KEY hold a Direct key, SANDBOXAPI_RAPIDAPI_KEY a RapidAPI key, and
    SANDBOXAPI_API_KEY either one, recognised by its prefix. A Direct key is used if there is
    one, unless you pass `auth="rapidapi"`. With `auth="direct"` and no Direct key,
    SANDBOXAPI_API_KEY is used whatever its prefix.
    """

    def __init__(
        self,
        api_key: str | None = None,
        base_url: str | None = None,
        timeout: float = 170.0,
        *,
        auth: str | None = None,
        direct_key: str | None = None,
        allow_custom_origin: bool = False,
        max_response_bytes: int = MAX_JSON_RESPONSE_BYTES,
        max_batch_response_bytes: int = MAX_BATCH_RESPONSE_BYTES,
        user_agent: str = DEFAULT_USER_AGENT,
        use_env_proxy: bool = False,
        environ: Mapping[str, str] | None = None,
    ) -> None:
        resolved_auth, resolved_key = resolve_auth_and_key(
            api_key,
            auth=auth,
            direct_key=direct_key,
            environ=environ,
        )
        normalized_base = validate_base_url(
            base_url,
            resolved_auth,
            allow_custom_origin=allow_custom_origin,
        )
        if type(max_batch_response_bytes) is not int or not 1 <= max_batch_response_bytes <= 64 * 1024 * 1024:
            raise InvalidRequestError("max_batch_response_bytes must be an integer between 1 byte and 64 MiB")
        self.auth = resolved_auth
        self.base_url = normalized_base
        self.timeout = validate_positive_budget(timeout)
        self.max_response_bytes = max_response_bytes
        self.max_batch_response_bytes = max_batch_response_bytes
        self.last_meta: ResponseMeta | None = None
        self._transport = HTTPTransport(
            auth=resolved_auth,
            api_key=resolved_key,
            base_url=normalized_base,
            timeout=self.timeout,
            max_response_bytes=max_response_bytes,
            user_agent=user_agent,
            use_env_proxy=use_env_proxy,
        )

    @property
    def channel(self) -> str:
        return self.auth

    def _record_meta(self, meta: ResponseMeta) -> ResponseMeta:
        self.last_meta = meta
        return meta

    def _request_json(
        self,
        method: str,
        endpoint: str,
        body: Any = None,
        *,
        parse: Callable[..., Any] | None = None,
        timeout: float | None = None,
        cancel: threading.Event | None = None,
        idempotency_key: str | None = None,
        max_response_bytes: int | None = None,
        phase: str = "request",
        known_job_id: str | None = None,
        known_session_id: str | None = None,
    ) -> Any:
        """Send one request and return `parse(value, meta=meta)`, or None without a parser."""
        with self._follow_up(known_job_id, known_session_id):
            value, meta, status = self._transport.request_json(
                method,
                endpoint,
                body,
                timeout=timeout,
                cancel=cancel,
                idempotency_key=idempotency_key,
                max_response_bytes=max_response_bytes,
                phase=phase,
            )
            self._record_meta(meta)
            if parse is None:
                return None
            with error_context(meta, status=status):
                return parse(value, meta=meta)

    @contextmanager
    def _follow_up(self, job_id: str | None = None, session_id: str | None = None) -> Iterator[None]:
        """Record the metadata of API errors and add the known ids to every SDK error."""
        with error_context(job_id=job_id, session_id=session_id):
            try:
                yield
            except APIError as err:
                if err.meta is not None:
                    self._record_meta(err.meta)
                raise

    # --- Discovery & health ---

    def health(
        self,
        *,
        timeout: float | None = None,
        cancel: threading.Event | None = None,
    ) -> HealthStatus:
        return self._request_json(
            "GET", "/v1/health", parse=parse_health_status, timeout=timeout, cancel=cancel, phase="health"
        )

    def languages(
        self,
        *,
        timeout: float | None = None,
        cancel: threading.Event | None = None,
    ) -> LanguageList:
        return self._request_json(
            "GET", "/v1/languages", parse=parse_language_list, timeout=timeout, cancel=cancel, phase="languages"
        )

    def me(
        self,
        *,
        timeout: float | None = None,
        cancel: threading.Event | None = None,
    ) -> CallerCapabilities:
        return self._request_json(
            "GET", "/v1/me", parse=parse_caller_capabilities, timeout=timeout, cancel=cancel, phase="me"
        )

    def packages(
        self,
        *,
        language: str | None = None,
        manager: str | None = None,
        q: str | None = None,
        source: str | None = None,
        limit: int | None = None,
        timeout: float | None = None,
        cancel: threading.Event | None = None,
    ) -> PackageCatalog:
        params: dict[str, str] = {}
        if language:
            params["language"] = language
        if manager:
            params["manager"] = manager
        if q:
            params["q"] = q
        if source:
            if source not in ("all", "preinstalled", "curated"):
                raise InvalidRequestError("source must be 'all', 'preinstalled', or 'curated'")
            params["source"] = source
        if limit is not None:
            if type(limit) is not int or not 1 <= limit <= 500:
                raise InvalidRequestError("limit must be an integer between 1 and 500")
            params["limit"] = str(limit)
        endpoint = "/v1/packages"
        if params:
            endpoint += "?" + urllib.parse.urlencode(params)
        return self._request_json(
            "GET", endpoint, parse=parse_package_catalog, timeout=timeout, cancel=cancel, phase="packages"
        )

    # --- Stateless, streaming, batch & async execution ---

    def _build_execute_body(
        self,
        code: str,
        *,
        language: str,
        timeout: int | None,
        stdin: str | None,
        network: NetworkPolicy | Mapping[str, Any] | None,
    ) -> dict[str, Any]:
        return serialize_execution_request(
            code,
            language=language,
            timeout=timeout,
            stdin=stdin,
            network=network,
        )

    def execute(
        self,
        code: str,
        language: str = "python3",
        *,
        timeout: int | None = None,
        stdin: str | None = None,
        network: NetworkPolicy | Mapping[str, Any] | None = None,
        request_timeout: float | None = None,
        cancel: threading.Event | None = None,
        idempotency_key: str | None = None,
    ) -> ExecutionResult:
        """Run code and wait for the result.

        A run that hits its time limit raises `ExecutionTimeoutError`; its `result` holds
        the partial output. A program that fails returns normally with `result.ok` False.
        """
        body = self._build_execute_body(code, language=language, timeout=timeout, stdin=stdin, network=network)
        return self._request_json(
            "POST",
            "/v1/execute",
            body,
            parse=parse_execution_result,
            timeout=request_timeout,
            cancel=cancel,
            idempotency_key=idempotency_key,
            phase="execute",
        )

    def execute_with_outcome(
        self,
        code: str,
        language: str = "python3",
        *,
        timeout: int | None = None,
        stdin: str | None = None,
        network: NetworkPolicy | Mapping[str, Any] | None = None,
        request_timeout: float | None = None,
        cancel: threading.Event | None = None,
        idempotency_key: str | None = None,
    ) -> dict[str, Any]:
        """Submit once and return a dict whose "kind" says how it ended, instead of raising.

        - "program_result": the program ran; see "succeeded" and "result".
        - "api_error": the API refused the request, or the run hit its time limit. In the
          second case "result" holds the partial output.
        - "completion_unknown": no usable answer, and the code may have run.
        - "not_dispatched": the request was not sent.

        Every kind but the first has the exception in "error". A bad argument still raises
        `InvalidRequestError`.
        """
        try:
            result = self.execute(
                code,
                language=language,
                timeout=timeout,
                stdin=stdin,
                network=network,
                request_timeout=request_timeout,
                cancel=cancel,
                idempotency_key=idempotency_key,
            )
        except APIError as err:
            out: dict[str, Any] = {
                "kind": "api_error",
                "http_status": err.status,
                "code": err.code,
                "error": err,
            }
            if err.request_id:
                out["request_id"] = err.request_id
            if isinstance(err, ExecutionTimeoutError) and err.result is not None:
                out["result"] = err.result
            if err.reason:
                out["reason"] = err.reason
            if err.field:
                out["field"] = err.field
            return out
        except UnknownOutcomeError as err:
            return unknown_outcome(err)
        return {"kind": "program_result", "succeeded": result.ok, "result": result}

    def stream(
        self,
        code: str,
        language: str = "python3",
        *,
        timeout: int | None = None,
        stdin: str | None = None,
        network: NetworkPolicy | Mapping[str, Any] | None = None,
        request_timeout: float | None = None,
        max_output_bytes: int = DEFAULT_MAX_STREAM_OUTPUT_BYTES,
        max_wire_bytes: int = DEFAULT_MAX_STREAM_WIRE_BYTES,
        cancel: threading.Event | None = None,
        idempotency_key: str | None = None,
        on_stdout: Callable[[str], None] | None = None,
        on_stderr: Callable[[str], None] | None = None,
    ) -> StreamOutcome:
        """Stream output as it arrives. API errors are returned in the outcome, not raised.

        Check `outcome.ok`, or call `outcome.raise_for_error()`. `max_output_bytes` limits the
        kept output per stream and `max_wire_bytes` the whole response; both may be raised.
        """
        body = self._build_execute_body(code, language=language, timeout=timeout, stdin=stdin, network=network)
        outcome = stream_execute(
            self._transport,
            body,
            timeout=request_timeout,
            max_output_bytes=max_output_bytes,
            max_wire_bytes=max_wire_bytes,
            cancel=cancel,
            idempotency_key=idempotency_key,
            on_stdout=on_stdout,
            on_stderr=on_stderr,
        )
        if outcome.meta is not None:
            self._record_meta(outcome.meta)
        return outcome

    def batch(
        self,
        executions: Sequence[ExecutionRequest | Mapping[str, Any]],
        *,
        timeout: float | None = None,
        cancel: threading.Event | None = None,
        idempotency_key: str | None = None,
    ) -> BatchResult:
        """Run several programs in one request.

        The result lists every item. An empty `id` means that the server has no result for
        that item. Usually it never started, for example because the batch ran out of time.
        With status "error" it may still have run, so do not assume that a repeat is safe.
        """
        if not executions:
            raise InvalidRequestError("executions must contain at least one item")
        items: list[dict[str, Any]] = []
        for item in executions:
            if isinstance(item, ExecutionRequest):
                items.append(
                    serialize_execution_request(
                        item.code,
                        language=item.language,
                        timeout=item.timeout,
                        stdin=item.stdin,
                        network=item.network,
                    )
                )
            elif isinstance(item, Mapping):
                if item.get("idempotency_key") is not None:
                    raise InvalidRequestError(
                        "A batch item cannot have its own idempotency_key; pass one to batch() instead"
                    )
                items.append(
                    serialize_execution_request(
                        item.get("code"),  # type: ignore[arg-type]
                        language=item.get("language"),  # type: ignore[arg-type]
                        timeout=item.get("timeout"),
                        stdin=item.get("stdin"),
                        network=item.get("network"),
                    )
                )
            else:
                raise InvalidRequestError("Each batch execution must be an ExecutionRequest or mapping")
        return self._request_json(
            "POST",
            "/v1/execute/batch",
            {"executions": items},
            parse=partial(parse_batch_result, expected_count=len(items)),
            timeout=timeout,
            cancel=cancel,
            idempotency_key=idempotency_key,
            max_response_bytes=self.max_batch_response_bytes,
            phase="batch",
        )

    def submit(
        self,
        code: str,
        language: str = "python3",
        *,
        timeout: int | None = None,
        stdin: str | None = None,
        network: NetworkPolicy | Mapping[str, Any] | None = None,
        request_timeout: float | None = None,
        cancel: threading.Event | None = None,
        idempotency_key: str | None = None,
    ) -> AsyncSubmission:
        body = self._build_execute_body(code, language=language, timeout=timeout, stdin=stdin, network=network)
        return self._request_json(
            "POST",
            "/v1/execute?async=true",
            body,
            parse=partial(parse_async_submission, expected_origin=self.base_url),
            timeout=request_timeout,
            cancel=cancel,
            idempotency_key=idempotency_key,
            phase="submit",
        )

    def poll(
        self,
        job_id: str,
        *,
        timeout: float | None = None,
        cancel: threading.Event | None = None,
    ) -> AsyncJob:
        clean_id = validate_identifier(job_id, "job_id")
        return self._request_json(
            "GET",
            f"/v1/executions/{clean_id}",
            parse=partial(parse_async_job, expected_job_id=clean_id),
            timeout=timeout,
            cancel=cancel,
            phase="poll",
            known_job_id=clean_id,
        )

    def cancel(
        self,
        job_id: str,
        *,
        timeout: float | None = None,
        cancel: threading.Event | None = None,
    ) -> None:
        clean_id = validate_identifier(job_id, "job_id")
        self._request_json(
            "DELETE",
            f"/v1/executions/{clean_id}",
            timeout=timeout,
            cancel=cancel,
            phase="cancel",
            known_job_id=clean_id,
        )

    def wait_for_job(
        self,
        job_id: str,
        *,
        max_polls: int | None = None,
        max_seconds: float = DEFAULT_WAIT_SECONDS,
        cancel: threading.Event | None = None,
        clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], None] = time.sleep,
    ) -> AsyncJob:
        """Poll an existing async job until it ends or `max_seconds` would run out.

        The delay between polls grows from 1 to 5 seconds and honors Retry-After. Lost
        connections and HTTP 500, 502, 503 and 504 are retried, at most 5 times in a row.
        HTTP 429 is waited out if the server's Retry-After fits in the time left. Every
        error carries `known_job_id`.
        """
        clean_id = validate_identifier(job_id, "job_id")
        validate_max_polls(max_polls)
        deadline = clock() + validate_positive_budget(max_seconds)
        pacer = PollPacer(clean_id)
        failure: SandboxError | None = None

        for polls in itertools.count(1):
            if cancel is not None and cancel.is_set():
                raise CancelledError("Cancelled while waiting for job", phase="poll", known_job_id=clean_id)
            remaining = deadline - clock()
            if remaining <= 0:
                break
            try:
                job = self.poll(clean_id, timeout=min(self.timeout, remaining), cancel=cancel)
                if job.is_terminal:
                    return job
                failure = None
                delay = pacer.after_job(job)
            except SandboxError as err:
                failure = err
                delay = pacer.after_error(err, deadline - clock())
            if polls == max_polls or delay >= deadline - clock():
                break
            if cancel is not None:
                if cancel.wait(delay):
                    raise CancelledError("Cancelled while polling job", phase="poll", known_job_id=clean_id)
            else:
                sleep(delay)

        raise polling_exhausted(clean_id, failure) from failure

    def run_async(
        self,
        code: str,
        language: str = "python3",
        *,
        timeout: int | None = None,
        stdin: str | None = None,
        network: NetworkPolicy | Mapping[str, Any] | None = None,
        max_polls: int | None = None,
        max_seconds: float | None = None,
        request_timeout: float | None = None,
        cancel: threading.Event | None = None,
        idempotency_key: str | None = None,
    ) -> AsyncJob:
        """Submit once via ?async=true and poll until terminal state without resubmitting.

        `max_seconds` defaults to the execution `timeout` plus 60 seconds.
        """
        validate_max_polls(max_polls)
        if max_seconds is not None:
            validate_positive_budget(max_seconds)
        submission = self.submit(
            code,
            language=language,
            timeout=timeout,
            stdin=stdin,
            network=network,
            request_timeout=request_timeout,
            cancel=cancel,
            idempotency_key=idempotency_key,
        )
        return self.wait_for_job(
            submission.job_id,
            max_polls=max_polls,
            max_seconds=default_wait_seconds(timeout) if max_seconds is None else max_seconds,
            cancel=cancel,
        )

    # --- Sessions (v4.3 + v4.4 additive persistent Python kernel) ---

    def _best_effort_close(
        self,
        session_id: str,
        timeout: float = 5.0,
        cancel: threading.Event | None = None,
    ) -> CleanupStatus:
        try:
            self.close_session(session_id, timeout=timeout, cancel=cancel)
            return "closed"
        except NotFoundError as err:
            gone = (err.status, err.code) in ((404, "SESSION_NOT_FOUND"), (410, "SESSION_EXPIRED"))
            return "already_expired" if gone else "unconfirmed"
        except Exception:
            return "unconfirmed"

    def create_session(
        self,
        language: str = "python3",
        *,
        idle_ttl: int | None = None,
        memory_limit: str | None = None,
        network: NetworkPolicy | Mapping[str, Any] | None = None,
        interpreter_mode: InterpreterMode | None = None,
        timeout: float | None = None,
        cancel: threading.Event | None = None,
        idempotency_key: str | None = None,
    ) -> SessionInfo:
        validated_mode = validate_interpreter_mode(interpreter_mode, language, network)
        body: dict[str, Any] = {"language": language}
        if idle_ttl is not None:
            body["idle_ttl"] = idle_ttl
        if memory_limit is not None:
            body["memory_limit"] = memory_limit
        if network is not None:
            body["network"] = serialize_network_policy(network)
        # Omit interpreter_mode unless explicitly requested so default calls work identically on v4.3 and v4.4.
        if validated_mode is not None:
            body["interpreter_mode"] = validated_mode

        info: SessionInfo = self._request_json(
            "POST",
            "/v1/sessions",
            body,
            parse=partial(parse_session_info, phase="session_create"),
            timeout=timeout,
            cancel=cancel,
            idempotency_key=idempotency_key,
            phase="session_create",
        )
        # Guard against v4.3 servers silently ignoring unknown JSON field interpreter_mode="persistent".
        if validated_mode == "persistent" and info.interpreter_mode != "persistent":
            cleanup = self._best_effort_close(info.id)
            raise UnsupportedFeatureError(
                'Server did not confirm interpreter_mode="persistent" (requires SandboxAPI 4.4.0+)',
                feature="interpreter_mode:persistent",
                session_id=info.id,
                cleanup=cleanup,
            )
        return info

    def open_session(
        self,
        language: str = "python3",
        *,
        idle_ttl: int | None = None,
        memory_limit: str | None = None,
        network: NetworkPolicy | Mapping[str, Any] | None = None,
        interpreter_mode: InterpreterMode | None = None,
        on_kernel_restart: Callable[[SessionResult], None] | None = None,
        timeout: float | None = None,
        close_timeout: float = 5.0,
        cancel: threading.Event | None = None,
        idempotency_key: str | None = None,
    ) -> SessionHandle:
        """Create a managed session context manager that closes on exit."""
        validated_close_timeout = validate_positive_budget(close_timeout)
        info = self.create_session(
            language=language,
            idle_ttl=idle_ttl,
            memory_limit=memory_limit,
            network=network,
            interpreter_mode=interpreter_mode,
            timeout=timeout,
            cancel=cancel,
            idempotency_key=idempotency_key,
        )
        return SessionHandle(
            self,
            info,
            on_kernel_restart=on_kernel_restart,
            close_timeout=validated_close_timeout,
        )

    def list_sessions(
        self,
        *,
        timeout: float | None = None,
        cancel: threading.Event | None = None,
    ) -> SessionList:
        return self._request_json(
            "GET", "/v1/sessions", parse=parse_session_list, timeout=timeout, cancel=cancel, phase="session_list"
        )

    def get_session(
        self,
        session_id: str,
        *,
        timeout: float | None = None,
        cancel: threading.Event | None = None,
    ) -> SessionInfo:
        clean_id = validate_identifier(session_id, "session_id")
        return self._request_json(
            "GET",
            f"/v1/sessions/{clean_id}",
            parse=partial(parse_session_info, phase="session_get", require_status=True, expected_id=clean_id),
            timeout=timeout,
            cancel=cancel,
            phase="session_get",
            known_session_id=clean_id,
        )

    def session_execute(
        self,
        session_id: str,
        code: str,
        *,
        stdin: str | None = None,
        timeout: int | None = None,
        request_timeout: float | None = None,
        cancel: threading.Event | None = None,
        idempotency_key: str | None = None,
        on_kernel_restart: Callable[[SessionResult], None] | None = None,
    ) -> SessionResult:
        clean_id = validate_identifier(session_id, "session_id")
        body = serialize_session_execute_request(code, stdin=stdin, timeout=timeout)
        result: SessionResult = self._request_json(
            "POST",
            f"/v1/sessions/{clean_id}/execute",
            body,
            parse=partial(parse_session_result, expected_session_id=clean_id),
            timeout=request_timeout,
            cancel=cancel,
            idempotency_key=idempotency_key,
            phase="session_execute",
            known_session_id=clean_id,
        )
        if result.kernel_restarted and on_kernel_restart is not None:
            on_kernel_restart(result)
        return result

    def install_packages(
        self,
        session_id: str,
        manager: str,
        packages: Sequence[str],
        *,
        hashes: Mapping[str, Sequence[str]] | None = None,
        upgrade: bool = False,
        timeout: float | None = None,
        cancel: threading.Event | None = None,
        idempotency_key: str | None = None,
    ) -> InstallResult:
        clean_id = validate_identifier(session_id, "session_id")
        if not packages:
            raise InvalidRequestError("packages must contain at least one package specification")
        # SandboxAPI enforces direct-install (no unchecked transitive closure) server-side.
        body: dict[str, Any] = {
            "manager": manager,
            "packages": list(packages),
            "options": {"upgrade": bool(upgrade), "no_deps": True},
        }
        if hashes is not None:
            body["hashes"] = {k: list(v) for k, v in hashes.items()}
        return self._request_json(
            "POST",
            f"/v1/sessions/{clean_id}/install",
            body,
            parse=partial(parse_install_result, expected_session_id=clean_id, expected_manager=manager),
            timeout=timeout,
            cancel=cancel,
            idempotency_key=idempotency_key,
            phase="install",
            known_session_id=clean_id,
        )

    def close_session(
        self,
        session_id: str,
        *,
        timeout: float | None = None,
        cancel: threading.Event | None = None,
    ) -> None:
        clean_id = validate_identifier(session_id, "session_id")
        self._request_json(
            "DELETE",
            f"/v1/sessions/{clean_id}",
            timeout=timeout,
            cancel=cancel,
            phase="session_close",
            known_session_id=clean_id,
        )

    # --- Session workspace files (v4.3) ---

    def list_session_files(
        self,
        session_id: str,
        *,
        timeout: float | None = None,
        cancel: threading.Event | None = None,
    ) -> SessionFileList:
        clean_id = validate_identifier(session_id, "session_id")
        return self._request_json(
            "GET",
            f"/v1/sessions/{clean_id}/files",
            parse=partial(parse_session_file_list, expected_session_id=clean_id),
            timeout=timeout,
            cancel=cancel,
            phase="files_list",
            known_session_id=clean_id,
        )

    def upload_session_file(
        self,
        session_id: str,
        remote_path: str,
        data: bytes | str,
        *,
        content_type: str = "application/octet-stream",
        multipart: bool = False,
        timeout: float | None = None,
        cancel: threading.Event | None = None,
    ) -> SessionFileUpload:
        clean_id = validate_identifier(session_id, "session_id")
        clean_path = clean_session_file_path(remote_path)
        payload = data.encode("utf-8") if isinstance(data, str) else bytes(data)
        if len(payload) > MAX_SESSION_FILE_BYTES:
            raise InvalidRequestError(f"File exceeds {MAX_SESSION_FILE_BYTES}-byte upload limit")

        if multipart:
            wire_bytes, wire_ct = encode_multipart_file(posixpath.basename(clean_path), payload, content_type)
        else:
            if any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in content_type):
                raise InvalidRequestError("Content-Type contains disallowed control characters")
            wire_bytes = payload
            wire_ct = content_type or "application/octet-stream"

        endpoint = f"/v1/sessions/{clean_id}/files/{encode_session_file_path(clean_path)}"
        with self._follow_up(session_id=clean_id):
            tracked = self._transport.open_raw(
                "PUT",
                endpoint,
                data=wire_bytes,
                content_type=wire_ct,
                accept="application/json",
                timeout=timeout,
                cancel=cancel,
                phase="file_upload",
            )
            with tracked as response:
                hdr_map = dict(response.headers.items()) if response.headers is not None else {}
                meta = self._record_meta(parse_response_meta(hdr_map))
                with error_context(meta, status=response.status):
                    raw = read_bounded_bytes(response.response, self.max_response_bytes, response.scope)
                    parsed = parse_strict_json(raw, phase="file_upload")
                    return parse_session_file_upload(parsed, clean_id, meta=meta)

    def download_session_file(
        self,
        session_id: str,
        remote_path: str,
        *,
        timeout: float | None = None,
        cancel: threading.Event | None = None,
    ) -> SessionFileDownload:
        clean_id = validate_identifier(session_id, "session_id")
        clean_path = clean_session_file_path(remote_path)
        endpoint = f"/v1/sessions/{clean_id}/files/{encode_session_file_path(clean_path)}"
        with self._follow_up(session_id=clean_id):
            tracked = self._transport.open_raw(
                "GET",
                endpoint,
                data=None,
                content_type=None,
                accept="*/*",
                timeout=timeout,
                cancel=cancel,
                phase="file_download",
            )
            with tracked as response:
                hdr_map = dict(response.headers.items()) if response.headers is not None else {}
                meta = self._record_meta(parse_response_meta(hdr_map))
                with error_context(meta, status=response.status):
                    if response.status != 200:
                        raise ResponseError(
                            f"Expected HTTP 200 for file download, got {response.status}",
                            phase="file_download",
                        )
                    blob = bytes(read_bounded_bytes(response.response, MAX_SESSION_FILE_BYTES, response.scope))
                ci = {k.lower(): v for k, v in hdr_map.items()}
                return SessionFileDownload(
                    path=clean_path,
                    data=blob,
                    size_bytes=len(blob),
                    content_type=ci.get("content-type", "application/octet-stream"),
                    content_disposition=ci.get("content-disposition"),
                    nosniff=ci.get("x-content-type-options", "").strip().lower() == "nosniff",
                    meta=meta,
                )

    def delete_session_file(
        self,
        session_id: str,
        remote_path: str,
        *,
        timeout: float | None = None,
        cancel: threading.Event | None = None,
    ) -> None:
        clean_id = validate_identifier(session_id, "session_id")
        clean_path = clean_session_file_path(remote_path)
        endpoint = f"/v1/sessions/{clean_id}/files/{encode_session_file_path(clean_path)}"
        self._request_json(
            "DELETE",
            endpoint,
            timeout=timeout,
            cancel=cancel,
            phase="file_delete",
            known_session_id=clean_id,
        )
