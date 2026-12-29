"""Zero-dependency hardened HTTP transport for SandboxAPI.

Invariants:
- Never follows redirects (prevents credential leakage across origins).
- Never automatically retries requests (prevents duplicate billable work).
- Enforces one monotonic deadline across connecting, headers and body, actively
  shutting down stalled sockets on deadline or caller cancel. Only the system's
  DNS lookup cannot be interrupted; the deadline is checked right after it.
- Records whether the request can have been sent (`dispatched`).
- Enforces strict request, JSON, batch, error, and binary byte ceilings.
"""

from __future__ import annotations

import http.client
import json
import os
import re
import socket
import ssl
import threading
import time
import urllib.error
import urllib.request
from collections.abc import Callable
from typing import Any

from ._version import __version__
from .errors import (
    APIError,
    CancelledError,
    ExecutionTimeoutError,
    InvalidRequestError,
    RequestTimeoutError,
    ResponseError,
    UnknownOutcomeError,
    error_context,
    make_api_error,
)
from .models import ResponseMeta
from .validation import (
    MAX_ERROR_RESPONSE_BYTES,
    MAX_JSON_RESPONSE_BYTES,
    MAX_REQUEST_BODY_BYTES,
    RAPIDAPI_HOST_HEADER,
    parse_execution_result,
    parse_response_meta,
    parse_strict_json,
    sanitize_error_code,
    sanitize_message,
    validate_endpoint,
    validate_idempotency_key,
    validate_positive_budget,
)

DEFAULT_USER_AGENT = f"SandboxAPI-Python/{__version__}"
_CANCEL_POLL_SECONDS = 0.05
# Called on TLS sockets too. SSLSocket.shutdown() drops its TLS state first, so that a send()
# running in another thread at that moment could write plain text.
_shutdown_socket = socket.socket.shutdown


class CancelToken(threading.Event):
    """The async client's cancel event.

    Setting it wakes the request at once, where a plain `threading.Event` has to be
    polled. `dispatched` tells the caller whether the request can have been sent.
    """

    def __init__(self) -> None:
        super().__init__()
        self.dispatched = False
        self.expired = False
        self.listeners: list[Callable[[], None]] = []

    def set(self) -> None:
        super().set()
        for wake in tuple(self.listeners):
            wake()

    def expire(self) -> None:
        """Stop the request because its deadline passed, not because the caller cancelled."""
        self.expired = True
        self.set()


class _Scope:
    """Interrupt a stalled connect, header or body read when the deadline or cancel fires."""

    def __init__(self, deadline: float, cancel: threading.Event | None, *, phase: str) -> None:
        self.deadline = deadline
        self.cancel = cancel
        self.phase = phase
        self.dispatched = False
        self._sock: socket.socket | None = None
        self._owns_sock = False
        self._lock = threading.Lock()
        self._closed = False
        self._wake = threading.Event()
        if isinstance(cancel, CancelToken):
            cancel.listeners.append(self._wake.set)
        self.thread = threading.Thread(target=self._watch, daemon=True)
        self.thread.start()

    def check(self) -> None:
        cancelled = self.cancel is not None and self.cancel.is_set()
        expired = getattr(self.cancel, "expired", False)
        if not cancelled and time.monotonic() < self.deadline:
            return
        error = CancelledError if cancelled and not expired else RequestTimeoutError
        reason = "Caller cancelled" if error is CancelledError else "Client deadline exceeded"
        text = f"{reason}; {completion_text(self.dispatched)}"
        raise error(text, phase=self.phase, dispatched=self.dispatched)

    def attach(self, sock: socket.socket | None, *, owned: bool = False) -> None:
        with self._lock:
            self._drop_socket()
            self._sock, self._owns_sock = sock, owned
        self.check()

    def _drop_socket(self) -> None:
        if self._sock is not None and self._owns_sock:
            self._sock.close()
        self._sock = None

    def create_connection(self, address: tuple[str, int], *_: Any) -> socket.socket:
        """Like `socket.create_connection`, but all addresses share the one client deadline."""
        failure: OSError | None = None
        for family, kind, proto, _name, sockaddr in socket.getaddrinfo(*address, 0, socket.SOCK_STREAM):
            sock = socket.socket(family, kind, proto)
            try:
                # The TLS handshake takes over `sock` itself, so watch a duplicate of it.
                self.attach(sock.dup(), owned=True)
                sock.settimeout(max(0.001, self.deadline - time.monotonic()))
                sock.connect(sockaddr)
                return sock
            except OSError as exc:
                sock.close()
                self.check()
                failure = exc
        raise failure or OSError("DNS lookup returned no addresses")

    def mark_dispatched(self) -> None:
        """Call when the connection is ready, right before the request is written."""
        # Token first, check second: whoever cancels and then still reads False on the
        # token knows that this check stops the request.
        if isinstance(self.cancel, CancelToken):
            self.cancel.dispatched = True
        self.check()
        self.dispatched = True

    def _watch(self) -> None:
        polled = self.cancel is not None and not isinstance(self.cancel, CancelToken)
        while not self._closed:
            remaining = self.deadline - time.monotonic()
            if remaining <= 0 or (self.cancel is not None and self.cancel.is_set()):
                with self._lock:
                    if self._sock is not None:
                        try:
                            _shutdown_socket(self._sock, socket.SHUT_RDWR)
                        except OSError:
                            pass
                return
            self._wake.wait(min(_CANCEL_POLL_SECONDS, remaining) if polled else remaining)

    def close(self) -> None:
        self._closed = True
        self._wake.set()
        self.thread.join()
        if isinstance(self.cancel, CancelToken) and self._wake.set in self.cancel.listeners:
            self.cancel.listeners.remove(self._wake.set)
        with self._lock:
            self._drop_socket()


def completion_text(dispatched: bool) -> str:
    return "completion unknown" if dispatched else "the request was not sent"


def _describe_failure(exc: BaseException) -> str:
    """Name a network failure without repeating text from the other side."""
    if isinstance(exc, socket.gaierror):
        return "DNS lookup failed"
    if isinstance(exc, ssl.SSLCertVerificationError):
        return f"TLS certificate verification failed ({getattr(exc, 'verify_message', 'unknown reason')})"
    if isinstance(exc, ssl.SSLError):
        return f"TLS failure ({getattr(exc, 'reason', None) or type(exc).__name__})"
    if isinstance(exc, http.client.RemoteDisconnected):
        return "the server closed the connection without a response"
    if isinstance(exc, OSError) and exc.errno:
        return os.strerror(exc.errno)
    proxy = re.match(r"Tunnel connection failed: (\d{3})", str(exc))
    if proxy:
        return f"the proxy refused the connection (HTTP {proxy.group(1)})"
    return type(exc).__name__


def _transport_error(exc: BaseException, *, phase: str, dispatched: bool) -> UnknownOutcomeError:
    error = UnknownOutcomeError
    text = f"Transport failure during {phase}: {_describe_failure(exc)}"
    # Socket timeouts are always set to the time left, so one means that the deadline
    # passed. A connect timeout reported by the system itself has an errno.
    if isinstance(exc, TimeoutError) and exc.errno is None:
        error, text = RequestTimeoutError, "Client deadline exceeded"
    return error(f"{text}; {completion_text(dispatched)}", phase=phase, cause=exc, dispatched=dispatched)


def _wrap_connection(factory: Any, scope: _Scope, *args: Any, **kwargs: Any) -> Any:
    conn = factory(*args, **kwargs)
    conn._create_connection = scope.create_connection
    orig_connect = conn.connect

    def tracked_connect() -> None:
        orig_connect()
        try:
            scope.attach(conn.sock)
            scope.mark_dispatched()
        except BaseException:
            conn.close()
            raise

    conn.connect = tracked_connect
    return conn


class _TrackedHTTPHandler(urllib.request.HTTPHandler):
    def http_open(self, req: urllib.request.Request) -> Any:
        scope: _Scope = getattr(req, "_sbx_scope")
        return self.do_open(
            lambda *a, **kw: _wrap_connection(http.client.HTTPConnection, scope, *a, **kw),
            req,
        )


class _TrackedHTTPSHandler(urllib.request.HTTPSHandler):
    def https_open(self, req: urllib.request.Request) -> Any:
        scope: _Scope = getattr(req, "_sbx_scope")
        return self.do_open(
            lambda *a, **kw: _wrap_connection(http.client.HTTPSConnection, scope, *a, **kw),
            req,
            context=self._context,
        )


class _NoRedirectHandler(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req: Any, fp: Any, code: int, msg: str, headers: Any, newurl: str) -> None:
        return None


class TrackedResponse:
    """Context manager keeping the deadline watcher tied to response lifetime."""

    def __init__(self, response: Any, scope: _Scope) -> None:
        self.response = response
        self.scope = scope

    def __getattr__(self, name: str) -> Any:
        return getattr(self.response, name)

    def __enter__(self) -> TrackedResponse:
        return self

    def __exit__(self, *args: Any) -> None:
        try:
            self.response.close()
        finally:
            self.scope.close()


def read_chunk(response: Any, size: int, scope: _Scope) -> bytes:
    """Read what has arrived, up to `size` bytes, without passing the client deadline."""
    scope.check()
    raw_fp = getattr(getattr(response, "fp", None), "raw", None)
    sock = getattr(raw_fp, "_sock", None)
    if sock is not None:
        try:
            sock.settimeout(max(0.001, scope.deadline - time.monotonic()))
        except OSError:
            pass
    try:
        chunk: bytes = response.read1(size)
    except (OSError, http.client.HTTPException) as exc:
        scope.check()
        raise _transport_error(exc, phase=scope.phase, dispatched=True) from exc
    return chunk


def read_bounded_bytes(response: Any, limit: int, scope: _Scope) -> bytearray:
    """Read an HTTP response body under strict byte and monotonic-time caps."""
    raw = bytearray()
    while not response.isclosed():
        chunk = read_chunk(response, min(65536, limit + 1 - len(raw)), scope)
        if not chunk:
            break
        raw.extend(chunk)
        if len(raw) > limit:
            raise ResponseError(f"Response exceeds client byte budget ({limit} bytes)", phase=scope.phase)
    scope.check()
    missing = getattr(response, "length", None)
    if missing:
        raise ResponseError(
            "Truncated HTTP response body; completion unknown",
            phase=scope.phase,
            cause=http.client.IncompleteRead(b"", missing),
        )
    return raw


def encode_multipart_file(
    filename: str,
    data: bytes,
    content_type: str = "application/octet-stream",
) -> tuple[bytes, str]:
    """Encode a single multipart/form-data file upload using field name 'file'."""
    safe_name = filename.replace("\\", "_").replace('"', "_").replace("\r", "_").replace("\n", "_")
    if not safe_name:
        safe_name = "upload.bin"
    if any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in content_type):
        raise InvalidRequestError("Content-Type contains disallowed control characters")
    boundary = f"sandboxapi-{os.urandom(16).hex()}"
    while boundary.encode("ascii") in data:
        boundary = f"sandboxapi-{os.urandom(16).hex()}"
    head = (
        f"--{boundary}\r\n"
        f'Content-Disposition: form-data; name="file"; filename="{safe_name}"\r\n'
        f"Content-Type: {content_type}\r\n\r\n"
    ).encode("utf-8")
    tail = f"\r\n--{boundary}--\r\n".encode("utf-8")
    return head + data + tail, f"multipart/form-data; boundary={boundary}"


class HTTPTransport:
    """Channel-bound HTTP(S) transport for SandboxAPI."""

    def __init__(
        self,
        *,
        auth: str,
        api_key: str,
        base_url: str,
        timeout: float = 170.0,
        max_response_bytes: int = MAX_JSON_RESPONSE_BYTES,
        user_agent: str = DEFAULT_USER_AGENT,
        use_env_proxy: bool = False,
    ) -> None:
        self.auth = auth
        self.api_key = api_key
        self.base_url = base_url
        self.timeout = validate_positive_budget(timeout)
        if type(max_response_bytes) is not int or not 1 <= max_response_bytes <= 64 * 1024 * 1024:
            raise InvalidRequestError("max_response_bytes must be an integer between 1 byte and 64 MiB")
        self.max_response_bytes = max_response_bytes
        self.user_agent = user_agent
        handlers: list[Any] = [_NoRedirectHandler(), _TrackedHTTPHandler(), _TrackedHTTPSHandler()]
        if not use_env_proxy:
            handlers.insert(0, urllib.request.ProxyHandler({}))
        self.opener = urllib.request.build_opener(*handlers)

    def _auth_headers(self) -> dict[str, str]:
        if self.auth == "direct":
            return {"Authorization": f"Bearer {self.api_key}"}
        return {
            "X-RapidAPI-Key": self.api_key,
            "X-RapidAPI-Host": RAPIDAPI_HOST_HEADER,
        }

    def open_raw(
        self,
        method: str,
        endpoint: str,
        *,
        data: bytes | None = None,
        content_type: str | None = "application/json",
        accept: str = "application/json",
        timeout: float | None = None,
        cancel: threading.Event | None = None,
        idempotency_key: str | None = None,
        phase: str = "request",
    ) -> TrackedResponse:
        validate_endpoint(endpoint)
        validate_idempotency_key(idempotency_key, self.auth, method)
        budget = self.timeout if timeout is None else validate_positive_budget(timeout)
        deadline = time.monotonic() + budget

        headers = {"Accept": accept, "User-Agent": self.user_agent, **self._auth_headers()}
        if content_type is not None:
            headers["Content-Type"] = content_type
        if idempotency_key is not None:
            headers["Idempotency-Key"] = idempotency_key

        if cancel is not None and cancel.is_set():
            raise CancelledError("Caller cancelled; the request was not sent", phase=phase, dispatched=False)

        req = urllib.request.Request(self.base_url + endpoint, data=data, method=method, headers=headers)
        scope = _Scope(deadline, cancel, phase=phase)
        setattr(req, "_sbx_scope", scope)

        try:
            response = self.opener.open(req, timeout=budget)
        except urllib.error.HTTPError as exc:
            cancelled_err: CancelledError | None = None
            status = exc.code
            hdr_map = dict(exc.headers.items()) if exc.headers is not None else {}
            # A run that hit its time limit answers 408 with its full result.
            limit = self.max_response_bytes if status == 408 else MAX_ERROR_RESPONSE_BYTES
            try:
                raw_err = b""
                if exc.fp is not None:
                    try:
                        with error_context(parse_response_meta(hdr_map), status=status):
                            raw_err = bytes(read_bounded_bytes(exc.fp, limit, scope))
                    except CancelledError as err:
                        cancelled_err = err
                    except UnknownOutcomeError:
                        # Stalled, cut off or too large: the status and headers already say enough.
                        raw_err = b""
            finally:
                exc.close()
                scope.close()
            if cancelled_err is not None:
                raise cancelled_err from None
            raise self._decode_http_error(method, status, hdr_map, raw_err, phase=phase) from None
        except (OSError, http.client.HTTPException) as exc:
            scope.close()
            scope.check()
            # urllib wraps what goes wrong before the response in URLError.
            cause = getattr(exc, "reason", None) if isinstance(exc, urllib.error.URLError) else exc
            if not isinstance(cause, BaseException):
                cause = exc
            raise _transport_error(cause, phase=phase, dispatched=scope.dispatched) from cause
        except ValueError as exc:
            scope.close()
            if scope.dispatched:
                raise
            # http.client refuses header values that it cannot send, before it connects.
            raise InvalidRequestError("user_agent or content_type is not a valid HTTP header value") from exc
        except BaseException:
            scope.close()
            raise
        return TrackedResponse(response, scope)

    def _decode_http_error(
        self,
        method: str,
        status: int,
        headers: dict[str, str],
        raw_body: bytes,
        *,
        phase: str,
    ) -> APIError | UnknownOutcomeError:
        code = "HTTP_ERROR"
        message = ""
        reason: str | None = None
        field: str | None = None
        body_retry_after: str | None = None

        parsed: Any = None
        if raw_body:
            try:
                parsed = parse_strict_json(raw_body, phase="error")
            except ResponseError:
                pass
        body = parsed if isinstance(parsed, dict) else {}
        err_obj = body.get("error")
        if isinstance(err_obj, dict):
            code = sanitize_error_code(err_obj.get("code"))
            if isinstance(err_obj.get("message"), str):
                message = err_obj["message"]
            if isinstance(err_obj.get("reason"), str) and err_obj["reason"]:
                reason = err_obj["reason"]
            if isinstance(err_obj.get("field"), str) and err_obj["field"]:
                field = err_obj["field"]
            if isinstance(err_obj.get("retry_after"), str) and err_obj["retry_after"].strip():
                body_retry_after = err_obj["retry_after"].strip()
        elif isinstance(body.get("message"), str):
            # The RapidAPI gateway answers {"message": "..."} for its own refusals.
            message = sanitize_message(body["message"])

        meta = parse_response_meta(headers, body_retry_after=body_retry_after)
        if not isinstance(err_obj, dict):
            if status == 408 and body.get("status") == "timeout":
                try:
                    return ExecutionTimeoutError(
                        status,
                        "EXECUTION_TIMEOUT",
                        message="Code execution timed out",
                        request_id=meta.request_id,
                        meta=meta,
                        result=parse_execution_result(body, meta=meta, phase=phase),
                    )
                except ResponseError:
                    pass
            if method != "GET" and (status in (502, 504) or 520 <= status <= 599):
                # A gateway lost contact with SandboxAPI, which may still have done the work.
                gateway_err = UnknownOutcomeError(
                    f"Gateway answered HTTP {status} during {phase}; completion unknown",
                    phase=phase,
                    status=status,
                    server_message=message,
                )
                gateway_err.request_id = meta.request_id
                gateway_err.account_request_id = meta.account_request_id
                return gateway_err
        return make_api_error(
            status,
            code,
            message=message,
            reason=reason,
            field=field,
            retry_after=meta.retry_after,
            retry_after_raw=meta.retry_after_raw,
            request_id=meta.request_id,
            meta=meta,
        )

    def request_json(
        self,
        method: str,
        endpoint: str,
        body: Any = None,
        *,
        timeout: float | None = None,
        cancel: threading.Event | None = None,
        idempotency_key: str | None = None,
        max_response_bytes: int | None = None,
        phase: str = "request",
    ) -> tuple[Any, ResponseMeta, int]:
        data: bytes | None = None
        content_type: str | None = None
        if body is not None:
            try:
                data = json.dumps(body, ensure_ascii=False, allow_nan=False).encode("utf-8")
            except (TypeError, ValueError) as exc:
                raise InvalidRequestError(f"Request body is not valid finite JSON: {exc}") from exc
            if len(data) > MAX_REQUEST_BODY_BYTES:
                raise InvalidRequestError("Encoded request exceeds the shared 2 MiB HTTP envelope")
            content_type = "application/json"

        limit = self.max_response_bytes if max_response_bytes is None else max_response_bytes
        tracked = self.open_raw(
            method,
            endpoint,
            data=data,
            content_type=content_type,
            accept="application/json",
            timeout=timeout,
            cancel=cancel,
            idempotency_key=idempotency_key,
            phase=phase,
        )
        with tracked as response:
            hdr_map = dict(response.headers.items()) if response.headers is not None else {}
            meta = parse_response_meta(hdr_map)
            with error_context(meta, status=response.status):
                if method == "DELETE" and response.status != 204:
                    raise ResponseError("Unconfirmed deletion: expected HTTP 204 No Content", phase=phase)
                if response.status == 204:
                    return None, meta, response.status
                raw = read_bounded_bytes(response.response, limit, response.scope)
                return parse_strict_json(raw, phase=phase), meta, response.status
