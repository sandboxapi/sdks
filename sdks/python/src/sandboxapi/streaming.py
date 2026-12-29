"""Bounded Server-Sent Events (SSE) parser and streaming execution helper."""

from __future__ import annotations

import codecs
import json
import re
import threading
from collections.abc import Callable, Iterable, Iterator
from typing import Any

from .errors import (
    APIError,
    InvalidRequestError,
    ResponseError,
    SandboxError,
    UnknownOutcomeError,
    make_api_error,
)
from .models import ResponseMeta, StreamOutcome, StreamOutcomeKind
from .transport import HTTPTransport, read_chunk
from .validation import (
    MAX_REQUEST_BODY_BYTES,
    parse_response_meta,
    parse_stream_result,
    parse_strict_json,
    sanitize_error_code,
    validate_positive_budget,
)

# The server caps each output stream at 1 MiB of raw bytes, but may send one event per
# output line and replaces every invalid byte with a 3-byte U+FFFD.
DEFAULT_MAX_STREAM_WIRE_BYTES = 48 * 1024 * 1024
DEFAULT_MAX_STREAM_OUTPUT_BYTES = 4 * 1024 * 1024

_LINE_END = re.compile(r"\r\n?|\n")
_KNOWN_EVENTS = frozenset({"stdout", "stderr", "result", "error"})


def iter_sse_events(
    chunks: Iterable[bytes],
    *,
    max_bytes: int = DEFAULT_MAX_STREAM_WIRE_BYTES,
) -> Iterator[tuple[str, Any]]:
    """Incrementally parse UTF-8 SSE frames across arbitrary chunk/CRLF boundaries.

    Events with an unknown name are skipped unparsed, so a later server can add them.
    """
    decoder = codecs.getincrementaldecoder("utf-8")("strict")
    partial_line: list[str] = []
    after_cr = False
    event_name = "message"
    data_lines: list[str] = []
    seen_bytes = 0

    for chunk in chunks:
        seen_bytes += len(chunk)
        if seen_bytes > max_bytes:
            raise ResponseError("STREAM_BYTE_BUDGET", phase="stream")
        try:
            text = decoder.decode(chunk)
        except UnicodeDecodeError as exc:
            raise ResponseError("MALFORMED_STREAM_UTF8", phase="stream", cause=exc) from exc
        if not text:
            continue
        # A CRLF split over two chunks: the CR already ended the line.
        pos = 1 if after_cr and text[0] == "\n" else 0
        after_cr = text[-1] == "\r"
        for line_end in _LINE_END.finditer(text, pos):
            partial_line.append(text[pos : line_end.start()])
            pos = line_end.end()
            line = "".join(partial_line)
            partial_line.clear()
            if line == "":
                if data_lines and event_name in _KNOWN_EVENTS:
                    payload = "\n".join(data_lines).encode("utf-8")
                    yield event_name, parse_strict_json(payload, phase="stream")
                event_name = "message"
                data_lines = []
                continue
            field, _, value = line.partition(":")
            value = value[1:] if value.startswith(" ") else value
            if field == "event":
                event_name = value
            elif field == "data":
                data_lines.append(value)
        partial_line.append(text[pos:])

    try:
        decoder.decode(b"", final=True)
    except UnicodeDecodeError as exc:
        raise ResponseError("MALFORMED_STREAM_UTF8", phase="stream", cause=exc) from exc


def stream_execute(
    transport: HTTPTransport,
    body: dict[str, Any],
    *,
    timeout: float | None = None,
    max_output_bytes: int = DEFAULT_MAX_STREAM_OUTPUT_BYTES,
    max_wire_bytes: int = DEFAULT_MAX_STREAM_WIRE_BYTES,
    cancel: threading.Event | None = None,
    idempotency_key: str | None = None,
    on_stdout: Callable[[str], None] | None = None,
    on_stderr: Callable[[str], None] | None = None,
) -> StreamOutcome:
    """Execute code via POST /v1/execute/stream and require a terminal result/error event."""
    if type(max_output_bytes) is not int or max_output_bytes < 1:
        raise InvalidRequestError("max_output_bytes must be an integer >= 1")
    if type(max_wire_bytes) is not int or max_wire_bytes < 1024:
        raise InvalidRequestError("max_wire_bytes must be an integer >= 1024")
    if timeout is not None:
        validate_positive_budget(timeout)

    try:
        encoded = json.dumps(body, ensure_ascii=False, allow_nan=False).encode("utf-8")
    except (TypeError, ValueError) as exc:
        raise InvalidRequestError(f"Request body is not valid finite JSON: {exc}") from exc
    if len(encoded) > MAX_REQUEST_BODY_BYTES:
        raise InvalidRequestError("Encoded request exceeds the shared 2 MiB HTTP envelope")

    out_buf: dict[str, bytearray] = {"stdout": bytearray(), "stderr": bytearray()}
    meta: ResponseMeta | None = None
    status: int | None = None

    def current_text() -> tuple[str, str]:
        return (
            out_buf["stdout"].decode("utf-8", errors="ignore"),
            out_buf["stderr"].decode("utf-8", errors="ignore"),
        )

    callback_error: SandboxError | None = None

    def deliver(callback: Callable[[str], None], text: str) -> None:
        nonlocal callback_error
        try:
            callback(text)
        except SandboxError as exc:
            callback_error = exc
            raise

    try:
        tracked = transport.open_raw(
            "POST",
            "/v1/execute/stream",
            data=encoded,
            content_type="application/json",
            accept="text/event-stream",
            timeout=timeout,
            cancel=cancel,
            idempotency_key=idempotency_key,
            phase="stream",
        )
        with tracked as response:
            hdr_map = dict(response.headers.items()) if response.headers is not None else {}
            meta, status = parse_response_meta(hdr_map), response.status
            ct = (response.headers.get("Content-Type") or "").split(";", 1)[0].strip().lower()
            if ct != "text/event-stream":
                raise ResponseError("EXPECTED_EVENT_STREAM", phase="stream")

            inner = response.response

            def chunk_iter() -> Iterator[bytes]:
                while not inner.isclosed():
                    chunk = read_chunk(inner, 16384, response.scope)
                    if not chunk:
                        break
                    yield chunk
                response.scope.check()

            for ev_name, payload in iter_sse_events(chunk_iter(), max_bytes=max_wire_bytes):
                if ev_name in ("stdout", "stderr"):
                    if not isinstance(payload, dict) or not isinstance(payload.get("data"), str):
                        raise ResponseError("MALFORMED_OUTPUT", phase="stream")
                    text_piece = payload["data"]
                    piece_bytes = text_piece.encode("utf-8")
                    buf = out_buf[ev_name]
                    if len(buf) + len(piece_bytes) > max_output_bytes:
                        keep = max_output_bytes - len(buf)
                        if keep > 0:
                            buf.extend(piece_bytes[:keep])
                        raise ResponseError("OUTPUT_BYTE_BUDGET", phase="stream")
                    buf.extend(piece_bytes)
                    callback = on_stdout if ev_name == "stdout" else on_stderr
                    if callback is not None:
                        deliver(callback, text_piece)
                        if cancel is not None and cancel.is_set():
                            response.scope.check()
                elif ev_name == "result":
                    parsed_result = parse_stream_result(payload)
                    stdout_text, stderr_text = current_text()
                    return StreamOutcome(
                        kind="stream_result",
                        stdout=stdout_text,
                        stderr=stderr_text,
                        result=parsed_result,
                        meta=meta,
                    )
                elif ev_name == "error":
                    stdout_text, stderr_text = current_text()
                    err_code = payload.get("code") if isinstance(payload, dict) and isinstance(payload.get("code"), str) else None
                    err_msg = payload.get("message") if isinstance(payload, dict) and isinstance(payload.get("message"), str) else None
                    return StreamOutcome(
                        kind="stream_error",
                        stdout=stdout_text,
                        stderr=stderr_text,
                        error_code=err_code,
                        error_message=err_msg,
                        error=make_api_error(
                            response.status,
                            sanitize_error_code(err_code),
                            message=err_msg or "",
                            request_id=meta.request_id,
                            meta=meta,
                        ),
                        meta=meta,
                    )

            raise ResponseError("MISSING_FINAL_RESULT", phase="stream")
    except (APIError, UnknownOutcomeError) as err:
        # An SDK error from the caller's own callback is not an outcome of this stream.
        if err is callback_error:
            raise
        stdout_text, stderr_text = current_text()
        if isinstance(err, APIError):
            return StreamOutcome(
                kind="api_error",
                stdout=stdout_text,
                stderr=stderr_text,
                error_code=err.code,
                error_message=err.message or None,
                error=err,
                meta=err.meta,
            )
        if meta is not None:
            err.status = status
            err.request_id = meta.request_id
            err.account_request_id = meta.account_request_id
        incomplete = isinstance(err, ResponseError)
        kind: StreamOutcomeKind = "stream_incomplete" if incomplete else "stream_completion_unknown"
        if not err.dispatched:
            kind = "not_dispatched"
        return StreamOutcome(
            kind=kind,
            stdout=stdout_text,
            stderr=stderr_text,
            error_code=str(err.args[0]) if incomplete else None,
            error=err,
            meta=meta,
        )
