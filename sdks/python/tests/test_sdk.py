"""Loopback HTTP, hardening, file CRUD, and v4.3/v4.4 compatibility tests."""

from __future__ import annotations

import json
import threading
import time
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from sandboxapi import (
    APIError,
    AuthenticationError,
    CancelledError,
    ConflictError,
    ExecutionRequest,
    NetworkPolicy,
    NotFoundError,
    PayloadTooLargeError,
    PermissionDeniedError,
    RateLimitError,
    RequestTimeoutError,
    ResponseError,
    SandboxAPI,
    ServiceUnavailableError,
    UnknownOutcomeError,
    UnsupportedFeatureError,
    ValidationError,
    clean_session_file_path,
)

RESULT = {
    "id": "exec_fixture",
    "language": "python3",
    "status": "completed",
    "stdout": "5050\n",
    "stderr": "",
    "exit_code": 0,
    "execution_time_ms": 12,
    "memory_used_kb": 8192,
    "timeout": 10,
    "created_at": "2026-12-06T12:00:00Z",
}

SESSION_V43 = {
    "id": "sess_v43_1",
    "language": "python3",
    "idle_ttl": 300,
    "created_at": "2026-12-06T12:00:00Z",
    "expires_at": "2026-12-06T12:05:00Z",
}

SESSION_V44 = {
    **SESSION_V43,
    "id": "sess_v44_1",
    "interpreter_mode": "persistent",
}


class LoopbackHandler(BaseHTTPRequestHandler):
    disable_nagle_algorithm = True

    def log_message(self, *args) -> None:
        return

    def do_GET(self) -> None:
        self._handle()

    def do_POST(self) -> None:
        self._handle()

    def do_PUT(self) -> None:
        self._handle()

    def do_DELETE(self) -> None:
        self._handle()

    def _handle(self) -> None:
        length = int(self.headers.get("Content-Length", "0"))
        raw_body = self.rfile.read(length) if length > 0 else b""
        parsed_body = None
        ct = self.headers.get("Content-Type", "")
        if raw_body and ct.startswith("application/json"):
            parsed_body = json.loads(raw_body.decode("utf-8"))
        self.server.requests.append((self.command, self.path, dict(self.headers), raw_body, parsed_body))  # type: ignore[attr-defined]
        reply = self.server.replies.pop(0)  # type: ignore[attr-defined]
        try:
            if reply.get("slow_headers"):
                for byte in b"HTTP/1.0 200 OK\r\nX-Slow: " + b"d" * 60:
                    self.wfile.write(bytes([byte]))
                    self.wfile.flush()
                    time.sleep(0.02)
                return
            status = reply.get("status", 200)
            self.send_response(status)
            if "type" in reply:
                self.send_header("Content-Type", reply["type"])
            elif status != 204:
                self.send_header("Content-Type", "application/json")
            for k, v in reply.get("headers", {}).items():
                self.send_header(k, v)
            self.end_headers()
            if "chunks" in reply:
                for chunk in reply["chunks"]:
                    self.wfile.write(chunk)
                    self.wfile.flush()
                    time.sleep(reply.get("chunk_delay", 0.02))
            elif status != 204:
                payload = reply.get("raw")
                if payload is None:
                    payload = json.dumps(reply.get("body", RESULT)).encode("utf-8")
                self.wfile.write(payload)
        except (BrokenPipeError, ConnectionResetError):
            pass


class SandboxSDKTests(unittest.TestCase):
    def setUp(self) -> None:
        self.server = ThreadingHTTPServer(("127.0.0.1", 0), LoopbackHandler)
        self.server.requests = []  # type: ignore[attr-defined]
        self.server.replies = []  # type: ignore[attr-defined]
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        self.origin = f"http://127.0.0.1:{self.server.server_port}"

    def tearDown(self) -> None:
        self.server.shutdown()
        self.server.server_close()
        self.thread.join()

    def client(self, auth: str = "direct", **kwargs) -> SandboxAPI:
        if auth == "direct":
            return SandboxAPI(direct_key="sbx_test_direct_key", base_url=self.origin, **kwargs)
        return SandboxAPI(api_key="rapid_test_key", auth="rapidapi", base_url=self.origin, **kwargs)

    def test_auth_channels_auto_detect_and_env_conflicts(self) -> None:
        direct = SandboxAPI("sbx_auto_key", base_url=self.origin)
        self.assertEqual(direct.channel, "direct")
        rapid = SandboxAPI("rapid_plain_key", base_url=self.origin)
        self.assertEqual(rapid.channel, "rapidapi")

        # Alias resolution + conflict check
        env_ok = {"SANDBOXAPI_API_KEY": "sbx_env_1", "SANDBOXAPI_KEY": "sbx_env_1"}
        self.assertEqual(SandboxAPI(base_url=self.origin, environ=env_ok).channel, "direct")
        with self.assertRaises(ValueError):
            SandboxAPI(
                base_url=self.origin,
                environ={"SANDBOXAPI_API_KEY": "sbx_one", "SANDBOXAPI_KEY": "sbx_two"},
            )
        # Never fall back across channels
        with self.assertRaises(ValueError):
            SandboxAPI(auth="direct", base_url=self.origin, environ={"SANDBOXAPI_RAPIDAPI_KEY": "rapid_only"})
        with self.assertRaises(ValueError):
            SandboxAPI(auth="rapidapi", base_url=self.origin, environ={"SANDBOXAPI_KEY": "sbx_only"})
        # Reject cross-channel origins including trailing dots & unsafe origins
        for kwargs in (
            {"direct_key": "sbx_1", "base_url": "https://sandboxapi.p.rapidapi.com"},
            {"direct_key": "sbx_1", "base_url": "https://sandboxapi.p.rapidapi.com."},
            {"api_key": "rapid_1", "auth": "rapidapi", "base_url": "https://api.sandboxapi.dev"},
            {"direct_key": "sbx_1", "base_url": "http://api.sandboxapi.dev"},
            {"direct_key": "sbx_1", "base_url": "https://user:pass@api.sandboxapi.dev"},
            {"direct_key": "sbx_1", "base_url": "https://api.sandboxapi.dev/v1"},
            {"direct_key": "sbx_1", "api_key": "rapid_1"},
        ):
            with self.assertRaises(ValueError):
                SandboxAPI(**kwargs)

    def test_headers_quota_and_no_redirect(self) -> None:
        self.server.replies = [
            {
                "body": RESULT,
                "headers": {
                    "X-Quota-Limit": "10000",
                    "X-Quota-Remaining": "0",
                    "X-Quota-Reset": "1798761600",
                    "X-RateLimit-Limit": "30",
                    "X-RateLimit-Remaining": "29",
                    "X-Request-ID": "req_edge_1",
                    "X-Account-Request-ID": "req_abc123",
                },
            },
            {"status": 302, "headers": {"Location": f"{self.origin}/v1/leaked"}},
        ]
        c = self.client("direct")
        res = c.execute("print(5050)", idempotency_key="idem-001")
        self.assertTrue(res.ok)
        self.assertEqual(res.stdout, "5050\n")
        assert res.meta is not None
        self.assertEqual((res.meta.quota.limit, res.meta.quota.remaining, res.meta.quota.reset_at), (10000, 0, 1798761600))
        self.assertEqual(res.meta.rate_limit.remaining, 29)
        self.assertEqual((res.meta.request_id, res.meta.account_request_id), ("req_edge_1", "req_abc123"))
        req_headers = {k.lower(): v for k, v in self.server.requests[0][2].items()}
        self.assertEqual(req_headers["authorization"], "Bearer sbx_test_direct_key")
        self.assertEqual(req_headers["idempotency-key"], "idem-001")
        self.assertNotIn("x-rapidapi-key", req_headers)

        # Redirect refused without following
        with self.assertRaises(APIError) as caught:
            c.execute("print(1)")
        self.assertEqual(caught.exception.status, 302)
        self.assertEqual(len(self.server.requests), 2)

        # RapidAPI rejects Idempotency-Key locally
        with self.assertRaises(ValueError):
            self.client("rapidapi").execute("print(1)", idempotency_key="idem-rapid")

    def test_error_subclasses_and_no_reflected_message_in_str(self) -> None:
        cases = [
            (400, "UNSUPPORTED_LANGUAGE", ValidationError),
            (401, "UNAUTHORIZED", AuthenticationError),
            (403, "SESSIONS_FORBIDDEN", PermissionDeniedError),
            (404, "JOB_NOT_FOUND", NotFoundError),
            (409, "SESSION_NOT_QUIESCENT", ConflictError),
            (413, "SESSION_STORAGE_EXCEEDED", PayloadTooLargeError),
            (429, "RATE_LIMITED", RateLimitError),
            (503, "SERVICE_UNAVAILABLE", ServiceUnavailableError),
        ]
        for status, code, exc_cls in cases:
            self.server.replies = [
                {
                    "status": status,
                    "headers": {"X-Quota-Limit": "500", "X-Quota-Remaining": "0", "X-Quota-Reset": "1798761600"},
                    "body": {
                        "error": {
                            "code": code,
                            "message": "secret-prose-should-not-appear-in-str",
                            "reason": "retryable" if status in (429, 503) else "invalid_field",
                            "field": "language" if status == 400 else "",
                            "retry_after": "9" if status in (429, 503) else "",
                        }
                    },
                }
            ]
            with self.assertRaises(exc_cls) as caught:
                self.client().execute("print(1)")
            err = caught.exception
            self.assertEqual((err.status, err.code), (status, code))
            self.assertNotIn("secret-prose", str(err))
            self.assertEqual(err.message, "secret-prose-should-not-appear-in-str")
            assert err.quota is not None
            self.assertEqual(err.quota.remaining, 0)
            if status in (429, 503):
                self.assertEqual(err.retry_after, 9.0)

    def test_v44_persistent_session_and_v43_silent_downgrade_guard(self) -> None:
        # Local fail-closed validation rejects non-Python or network-enabled persistent sessions BEFORE HTTP
        c = self.client()
        with self.assertRaises(ValueError):
            c.create_session("javascript", interpreter_mode="persistent")
        with self.assertRaises(ValueError):
            c.create_session("python3", network=NetworkPolicy(enabled=True), interpreter_mode="persistent")
        with self.assertRaises(ValueError):
            c.create_session("python3", interpreter_mode="invalid")  # type: ignore[arg-type]
        self.assertEqual(self.server.requests, [])

        # Default create_session omits interpreter_mode so v4.3 works cleanly
        self.server.replies = [{"status": 201, "body": SESSION_V43}]
        s43 = c.create_session("python3")
        self.assertNotIn("interpreter_mode", self.server.requests[-1][4])
        self.assertIsNone(s43.interpreter_mode)
        self.assertEqual(s43.effective_interpreter_mode, "fresh")

        # Explicit persistent against v4.3 server that omits interpreter_mode -> auto DELETE + UnsupportedFeatureError
        self.server.replies = [{"status": 201, "body": SESSION_V43}, {"status": 204}]
        with self.assertRaises(UnsupportedFeatureError) as caught:
            c.create_session("python3", interpreter_mode="persistent")
        self.assertEqual(caught.exception.session_id, "sess_v43_1")
        self.assertEqual(caught.exception.cleanup, "closed")
        self.assertEqual([r[:2] for r in self.server.requests[-2:]], [("POST", "/v1/sessions"), ("DELETE", "/v1/sessions/sess_v43_1")])

        # Explicit persistent against v4.4 server -> succeeds & triggers on_kernel_restart callback
        restarts = []
        self.server.replies = [
            {"status": 201, "body": SESSION_V44},
            {
                "body": {
                    "session_id": "sess_v44_1",
                    "status": "completed",
                    "stdout": "42\n",
                    "stderr": "",
                    "exit_code": 0,
                    "execution_time_ms": 9,
                    "kernel_restarted": True,
                    "expires_at": "2026-12-06T12:05:00Z",
                }
            },
            {"status": 204},
        ]
        with c.open_session("python3", interpreter_mode="persistent", on_kernel_restart=restarts.append) as sess:
            self.assertEqual(sess.info.interpreter_mode, "persistent")
            run = sess.execute("print(42)")
            self.assertTrue(run.ok)
            self.assertTrue(run.kernel_restarted)
        self.assertEqual(len(restarts), 1)
        self.assertEqual(sess.cleanup_status, "closed")

    def test_session_context_manager_preserves_original_exception(self) -> None:
        self.server.replies = [{"status": 201, "body": SESSION_V43}, {"status": 503, "body": {"error": {"code": "SERVICE_UNAVAILABLE"}}}]
        c = self.client()
        handle = None
        with self.assertRaises(RuntimeError) as caught:
            with c.open_session("python3") as s:
                handle = s
                raise RuntimeError("caller failure")
        self.assertEqual(str(caught.exception), "caller failure")
        assert handle is not None
        self.assertEqual(handle.cleanup_status, "unconfirmed")

    def test_session_files_raw_multipart_download_delete_and_path_guards(self) -> None:
        for bad_path in ("", "../secret", "a\\b", "dir/", "a/b/c/d/e/f", ".exec/run", ".local/lib", "node_modules/pkg", "bad\x00name"):
            with self.assertRaises(ValueError):
                clean_session_file_path(bad_path)
        self.assertEqual(clean_session_file_path("/data/my orders.csv"), "data/my orders.csv")

        c = self.client()
        self.server.replies = [
            {"body": {"path": "data/my orders.csv", "size_bytes": 5, "total_bytes": 5, "content_type": "text/csv; charset=utf-8"}},
            {"body": {"path": "data/chart.png", "size_bytes": 4, "total_bytes": 9, "content_type": "image/png"}},
            {"body": {"session_id": "sess_v43_1", "files": [{"path": "data/chart.png", "size_bytes": 4, "content_type": "image/png"}], "total": 1, "total_bytes": 4, "truncated": False}},
            {
                "type": "image/png",
                "headers": {"Content-Disposition": 'attachment; filename="chart.png"', "X-Content-Type-Options": "nosniff"},
                "raw": b"\x89PNG",
            },
            {"status": 204},
        ]
        up1 = c.upload_session_file("sess_v43_1", "data/my orders.csv", "a,b\n1", content_type="text/csv")
        self.assertEqual(up1.path, "data/my orders.csv")
        self.assertEqual(self.server.requests[0][1], "/v1/sessions/sess_v43_1/files/data/my%20orders.csv")

        up2 = c.upload_session_file("sess_v43_1", "data/chart.png", b"\x89PNG", content_type="image/png", multipart=True)
        self.assertEqual(up2.total_bytes, 9)
        req2_ct = {k.lower(): v for k, v in self.server.requests[1][2].items()}["content-type"]
        self.assertTrue(req2_ct.startswith("multipart/form-data; boundary=sandboxapi-"))
        self.assertIn(b'name="file"; filename="chart.png"', self.server.requests[1][3])

        listed = c.list_session_files("sess_v43_1")
        self.assertEqual(listed.total, 1)

        dl = c.download_session_file("sess_v43_1", "data/chart.png")
        self.assertEqual(dl.data, b"\x89PNG")
        self.assertTrue(dl.nosniff)
        self.assertEqual(dl.content_disposition, 'attachment; filename="chart.png"')

        c.delete_session_file("sess_v43_1", "data/chart.png")
        self.assertEqual(self.server.requests[-1][:2], ("DELETE", "/v1/sessions/sess_v43_1/files/data/chart.png"))

    def test_discovery_batch_async_and_sse_streaming(self) -> None:
        c = self.client()
        self.server.replies = [
            {"body": {"status": "healthy", "version": "4.3.0", "docker": "connected", "redis": "connected", "managed_https_egress": "connected", "uptime_seconds": 100}},
            {"body": {"packages": [{"name": "pandas", "version": "2.2.3", "language": "python3", "manager": "pip", "source": "preinstalled"}], "total": 1, "returned": 1, "truncated": False, "coverage": {"preinstalled_manifest": True, "curated_allowlist": True}}},
            {"body": {"results": [RESULT], "total": 1, "completed": 1, "failed": 0}},
            {"status": 202, "body": {"job_id": "job_1", "status": "queued", "poll_url": "/v1/executions/job_1"}},
            {"headers": {"Retry-After": "0"}, "body": {"job_id": "job_1", "status": "running"}},
            {"body": {"job_id": "job_1", "status": "succeeded", "result": RESULT}},
            {"status": 204},
            {
                "type": "text/event-stream",
                "chunk_delay": 0.0,
                "chunks": [
                    b": keepalive\r\nevent: stdout\r",
                    b'\ndata: {"data":"hel"}\r\n\r\nevent: stdout\ndata: {"data":"lo"}\n\n',
                    b'event: result\ndata: {"status":"completed","exit_code":0,"execution_time_ms":5}\n\n',
                ],
            },
            {
                "type": "text/event-stream",
                "chunk_delay": 0.0,
                "chunks": [b'event: stdout\ndata: {"data":"partial"}\n\n'],
            },
        ]
        self.assertEqual(c.health().version, "4.3.0")
        pkgs = c.packages(language="python3", manager="pip", q="pan", source="preinstalled", limit=10)
        self.assertEqual(pkgs.packages[0].name, "pandas")
        self.assertIn("manager=pip", self.server.requests[1][1])
        self.assertIn("source=preinstalled", self.server.requests[1][1])

        batch = c.batch([ExecutionRequest(language="python3", code="print(5050)")])
        self.assertEqual(batch.completed, 1)

        job = c.run_async("print(5050)", max_polls=5, max_seconds=5)
        self.assertTrue(job.is_terminal)
        c.cancel("job_1")

        seen: list[str] = []
        streamed = c.stream("print('hello')", on_stdout=seen.append)
        self.assertEqual(streamed.kind, "stream_result")
        self.assertEqual(streamed.stdout, "hello")
        self.assertEqual(seen, ["hel", "lo"])
        assert streamed.result is not None and streamed.result.ok

        # EOF without terminal event -> stream_incomplete preserving partial output
        incomplete = c.stream("print('partial')")
        self.assertEqual(incomplete.kind, "stream_incomplete")
        self.assertEqual(incomplete.stdout, "partial")

    def test_hardening_slow_drip_cancel_malformed_and_short_read(self) -> None:
        # Malformed JSON and oversized responses fail with ResponseError and zero retries
        for reply in ({"raw": b"not-json"}, {"raw": b"x" * 2000}):
            self.server.replies = [reply]
            before = len(self.server.requests)
            outcome = self.client(timeout=5.0, max_response_bytes=1000).execute_with_outcome("print(1)")
            self.assertEqual(outcome["kind"], "completion_unknown")
            self.assertIsInstance(outcome["error"], ResponseError)
            self.assertEqual(len(self.server.requests), before + 1)

        # Slow-drip headers and body interrupted by monotonic deadline well before full ~1.6s drip
        for reply in ({"chunks": [b" "] * 80}, {"slow_headers": True}):
            self.server.replies = [reply]
            before = len(self.server.requests)
            started = time.monotonic()
            outcome = self.client(timeout=0.15, max_response_bytes=1000).execute_with_outcome("print(1)")
            self.assertEqual(outcome["kind"], "completion_unknown")
            self.assertIsInstance(outcome["error"], RequestTimeoutError)
            self.assertLess(time.monotonic() - started, 0.8)
            self.assertEqual(len(self.server.requests), before + 1)

        # Caller cancellation interrupts headers, body, and SSE stream
        for reply, is_stream in (
            ({"slow_headers": True}, False),
            ({"chunks": [b" "] * 80}, False),
            ({"type": "text/event-stream", "chunks": [b": ping\n\n"] * 80}, True),
        ):
            self.server.replies = [reply]
            cancel = threading.Event()
            timer = threading.Timer(0.08, cancel.set)
            timer.start()
            started = time.monotonic()
            if is_stream:
                out = self.client().stream("print(1)", cancel=cancel)
                self.assertIn(out.kind, ("stream_incomplete", "stream_completion_unknown"))
            else:
                with self.assertRaises(CancelledError):
                    self.client().execute("print(1)", cancel=cancel)
            timer.join()
            self.assertLess(time.monotonic() - started, 0.8)

        # Short Content-Length body & duplicate JSON keys & NaN rejected
        raw = json.dumps(RESULT).encode()
        self.server.replies = [
            {"raw": raw, "headers": {"Content-Length": str(len(raw) + 10)}},
            {"raw": b'{"id":"a","id":"b","language":"python3","status":"completed","stdout":"","stderr":"","exit_code":0}'},
            {"raw": b'{"id":"a","language":"python3","status":"completed","stdout":"","stderr":"","exit_code":0,"extra":NaN}'},
            {"status": 503, "raw": b"x" * 70000},
        ]
        for _ in range(3):
            with self.assertRaises(ResponseError):
                self.client().execute("print(1)")
        # Oversized error body stays bounded and keeps status
        with self.assertRaises(ServiceUnavailableError) as caught:
            self.client().execute("print(1)")
        self.assertEqual((caught.exception.status, caught.exception.code), (503, "HTTP_ERROR"))

        # Batch budget works separately from single response budget
        big_single = json.dumps(RESULT).encode()
        self.server.replies = [{"raw": big_single}]
        with self.assertRaises(ResponseError):
            self.client(max_response_bytes=50, max_batch_response_bytes=4096).execute("print(1)")
        self.server.replies = [{"body": {"results": [RESULT], "total": 1, "completed": 1, "failed": 0}}]
        batch = self.client(max_response_bytes=50, max_batch_response_bytes=4096).batch([{"language": "python3", "code": "print(1)"}])
        self.assertEqual(batch.total, 1)

    def test_security_rules_and_strict_parsing(self) -> None:
        from sandboxapi import is_compatible_server_version
        from sandboxapi.validation import parse_async_submission, parse_caller_capabilities

        # Direct sbx_ keys rejected whenever resolved channel is rapidapi
        with self.assertRaises(ValueError):
            SandboxAPI(api_key="sbx_live_direct_secret", auth="rapidapi")
        with self.assertRaises(ValueError):
            SandboxAPI(auth="rapidapi", environ={"SANDBOXAPI_RAPIDAPI_KEY": "sbx_live_direct_secret"})

        # Canonicalized authority, explicit allow_custom_origin, label-boundary cross-channel blocks
        self.assertEqual(
            SandboxAPI(direct_key="sbx_1", base_url="https://API.SANDBOXAPI.DEV:443/").base_url,
            "https://api.sandboxapi.dev",
        )
        for bad_kwargs in (
            {"direct_key": "sbx_1", "base_url": "https://api.sandboxapi.dev:8443"},
            {"direct_key": "sbx_1", "base_url": "https://proxy.example.com"},
            {"direct_key": "sbx_1", "base_url": "https://sandboxapi.p.%72apidapi.com", "allow_custom_origin": True},
            {"direct_key": "sbx_1", "base_url": "https://other.p.rapidapi.com", "allow_custom_origin": True},
            {"api_key": "rapid_1", "auth": "rapidapi", "base_url": "https://api-eu.sandboxapi.dev", "allow_custom_origin": True},
        ):
            with self.assertRaises(ValueError):
                SandboxAPI(**bad_kwargs)
        custom = SandboxAPI(direct_key="sbx_1", base_url="https://proxy.example.com:8443", allow_custom_origin=True)
        self.assertEqual(custom.base_url, "https://proxy.example.com:8443")

        # Idempotency-Key restricted to POST
        with self.assertRaises(ValueError):
            self.client()._transport.open_raw("GET", "/v1/health", idempotency_key="idem-get")

        # Strict /v1/me limits parsing (no reflected prose in ValueError, no bool("false"))
        for bad_limits in (
            {"sync_timeout_max_seconds": "secret-prose-value"},
            {"sessions_enabled": "false"},
            {"max_batch_items": -1},
        ):
            payload = {
                "channel": "direct_api",
                "billing_channel": "direct",
                "tier": "PRO",
                "languages": ["python3"],
                "limits": bad_limits,
                "quota": {"known": False},
                "billing_rules": {},
            }
            with self.assertRaises(ResponseError) as caught:
                parse_caller_capabilities(payload)
            self.assertNotIn("secret-prose-value", str(caught.exception))

        # Filenames & package queries containing '..' allowed; traversal & unsafe response paths rejected
        c = self.client()
        self.server.replies = [
            {"body": {"path": "data/report..final.csv", "size_bytes": 3, "total_bytes": 3, "content_type": "text/csv"}},
            {"body": {"packages": [], "total": 0, "returned": 0, "truncated": False, "coverage": {"preinstalled_manifest": True, "curated_allowlist": True}}},
            {"body": {"path": "../escape.csv", "size_bytes": 3, "total_bytes": 3, "content_type": "text/csv"}},
        ]
        up = c.upload_session_file("sess_1", "data/report..final.csv", "1,2", content_type="text/csv")
        self.assertEqual(up.path, "data/report..final.csv")
        cat = c.packages(q="foo..bar")
        self.assertEqual(cat.total, 0)
        with self.assertRaises(ResponseError):
            c.upload_session_file("sess_1", "safe.csv", "1,2")

        # Whitelist & omit unspecified timeout/stdin across execute, session_execute, handle.execute, batch
        self.server.replies = [
            {"body": RESULT},
            {"status": 201, "body": SESSION_V43},
            {"body": {"session_id": "sess_v43_1", "status": "completed", "stdout": "ok\n", "stderr": "", "exit_code": 0}},
            {"body": {"session_id": "sess_v43_1", "status": "completed", "stdout": "ok\n", "stderr": "", "exit_code": 0}},
            {"status": 204},
            {"body": {"results": [RESULT], "total": 1, "completed": 1, "failed": 0}},
        ]
        c.execute("print(1)")
        self.assertEqual(self.server.requests[-1][4], {"language": "python3", "code": "print(1)"})
        with c.open_session("python3") as h:
            h.execute("x = 1")
            self.assertEqual(self.server.requests[-1][4], {"code": "x = 1"})
            c.session_execute(h.id, "x = 2", stdin="", timeout=7)
            self.assertEqual(self.server.requests[-1][4], {"code": "x = 2", "stdin": "", "timeout": 7})
        c.batch([{"language": "python3", "code": "print(1)", "extra_ignored": 123, "network": {"enabled": False, "evil": 1}}])
        self.assertEqual(
            self.server.requests[-1][4],
            {"executions": [{"language": "python3", "code": "print(1)", "network": {"enabled": False}}]},
        )

        # Pre-create close_timeout validation & coalesced concurrent close()
        before = len(self.server.requests)
        with self.assertRaises(ValueError):
            c.open_session("python3", close_timeout=-1)
        self.assertEqual(len(self.server.requests), before)

        self.server.replies = [{"status": 201, "body": SESSION_V43}, {"status": 204}]
        h2 = c.open_session("python3")
        results: list[str] = []
        t1 = threading.Thread(target=lambda: results.append(h2.close()))
        t2 = threading.Thread(target=lambda: results.append(h2.close()))
        t1.start(); t2.start(); t1.join(); t2.join()
        self.assertEqual(results, ["closed", "closed"])
        delete_reqs = [r for r in self.server.requests if r[0] == "DELETE" and r[1] == "/v1/sessions/sess_v43_1"]
        self.assertEqual(len(delete_reqs), 2)  # 1 from earlier with-block + 1 from concurrent h2.close()

        # Relaxed same-origin poll_url, preserved punctuated X-Request-ID, execute_with_outcome error
        sub_abs = parse_async_submission(
            {"job_id": "job_9", "status": "queued", "poll_url": "https://api.sandboxapi.dev/v1/executions/job_9"},
            expected_origin="https://api.sandboxapi.dev",
        )
        self.assertEqual(sub_abs.poll_url, "/v1/executions/job_9")
        with self.assertRaises(ResponseError):
            parse_async_submission(
                {"job_id": "job_9", "status": "queued", "poll_url": "https://evil.example/v1/executions/job_9"},
                expected_origin="https://api.sandboxapi.dev",
            )
        self.server.replies = [
            {
                "status": 429,
                "headers": {"X-Request-ID": "edge.eu:req/42"},
                "body": {"error": {"code": "RATE_LIMITED", "message": "slow down"}},
            }
        ]
        outcome = c.execute_with_outcome("print(1)")
        self.assertEqual(outcome["kind"], "api_error")
        self.assertEqual(outcome["request_id"], "edge.eu:req/42")
        self.assertIsInstance(outcome["error"], RateLimitError)
        self.assertTrue(is_compatible_server_version("4.3.0"))
        self.assertTrue(is_compatible_server_version("4.4.0"))
        self.assertFalse(is_compatible_server_version("4.2.9"))
        self.assertFalse(is_compatible_server_version("not-semver"))

    def test_session_handle_full_methods_and_cleanup_outcomes(self) -> None:
        c = self.client()
        status_body = {
            **SESSION_V43,
            "status": "active",
            "last_used_at": "2026-12-06T12:00:02Z",
            "remaining_ttl_seconds": 298,
        }
        install_body = {
            "session_id": "sess_v43_1",
            "manager": "pip",
            "status": "completed",
            "installed": [{"name": "pandas", "version": "2.2.3", "source": "curated"}],
            "skipped": [],
            "execution_time_ms": 42,
            "cache_hit_rate": 1.0,
        }
        self.server.replies = [
            {"status": 201, "body": SESSION_V43},
            {"body": status_body},
            {"body": install_body},
            {"body": {"path": "a.csv", "size_bytes": 3, "total_bytes": 3, "content_type": "text/csv"}},
            {"body": {"session_id": "sess_v43_1", "files": [{"path": "a.csv", "size_bytes": 3, "content_type": "text/csv"}], "total": 1, "total_bytes": 3, "truncated": False}},
            {"type": "text/csv", "headers": {"X-Content-Type-Options": "nosniff"}, "raw": b"1,2"},
            {"status": 204},
            {"status": 404, "body": {"error": {"code": "SESSION_NOT_FOUND", "message": "gone"}}},
        ]
        with c.open_session("python3") as h:
            st = h.status()
            self.assertEqual(st.status, "active")
            inst = h.install("pip", ["pandas"], hashes={"pandas": ["sha256:abc"]}, upgrade=True)
            self.assertEqual(inst.status, "completed")
            self.assertEqual(self.server.requests[-1][4]["hashes"], {"pandas": ["sha256:abc"]})
            self.assertEqual(self.server.requests[-1][4]["options"], {"upgrade": True, "no_deps": True})
            up = h.upload_file("a.csv", "1,2", content_type="text/csv")
            self.assertEqual(up.path, "a.csv")
            self.assertEqual(h.list_files().total, 1)
            dl = h.download_file("a.csv")
            self.assertEqual(dl.data, b"1,2")
            h.delete_file("a.csv")
        self.assertEqual(h.cleanup_status, "already_expired")

        # Cleanup returning 200 on DELETE or 500 marks unconfirmed and preserves user exception
        self.server.replies = [
            {"status": 201, "body": SESSION_V43},
            {"status": 200, "body": {"deleted": True}},
        ]
        with self.assertRaisesRegex(RuntimeError, "user-boom"):
            with c.open_session("python3") as h_err:
                raise RuntimeError("user-boom")
        self.assertEqual(h_err.cleanup_status, "unconfirmed")

        # Mismatched session id on get_session raises ResponseError
        self.server.replies = [{"body": {**status_body, "id": "sess_other"}}]
        with self.assertRaises(ResponseError):
            c.get_session("sess_v43_1")

        # v4.3 silent-downgrade cleanup outcomes: already_expired & unconfirmed
        self.server.replies = [
            {"status": 201, "body": SESSION_V43},
            {"status": 404, "body": {"error": {"code": "SESSION_NOT_FOUND", "message": "gone"}}},
            {"status": 201, "body": SESSION_V43},
            {"status": 500, "body": {"error": {"code": "INTERNAL_ERROR", "message": "boom"}}},
        ]
        with self.assertRaises(UnsupportedFeatureError) as e1:
            c.create_session("python3", interpreter_mode="persistent")
        self.assertEqual(e1.exception.cleanup, "already_expired")
        with self.assertRaises(UnsupportedFeatureError) as e2:
            c.create_session("python3", interpreter_mode="persistent")
        self.assertEqual(e2.exception.cleanup, "unconfirmed")

    def test_sse_edge_cases_incomplete_read_and_stress(self) -> None:
        import http.client
        from unittest import mock

        c = self.client()
        stderr_seen: list[str] = []
        # 1. stderr + multi-line data + unknown event + error frame
        self.server.replies = [
            {
                "type": "text/event-stream",
                "chunk_delay": 0,
                "chunks": [
                    b"event: custom\ndata: {}\n\n",
                    b"event: stderr\ndata: {\"data\":\"warn\"}\n\n",
                    b"event: error\ndata: {\"code\":\"RUNTIME_ERR\",\"message\":\"bad\"}\n\n",
                ],
            },
            # 2. HTTP 429 on stream -> api_error outcome
            {"status": 429, "body": {"error": {"code": "RATE_LIMITED", "message": "slow"}}},
            # 3. Wrong Content-Type -> EXPECTED_EVENT_STREAM
            {"type": "application/json", "body": RESULT},
            # 4. Output byte budget overflow (splits multi-byte UTF-8 safely)
            {
                "type": "text/event-stream",
                "chunk_delay": 0,
                "chunks": [b"event: stdout\ndata: {\"data\":\"12345\xc3\xa9\"}\n\n"],
            },
            # 5. Wire byte budget overflow
            {
                "type": "text/event-stream",
                "chunk_delay": 0,
                "chunks": [b": " + b"a" * 1200 + b"\n\n"],
            },
            # 6. Malformed UTF-8 bytes
            {"type": "text/event-stream", "chunk_delay": 0, "chunks": [b"\xff\xfe\n\n"]},
            # 7. Malformed stdout payload
            {"type": "text/event-stream", "chunk_delay": 0, "chunks": [b"event: stdout\ndata: {\"data\":123}\n\n"]},
            # 8. O(N) stress: 2,000 small SSE chunks
            {
                "type": "text/event-stream",
                "chunk_delay": 0,
                "chunks": [b'event: stdout\ndata: {"data":"x"}\n\n' * 2000, b'event: result\ndata: {"status":"completed","exit_code":0}\n\n'],
            },
        ]
        out1 = c.stream("print(1)", on_stderr=stderr_seen.append)
        self.assertEqual((out1.kind, out1.stderr, out1.error_code), ("stream_error", "warn", "RUNTIME_ERR"))
        self.assertEqual(stderr_seen, ["warn"])

        out2 = c.stream("print(1)")
        self.assertEqual((out2.kind, out2.error_code), ("api_error", "RATE_LIMITED"))

        out3 = c.stream("print(1)")
        self.assertEqual((out3.kind, out3.error_code), ("stream_incomplete", "EXPECTED_EVENT_STREAM"))

        out4 = c.stream("print(1)", max_output_bytes=6)
        self.assertEqual((out4.kind, out4.error_code, out4.stdout), ("stream_incomplete", "OUTPUT_BYTE_BUDGET", "12345"))

        out5 = c.stream("print(1)", max_wire_bytes=1024)
        self.assertEqual((out5.kind, out5.error_code), ("stream_incomplete", "STREAM_BYTE_BUDGET"))

        out6 = c.stream("print(1)")
        self.assertEqual((out6.kind, out6.error_code), ("stream_incomplete", "MALFORMED_STREAM_UTF8"))

        out7 = c.stream("print(1)")
        self.assertEqual((out7.kind, out7.error_code), ("stream_incomplete", "MALFORMED_OUTPUT"))

        started = time.monotonic()
        out8 = c.stream("print(1)")
        self.assertEqual((out8.kind, len(out8.stdout)), ("stream_result", 2000))
        self.assertLess(time.monotonic() - started, 2.0)

        # 9. Simulated http.client.IncompleteRead mid-stream -> stream_completion_unknown
        class BrokenResp:
            headers = {"Content-Type": "text/event-stream"}
            def isclosed(self): return False
            def read1(self, _n): raise http.client.IncompleteRead(b"partial")
            def close(self): pass

        class FakeTracked:
            response = BrokenResp()
            headers = response.headers
            status = 200
            class scope:
                deadline = time.monotonic() + 5.0
                phase = "stream"
                @staticmethod
                def check(): pass
            def __enter__(self): return self
            def __exit__(self, *a): pass

        with mock.patch.object(c._transport, "open_raw", return_value=FakeTracked()):
            out9 = c.stream("print(1)")
        self.assertEqual(out9.kind, "stream_completion_unknown")

        # Stream input validation guards
        with self.assertRaises(ValueError):
            c.stream("print(1)", max_output_bytes=0)
        with self.assertRaises(ValueError):
            c.stream("print(1)", max_wire_bytes=100)
        with self.assertRaises(ValueError):
            c.stream("x" * (2 * 1024 * 1024))

    def test_polling_backoff_models_and_validation_boundaries(self) -> None:
        from sandboxapi.validation import (
            parse_async_job,
            parse_async_submission,
            parse_batch_result,
            parse_caller_capabilities,
            parse_execution_result,
            parse_health_status,
            parse_install_result,
            parse_language_list,
            parse_package_catalog,
            parse_retry_after,
            parse_session_file_list,
            parse_session_info,
            parse_session_list,
            parse_session_result,
            parse_stream_result,
            validate_endpoint,
        )

        c = self.client()
        # wait_for_job transient 429/503 backoff + HTTP-date Retry-After + exhaustion
        sleeps: list[float] = []
        now_box = [100.0]
        def fake_clock() -> float:
            return now_box[0]
        def fake_sleep(d: float) -> None:
            sleeps.append(d)
            now_box[0] += d

        self.server.replies = [
            {"status": 429, "headers": {"Retry-After": "1"}, "body": {"error": {"code": "RATE_LIMITED", "message": "wait"}}},
            {"status": 503, "headers": {"Retry-After": "Wed, 21 Oct 2015 07:28:00 GMT"}, "body": {"error": {"code": "SERVICE_UNAVAILABLE", "message": "busy"}}},
            {"body": {"job_id": "job_bk", "status": "running"}},
        ]
        with self.assertRaises(UnknownOutcomeError) as exhausted:
            c.wait_for_job("job_bk", max_polls=3, max_seconds=30, clock=fake_clock, sleep=fake_sleep)
        self.assertEqual(exhausted.exception.known_job_id, "job_bk")
        self.assertEqual(sleeps, [1.0, 1.5])

        # Pre-cancelled event raises CancelledError before dispatch
        pre_cancel = threading.Event()
        pre_cancel.set()
        before = len(self.server.requests)
        with self.assertRaises(CancelledError):
            c.execute("print(1)", cancel=pre_cancel)
        self.assertEqual(len(self.server.requests), before)

        # Discovery/input validation guards
        with self.assertRaises(ValueError):
            c.packages(source="bogus")
        with self.assertRaises(ValueError):
            c.packages(limit=501)
        with self.assertRaises(ValueError):
            c.batch([])
        with self.assertRaises(ValueError):
            c.install_packages("sess_1", "pip", [])
        with self.assertRaises(ValueError):
            c.upload_session_file("sess_1", "big.bin", b"a" * (5 * 1024 * 1024 + 1))
        with self.assertRaises(ValueError):
            c.upload_session_file("sess_1", "bad.txt", b"hi", content_type="text/plain\r\nX-Inject: 1")
        with self.assertRaises(ValueError):
            c.run_async("print(1)", max_polls=0)

        # ExecutionRequest & NetworkPolicy serialization
        req_payload = ExecutionRequest(
            language="python3",
            code="print(1)",
            timeout=5,
            stdin="",
            network=NetworkPolicy(enabled=True, allowed_domains=("example.com",)),
        ).to_payload()
        self.assertEqual(req_payload["network"], {"enabled": True, "allowed_domains": ["example.com"]})

        # Retry-After HTTP date & malformed cases
        secs, _ = parse_retry_after("Wed, 21 Oct 2015 07:28:00 GMT", now=1445412470.0)
        self.assertEqual(secs, 10.0)
        self.assertEqual(parse_retry_after("not-a-date")[0], None)

        # Endpoint traversal & percent-encoded slash/dot guards
        for bad_ep in ("/v2/execute", "/v1/../etc", "/v1/%2e%2e/etc", "/v1/a%2fb", "/v1/a%5cb", "/v1/x#frag", "/v1/x\n"):
            with self.assertRaises(ValueError):
                validate_endpoint(bad_ep)

        # Malformed parser rejection coverage
        for fn in (
            lambda: parse_execution_result("not-dict"),
            lambda: parse_execution_result({"id": "a", "language": "py", "status": 7, "exit_code": 0, "stdout": "", "stderr": ""}),
            lambda: parse_execution_result({"id": "", "language": "py", "status": "completed", "exit_code": 0, "stdout": "", "stderr": ""}),
            lambda: parse_execution_result({"status": "completed", "exit_code": True, "stdout": "", "stderr": ""}),
            lambda: parse_execution_result({"id": "a", "language": "py", "status": "completed", "exit_code": 0, "stdout": "", "stderr": "", "truncated": "yes"}),
            lambda: parse_execution_result({"id": "a", "language": "py", "status": "completed", "exit_code": 0, "stdout": "", "stderr": "", "timeout": -1}),
            lambda: parse_batch_result({"results": [], "total": 1, "completed": 0, "failed": 0}, 1),
            lambda: parse_language_list({"languages": [{"id": "py"}]}),
            lambda: parse_health_status({"status": "ok", "version": "4.3.0", "uptime_seconds": -1}),
            lambda: parse_caller_capabilities({"channel": "direct"}),
            lambda: parse_package_catalog({"packages": [], "total": 0, "returned": 0, "truncated": False, "coverage": {"preinstalled_manifest": "yes"}}),
            lambda: parse_async_submission({"job_id": "j1", "status": "", "poll_url": "/v1/executions/j1"}),
            lambda: parse_async_job({"job_id": "j1", "status": "succeeded"}, "j1"),
            lambda: parse_async_job({"job_id": "j1", "status": "failed"}, "j1"),
            lambda: parse_session_info({"id": "s1", "language": "py", "idle_ttl": 0, "created_at": "x", "expires_at": "y"}),
            lambda: parse_session_info({**SESSION_V43, "interpreter_mode": 7}),
            lambda: parse_session_info({**SESSION_V43, "status": True}),
            lambda: parse_session_list({"sessions": [], "total": -1}),
            lambda: parse_session_result({"session_id": "wrong"}, "s1"),
            lambda: parse_session_file_list({"session_id": "s1", "files": [{"path": "../bad", "size_bytes": 1, "content_type": "text/plain"}], "total": 1, "total_bytes": 1, "truncated": False}, "s1"),
            lambda: parse_install_result({"session_id": "s1", "manager": "pip", "status": "completed", "installed": [], "skipped": [], "cache_hit_rate": True}, "s1", "pip"),
            lambda: parse_stream_result({"status": "completed", "exit_code": 0, "timeout": -1}),
        ):
            with self.assertRaises(ResponseError):
                fn()


if __name__ == "__main__":
    unittest.main()
