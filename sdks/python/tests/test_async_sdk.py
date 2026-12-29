"""Unit and loopback tests for AsyncSandboxAPI and AsyncSessionHandle."""

from __future__ import annotations

import asyncio
import concurrent.futures
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import inspect
import json
import threading
import time
import unittest
from typing import Any

from sandboxapi import (
    AsyncSandboxAPI,
    AsyncSessionHandle,
    NotFoundError,
    RequestTimeoutError,
    ResponseError,
    SandboxAPI,
    UnknownOutcomeError,
    UnsupportedFeatureError,
    ValidationError,
)


class _AsyncTestServer:
    def __init__(self) -> None:
        self.requests: list[tuple[str, str, bytes]] = []
        self.poll_count = 0
        self.session_deletes: list[str] = []
        self.handler_hook: Any = None
        outer = self

        class Handler(BaseHTTPRequestHandler):
            disable_nagle_algorithm = True

            def log_message(self, format: str, *args: Any) -> None:
                return

            def _read_body(self) -> bytes:
                length = int(self.headers.get("Content-Length") or "0")
                return self.rfile.read(length) if length > 0 else b""

            def _send_json(self, status: int, obj: Any, headers: dict[str, str] | None = None) -> None:
                raw = json.dumps(obj).encode("utf-8")
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(raw)))
                self.send_header("X-Quota-Limit", "1000")
                self.send_header("X-Quota-Remaining", "999")
                for k, v in (headers or {}).items():
                    self.send_header(k, v)
                self.end_headers()
                self.wfile.write(raw)

            def _dispatch(self, method: str) -> None:
                body = self._read_body()
                outer.requests.append((method, self.path, body))
                if outer.handler_hook is not None and outer.handler_hook(self, method, self.path, body):
                    return

                if method == "GET" and self.path == "/v1/health":
                    self._send_json(
                        200,
                        {
                            "status": "healthy",
                            "version": "4.4.0",
                            "docker": "connected",
                            "redis": "connected",
                            "managed_https_egress": "ready",
                            "uptime_seconds": 120,
                        },
                    )
                    return

                if method == "GET" and self.path == "/v1/languages":
                    self._send_json(
                        200,
                        {"languages": [{"id": "python3", "name": "Python", "version": "3.12"}]},
                    )
                    return

                if method == "POST" and self.path == "/v1/execute":
                    req = json.loads(body.decode("utf-8"))
                    if req.get("code") == "SLEEP":
                        time.sleep(2.0)
                    self._send_json(
                        200,
                        {
                            "id": "exec_async_1",
                            "status": "completed",
                            "language": req.get("language", "python3"),
                            "stdout": f"out:{req.get('code', '')}\n",
                            "stderr": "",
                            "exit_code": 0,
                            "execution_time_ms": 5,
                            "memory_used_kb": 1024,
                            "timeout": 10,
                            "created_at": "2026-12-07T00:00:00Z",
                            "truncated": False,
                        },
                    )
                    return

                if method == "POST" and self.path == "/v1/execute/stream":
                    self.send_response(200)
                    self.send_header("Content-Type", "text/event-stream")
                    self.end_headers()
                    frames = (
                        b'event: stdout\ndata: {"data":"part1:"}\n\n',
                        b'event: stderr\ndata: {"data":"warn\\n"}\n\n',
                        b'event: stdout\ndata: {"data":"part2\\n"}\n\n',
                        b'event: result\ndata: {"status":"completed","exit_code":0,"execution_time_ms":4,"timeout":10,"truncated":false}\n\n',
                    )
                    for frame in frames:
                        self.wfile.write(frame)
                        self.wfile.flush()
                    return

                if method == "POST" and self.path == "/v1/execute/batch":
                    req = json.loads(body.decode("utf-8"))
                    n = len(req["executions"])
                    self._send_json(
                        200,
                        {
                            "results": [
                                {
                                    "id": f"b_{i}",
                                    "status": "completed",
                                    "language": item["language"],
                                    "stdout": item["code"],
                                    "stderr": "",
                                    "exit_code": 0,
                                }
                                for i, item in enumerate(req["executions"])
                            ],
                            "total": n,
                            "completed": n,
                            "failed": 0,
                        },
                    )
                    return

                if method == "POST" and self.path == "/v1/execute?async=true":
                    self._send_json(
                        202,
                        {
                            "job_id": "job_async_1",
                            "status": "queued",
                            "poll_url": "/v1/executions/job_async_1",
                        },
                    )
                    return

                if method == "GET" and self.path == "/v1/executions/job_async_1":
                    outer.poll_count += 1
                    if outer.poll_count <= 1:
                        self._send_json(
                            200,
                            {"job_id": "job_async_1", "status": "queued", "language": "python3"},
                            headers={"Retry-After": "0"},
                        )
                    else:
                        self._send_json(
                            200,
                            {
                                "job_id": "job_async_1",
                                "status": "succeeded",
                                "language": "python3",
                                "result": {
                                    "id": "job_async_1",
                                    "status": "completed",
                                    "language": "python3",
                                    "stdout": "done\n",
                                    "stderr": "",
                                    "exit_code": 0,
                                },
                            },
                        )
                    return

                if method == "DELETE" and self.path == "/v1/executions/job_async_1":
                    self.send_response(204)
                    self.end_headers()
                    return

                if method == "POST" and self.path == "/v1/sessions":
                    req = json.loads(body.decode("utf-8"))
                    if req.get("memory_limit") == "downgrade-v43":
                        # Simulate v4.3 server omitting interpreter_mode
                        self._send_json(
                            201,
                            {
                                "id": "sess_v43_down",
                                "language": "python3",
                                "idle_ttl": 300,
                                "created_at": "2026-12-07T00:00:00Z",
                                "expires_at": "2026-12-07T00:05:00Z",
                            },
                        )
                        return
                    resp: dict[str, Any] = {
                        "id": "sess_async_1",
                        "language": req.get("language", "python3"),
                        "idle_ttl": 300,
                        "created_at": "2026-12-07T00:00:00Z",
                        "expires_at": "2026-12-07T00:05:00Z",
                    }
                    if req.get("interpreter_mode"):
                        resp["interpreter_mode"] = req["interpreter_mode"]
                    self._send_json(201, resp)
                    return

                if method == "GET" and self.path == "/v1/sessions":
                    self._send_json(
                        200,
                        {
                            "sessions": [
                                {
                                    "id": "sess_async_1",
                                    "language": "python3",
                                    "status": "active",
                                    "idle_ttl": 300,
                                    "created_at": "2026-12-07T00:00:00Z",
                                    "expires_at": "2026-12-07T00:05:00Z",
                                    "interpreter_mode": "persistent",
                                }
                            ],
                            "total": 1,
                        },
                    )
                    return

                if method == "GET" and self.path == "/v1/sessions/sess_async_1":
                    self._send_json(
                        200,
                        {
                            "id": "sess_async_1",
                            "language": "python3",
                            "status": "active",
                            "idle_ttl": 300,
                            "created_at": "2026-12-07T00:00:00Z",
                            "expires_at": "2026-12-07T00:05:00Z",
                            "interpreter_mode": "persistent",
                        },
                    )
                    return

                if method == "POST" and self.path == "/v1/sessions/sess_async_1/execute":
                    req = json.loads(body.decode("utf-8"))
                    self._send_json(
                        200,
                        {
                            "session_id": "sess_async_1",
                            "status": "completed",
                            "stdout": f"sess:{req['code']}\n",
                            "stderr": "",
                            "exit_code": 0,
                            "execution_time_ms": 3,
                            "expires_at": "2026-12-07T00:05:00Z",
                            "kernel_restarted": req["code"] == "RESTART",
                        },
                    )
                    return

                if method == "POST" and self.path == "/v1/sessions/sess_async_1/install":
                    self._send_json(
                        200,
                        {
                            "session_id": "sess_async_1",
                            "manager": "pip",
                            "status": "completed",
                            "installed": [{"name": "httpx", "version": "0.28.1", "source": "curated"}],
                            "skipped": [],
                        },
                    )
                    return

                if method == "PUT" and self.path == "/v1/sessions/sess_async_1/files/data/a.txt":
                    self._send_json(
                        200,
                        {
                            "path": "data/a.txt",
                            "size_bytes": len(body),
                            "total_bytes": len(body),
                            "content_type": "text/plain",
                        },
                    )
                    return

                if method == "GET" and self.path == "/v1/sessions/sess_async_1/files":
                    self._send_json(
                        200,
                        {
                            "session_id": "sess_async_1",
                            "files": [
                                {"path": "data/a.txt", "size_bytes": 5, "content_type": "text/plain"}
                            ],
                            "total": 1,
                            "total_bytes": 5,
                            "truncated": False,
                        },
                    )
                    return

                if method == "GET" and self.path == "/v1/sessions/sess_async_1/files/data/a.txt":
                    raw = b"hello"
                    self.send_response(200)
                    self.send_header("Content-Type", "text/plain")
                    self.send_header("X-Content-Type-Options", "nosniff")
                    self.send_header("Content-Length", str(len(raw)))
                    self.end_headers()
                    self.wfile.write(raw)
                    return

                if method == "DELETE" and self.path == "/v1/sessions/sess_async_1/files/data/a.txt":
                    self.send_response(204)
                    self.end_headers()
                    return

                if method == "DELETE" and self.path.startswith("/v1/sessions/"):
                    sid = self.path.rsplit("/", 1)[-1]
                    outer.session_deletes.append(sid)
                    if sid == "sess_expired":
                        self._send_json(404, {"error": {"code": "SESSION_NOT_FOUND", "message": "gone"}})
                        return
                    if sid == "sess_503_spoof":
                        self._send_json(503, {"error": {"code": "SESSION_NOT_FOUND", "message": "upstream"}})
                        return
                    if sid == "sess_slow_close":
                        time.sleep(0.18)
                        self.send_response(204)
                        self.end_headers()
                        return
                    self.send_response(204)
                    self.end_headers()
                    return

                self._send_json(404, {"error": {"code": "NOT_FOUND", "message": "missing"}})

            def do_GET(self) -> None:
                self._dispatch("GET")

            def do_POST(self) -> None:
                self._dispatch("POST")

            def do_PUT(self) -> None:
                self._dispatch("PUT")

            def do_DELETE(self) -> None:
                self._dispatch("DELETE")

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self.server.server_port}"
        self.thread = threading.Thread(
            target=self.server.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True
        )
        self.thread.start()

    def close(self) -> None:
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=2.0)


class AsyncSandboxAPITests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.srv = _AsyncTestServer()
        self.client = AsyncSandboxAPI(direct_key="sbx_async_test", base_url=self.srv.url)

    async def asyncTearDown(self) -> None:
        self.srv.close()

    async def test_core_discovery_execute_batch_and_async_polling(self) -> None:
        async with self.client as c:
            self.assertEqual(c.channel, "direct")
            self.assertEqual(c.auth, "direct")
            self.assertEqual(c.base_url, self.srv.url)
            self.assertGreater(c.timeout, 0)
            self.assertGreater(c.max_response_bytes, 0)
            self.assertGreater(c.max_batch_response_bytes, 0)

            h = await c.health()
            self.assertEqual(h.status, "healthy")
            langs = await c.languages()
            self.assertEqual(langs.languages[0].id, "python3")

            res = await c.execute("print(1)")
            self.assertTrue(res.ok)
            self.assertEqual(res.stdout, "out:print(1)\n")
            self.assertIsNotNone(c.last_meta)
            assert c.last_meta is not None
            self.assertEqual(c.last_meta.quota.remaining, 999)

            outcome = await c.execute_with_outcome("print(2)")
            self.assertEqual(outcome["kind"], "program_result")
            self.assertTrue(outcome["succeeded"])

            batch = await c.batch([{"language": "python3", "code": "a"}, {"language": "python3", "code": "b"}])
            self.assertEqual(batch.total, 2)

            job = await c.run_async("print(3)", max_polls=5, max_seconds=5.0)
            self.assertTrue(job.is_terminal)
            self.assertEqual(job.status, "succeeded")
            assert job.result is not None
            self.assertEqual(job.result.stdout, "done\n")

            await c.cancel("job_async_1")

    async def test_stream_supports_async_and_sync_callbacks(self) -> None:
        seen_out: list[str] = []
        seen_err: list[str] = []

        async def on_out(chunk: str) -> None:
            await asyncio.sleep(0)
            seen_out.append(chunk)

        def on_err(chunk: str) -> None:
            seen_err.append(chunk)

        outcome = await self.client.stream("print('hi')", on_stdout=on_out, on_stderr=on_err)
        self.assertEqual(outcome.kind, "stream_result")
        self.assertEqual(seen_out, ["part1:", "part2\n"])
        self.assertEqual(seen_err, ["warn\n"])
        self.assertEqual(outcome.stdout, "part1:part2\n")
        self.assertEqual(outcome.stderr, "warn\n")

    async def test_async_session_handle_files_restart_callback_and_downgrade_guard(self) -> None:
        restarts: list[str] = []

        async def on_restart(res: Any) -> None:
            await asyncio.sleep(0)
            restarts.append(res.session_id)

        session = await self.client.open_session(
            "python3",
            interpreter_mode="persistent",
            on_kernel_restart=on_restart,
        )
        self.assertIsInstance(session, AsyncSessionHandle)
        async with session as s:
            info = await s.status()
            self.assertEqual(info.effective_interpreter_mode, "persistent")
            self.assertEqual((await self.client.list_sessions()).total, 1)

            r1 = await s.execute("x = 1")
            self.assertTrue(r1.ok)
            self.assertEqual(restarts, [])

            r2 = await s.execute("RESTART")
            self.assertTrue(r2.kernel_restarted)
            self.assertEqual(restarts, ["sess_async_1"])

            inst = await s.install("pip", ["httpx==0.28.1"])
            self.assertEqual(inst.installed[0].name, "httpx")

            up = await s.upload_file("data/a.txt", "hello", content_type="text/plain")
            self.assertEqual(up.size_bytes, 5)
            listed = await s.list_files()
            self.assertEqual(listed.total, 1)
            dl = await s.download_file("data/a.txt")
            self.assertEqual(dl.data, b"hello")
            self.assertTrue(dl.nosniff)
            await s.delete_file("data/a.txt")

        self.assertEqual(session.cleanup_status, "closed")
        self.assertIn("sess_async_1", self.srv.session_deletes)
        # Idempotent close does not re-issue DELETE
        before = len(self.srv.session_deletes)
        self.assertEqual(await session.close(), "closed")
        self.assertEqual(len(self.srv.session_deletes), before)

        # v4.3 silent downgrade guard cleans up automatically
        with self.assertRaises(UnsupportedFeatureError) as ctx:
            await self.client.create_session(
                "python3",
                interpreter_mode="persistent",
                memory_limit="downgrade-v43",
            )
        self.assertEqual(ctx.exception.cleanup, "closed")
        self.assertIn("sess_v43_down", self.srv.session_deletes)

    async def test_task_cancellation_aborts_in_flight_request_promptly(self) -> None:
        started = time.monotonic()
        task = asyncio.create_task(self.client.execute("SLEEP"))
        await asyncio.sleep(0.08)
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task
        elapsed = time.monotonic() - started
        self.assertLess(elapsed, 0.8)

    async def test_wait_for_job_exhaustion_and_invalid_args(self) -> None:
        self.srv.poll_count = -5  # stay queued on first poll
        with self.assertRaises(UnknownOutcomeError) as ctx:
            await self.client.wait_for_job("job_async_1", max_polls=1, max_seconds=5.0)
        self.assertEqual(ctx.exception.known_job_id, "job_async_1")

        with self.assertRaises(ValueError):
            await self.client.wait_for_job("job_async_1", max_polls=0)

        # Already-expired session cleanup status
        fake_info = (await self.client.list_sessions()).sessions[0]
        expired_handle = AsyncSessionHandle(
            self.client,
            type(fake_info)(
                id="sess_expired",
                language="python3",
                idle_ttl=300,
                created_at="2026-12-07T00:00:00Z",
                expires_at="2026-12-07T00:05:00Z",
            ),
        )
        self.assertEqual(await expired_handle.close(), "already_expired")

        # Client validation errors still raise immediately
        with self.assertRaises(ValueError):
            await self.client.packages(source="bogus")
        with self.assertRaises(NotFoundError):
            await self.client.get_session("sess_does_not_exist")

    async def test_reflection_cancel_and_single_owner_close(self) -> None:
        # 1. Every sync method forwarded by AsyncSandboxAPI must accept `cancel`
        forwarded = (
            "health",
            "languages",
            "me",
            "packages",
            "execute",
            "execute_with_outcome",
            "stream",
            "batch",
            "submit",
            "poll",
            "cancel",
            "create_session",
            "list_sessions",
            "get_session",
            "session_execute",
            "install_packages",
            "close_session",
            "list_session_files",
            "upload_session_file",
            "download_session_file",
            "delete_session_file",
        )
        for name in forwarded:
            sig = inspect.signature(getattr(SandboxAPI, name))
            self.assertIn("cancel", sig.parameters, f"SandboxAPI.{name} missing cancel kwarg")

        # 2. HTTP 503 with SESSION_NOT_FOUND must record 'unconfirmed', never 'already_expired'
        base_info = (await self.client.list_sessions()).sessions[0]
        spoof_handle = AsyncSessionHandle(
            self.client,
            type(base_info)(
                id="sess_503_spoof",
                language="python3",
                idle_ttl=300,
                created_at="2026-12-07T00:00:00Z",
                expires_at="2026-12-07T00:05:00Z",
            ),
        )
        self.assertEqual(await spoof_handle.close(), "unconfirmed")

        # 3. Cancelled __aexit__ must propagate CancelledError/TimeoutError AND complete
        #    one single-flight DELETE without issuing a duplicate DELETE on subsequent close().
        slow_handle = AsyncSessionHandle(
            self.client,
            type(base_info)(
                id="sess_slow_close",
                language="python3",
                idle_ttl=300,
                created_at="2026-12-07T00:00:00Z",
                expires_at="2026-12-07T00:05:00Z",
            ),
        )

        async def use_slow_session() -> None:
            async with slow_handle:
                pass

        with self.assertRaises(asyncio.TimeoutError):
            await asyncio.wait_for(use_slow_session(), timeout=0.05)

        # Wait for the already-dispatched single-flight close to finish; no duplicate DELETE!
        self.assertEqual(await slow_handle.close(), "closed")
        self.assertEqual(self.srv.session_deletes.count("sess_slow_close"), 1)

        # 4. Bounded cancel return and zero late stream callbacks when worker is blocked
        release = threading.Event()
        seen_chunks: list[str] = []

        def blocking_stream(*args: Any, **kwargs: Any) -> Any:
            on_out = kwargs.get("on_stdout")
            if on_out is not None:
                on_out("first")
            release.wait(timeout=2.0)
            if on_out is not None:
                on_out("late_after_cancel")
            raise RuntimeError("released")

        with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
            bounded_client = AsyncSandboxAPI(
                direct_key="sbx_async_test",
                base_url=self.srv.url,
                executor=pool,
                cancel_grace_seconds=0.05,
            )
            bounded_client._sync.stream = blocking_stream  # type: ignore[method-assign]
            got_first = asyncio.Event()

            async def on_out(chunk: str) -> None:
                seen_chunks.append(chunk)
                got_first.set()

            stream_task = asyncio.create_task(bounded_client.stream("hi", on_stdout=on_out))
            await got_first.wait()
            t0 = time.monotonic()
            stream_task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await stream_task
            self.assertLess(time.monotonic() - t0, 0.4)
            release.set()
            await asyncio.sleep(0.05)
            self.assertEqual(seen_chunks, ["first"])

    async def test_stream_callback_no_deadlock_on_single_worker_executor(self) -> None:
        # 1. Single-worker executor + max_pending_callbacks=1 + 8 stdout chunks where callback awaits client.health()
        def multi_chunk_stream(handler: Any, method: str, path: str, body: bytes) -> bool:
            if method == "POST" and path == "/v1/execute/stream":
                handler.send_response(200)
                handler.send_header("Content-Type", "text/event-stream")
                handler.end_headers()
                for i in range(8):
                    handler.wfile.write(f'event: stdout\ndata: {{"data":"c{i};"}}\n\n'.encode("utf-8"))
                    handler.wfile.flush()
                handler.wfile.write(
                    b'event: result\ndata: {"status":"completed","exit_code":0,"execution_time_ms":2,"timeout":10,"truncated":false}\n\n'
                )
                handler.wfile.flush()
                return True
            return False

        self.srv.handler_hook = multi_chunk_stream
        try:
            with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
                client = AsyncSandboxAPI(direct_key="sbx_async_test", base_url=self.srv.url, executor=pool)
                health_calls = 0

                async def on_out(_chunk: str) -> None:
                    nonlocal health_calls
                    h = await client.health()
                    self.assertEqual(h.status, "healthy")
                    health_calls += 1

                outcome = await asyncio.wait_for(
                    client.stream("print('many')", on_stdout=on_out, max_pending_callbacks=1),
                    timeout=3.0,
                )
                self.assertEqual(outcome.kind, "stream_result")
                self.assertEqual(health_calls, 8)
                self.assertEqual(outcome.stdout, "".join(f"c{i};" for i in range(8)))
        finally:
            self.srv.handler_hook = None

    async def test_stream_backpressure_respects_deadline(self) -> None:
        release_cb = asyncio.Event()

        def burst_stream(handler: Any, method: str, path: str, body: bytes) -> bool:
            if method == "POST" and path == "/v1/execute/stream":
                handler.send_response(200)
                handler.send_header("Content-Type", "text/event-stream")
                handler.end_headers()
                for i in range(6):
                    try:
                        handler.wfile.write(f'event: stdout\ndata: {{"data":"chunk{i}"}}\n\n'.encode("utf-8"))
                        handler.wfile.flush()
                    except OSError:
                        return True
                return True
            return False

        self.srv.handler_hook = burst_stream
        try:
            async def stalled_cb(_chunk: str) -> None:
                await asyncio.sleep(0.25)
                release_cb.set()

            t0 = time.monotonic()
            outcome = await asyncio.wait_for(
                self.client.stream(
                    "print('burst')",
                    request_timeout=0.1,
                    max_pending_callbacks=1,
                    on_stdout=stalled_cb,
                ),
                timeout=2.0,
            )
            self.assertEqual(outcome.kind, "stream_completion_unknown")
            self.assertLess(time.monotonic() - t0, 1.0)
        finally:
            self.srv.handler_hook = None

    async def test_open_session_cancel_closes_late_session_once(self) -> None:
        # Case A: worker returns SessionInfo after cancel event is set on the worker thread
        entered = threading.Event()
        proceed = threading.Event()
        base_info = (await self.client.list_sessions()).sessions[0]

        def slow_create_session(*args: Any, **kwargs: Any) -> Any:
            entered.set()
            proceed.wait(timeout=2.0)
            # Return a freshly created session ID even though cancel fired in the handoff window
            return type(base_info)(
                id="sess_late_cancel_a",
                language="python3",
                idle_ttl=300,
                created_at="2026-12-07T00:00:00Z",
                expires_at="2026-12-07T00:05:00Z",
            )

        client_a = AsyncSandboxAPI(direct_key="sbx_async_test", base_url=self.srv.url, cancel_grace_seconds=0.5)
        client_a._sync.create_session = slow_create_session  # type: ignore[method-assign]
        task_a = asyncio.create_task(client_a.open_session("python3", close_timeout=2.0))
        while not entered.is_set():
            await asyncio.sleep(0.005)
        task_a.cancel()
        proceed.set()
        with self.assertRaises(asyncio.CancelledError):
            await task_a
        await asyncio.sleep(0.05)
        self.assertEqual(self.srv.session_deletes.count("sess_late_cancel_a"), 1)

        # Case B: worker finishes returning SessionInfo BEFORE cancel.set() fires,
        #         then task is cancelled before open_session resumes.
        done_b = threading.Event()

        def fast_create_session(*args: Any, **kwargs: Any) -> Any:
            done_b.set()
            return type(base_info)(
                id="sess_late_cancel_b",
                language="python3",
                idle_ttl=300,
                created_at="2026-12-07T00:00:00Z",
                expires_at="2026-12-07T00:05:00Z",
            )

        client_b = AsyncSandboxAPI(direct_key="sbx_async_test", base_url=self.srv.url, cancel_grace_seconds=0.5)
        client_b._sync.create_session = fast_create_session  # type: ignore[method-assign]
        task_b = asyncio.create_task(client_b.open_session("python3", close_timeout=2.0))
        # Let worker submit and finish before cancelling while task_b is queued to resume
        await asyncio.sleep(0)
        while not done_b.is_set():
            time.sleep(0.002)
        task_b.cancel()
        try:
            handle_b = await task_b
            # If task_b already resumed before cancel took effect, clean it up explicitly
            await handle_b.close()
        except asyncio.CancelledError:
            pass
        await asyncio.sleep(0.05)
        self.assertEqual(self.srv.session_deletes.count("sess_late_cancel_b"), 1)

    async def test_saturated_executor_respects_close_and_poll_deadlines(self) -> None:
        release = threading.Event()
        with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
            # Occupy the sole executor thread
            blocker = pool.submit(release.wait, 2.0)
            client = AsyncSandboxAPI(direct_key="sbx_async_test", base_url=self.srv.url, executor=pool)

            # 1. close_session() on the executor must expire within timeout and NOT send DELETE later
            t0 = time.monotonic()
            with self.assertRaises(RequestTimeoutError) as close_ctx:
                await client.close_session("sess_queued_close", timeout=0.1)
            self.assertEqual(close_ctx.exception.known_session_id, "sess_queued_close")
            self.assertLess(time.monotonic() - t0, 0.5)

            # 2. wait_for_job() must exhaust within max_seconds and NOT dispatch a late poll
            polls_before = self.srv.poll_count
            t1 = time.monotonic()
            with self.assertRaises(UnknownOutcomeError) as ctx:
                await client.wait_for_job("job_async_1", max_polls=3, max_seconds=0.1)
            self.assertEqual(ctx.exception.known_job_id, "job_async_1")
            self.assertLess(time.monotonic() - t1, 0.5)

            # Release the sole worker and verify neither expired request was dispatched
            release.set()
            blocker.result(timeout=2.0)
            await client.aclose(timeout=1.0)
            self.assertEqual(self.srv.session_deletes.count("sess_queued_close"), 0)
            self.assertEqual(self.srv.poll_count, polls_before)

    async def test_saturated_executor_expires_execute_submit_and_methods_without_late_dispatch(self) -> None:
        # Upfront budget validation rejects invalid budgets before touching executor or network.
        reqs_before_invalid = len(self.srv.requests)
        for coro in (
            self.client.execute("print(1)", request_timeout=0),
            self.client.execute_with_outcome("print(1)", request_timeout=-1.0),
            self.client.submit("print(1)", request_timeout=float("nan")),
            self.client.session_execute("sess_async_1", "x=1", request_timeout=True),  # type: ignore[arg-type]
            self.client.health(timeout=0),
            self.client.languages(timeout=-0.5),
            self.client.me(timeout=float("inf")),
            self.client.packages(timeout=0),
            self.client.batch([{"language": "python3", "code": "a"}], timeout=0),
            self.client.poll("job_async_1", timeout=-1),
            self.client.cancel("job_async_1", timeout=0),
            self.client.create_session("python3", timeout=0),
            self.client.list_sessions(timeout=0),
            self.client.get_session("sess_async_1", timeout=0),
            self.client.install_packages("sess_async_1", "pip", ["httpx"], timeout=0),
            self.client.close_session("sess_async_1", timeout=0),
            self.client.list_session_files("sess_async_1", timeout=0),
            self.client.upload_session_file("sess_async_1", "data/a.txt", "hi", timeout=0),
            self.client.download_session_file("sess_async_1", "data/a.txt", timeout=0),
            self.client.delete_session_file("sess_async_1", "data/a.txt", timeout=0),
            self.client.aclose(timeout=0),
        ):
            with self.assertRaises(ValueError):
                await coro
        self.assertEqual(len(self.srv.requests), reqs_before_invalid)

        # Verify sandbox `timeout` is preserved separately from client `request_timeout`.
        res = await self.client.execute("print(42)", timeout=12, request_timeout=2.0)
        self.assertTrue(res.ok)
        last_method, last_path, last_body = self.srv.requests[-1]
        self.assertEqual((last_method, last_path), ("POST", "/v1/execute"))
        self.assertEqual(json.loads(last_body.decode("utf-8")).get("timeout"), 12)

        # Saturate a 1-worker executor and verify billable POSTs & other calls expire cleanly
        # without dispatching late HTTP requests once the executor unblocks.
        release = threading.Event()
        with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
            blocker = pool.submit(release.wait, 2.0)
            client = AsyncSandboxAPI(direct_key="sbx_async_test", base_url=self.srv.url, executor=pool)
            reqs_before = len(self.srv.requests)

            t0 = time.monotonic()
            with self.assertRaises(RequestTimeoutError) as exec_ctx:
                await client.execute("print('late')", timeout=10, request_timeout=0.1)
            self.assertEqual(exec_ctx.exception.phase, "execute")
            self.assertLess(time.monotonic() - t0, 0.5)

            t1 = time.monotonic()
            outcome = await client.execute_with_outcome("print('late2')", timeout=10, request_timeout=0.1)
            self.assertEqual(outcome["kind"], "not_dispatched")
            self.assertIsInstance(outcome["error"], RequestTimeoutError)
            self.assertLess(time.monotonic() - t1, 0.5)

            t2 = time.monotonic()
            with self.assertRaises(RequestTimeoutError) as sub_ctx:
                await client.submit("print('late3')", timeout=10, request_timeout=0.1)
            self.assertEqual(sub_ctx.exception.phase, "submit")
            self.assertLess(time.monotonic() - t2, 0.5)

            t3 = time.monotonic()
            with self.assertRaises(RequestTimeoutError) as sex_ctx:
                await client.session_execute("sess_async_1", "x=1", timeout=10, request_timeout=0.1)
            self.assertEqual(sex_ctx.exception.phase, "session_execute")
            self.assertEqual(sex_ctx.exception.known_session_id, "sess_async_1")
            self.assertLess(time.monotonic() - t3, 0.5)

            t4 = time.monotonic()
            with self.assertRaises(RequestTimeoutError) as batch_ctx:
                await client.batch([{"language": "python3", "code": "a"}], timeout=0.1)
            self.assertEqual(batch_ctx.exception.phase, "batch")
            self.assertLess(time.monotonic() - t4, 0.5)

            t5 = time.monotonic()
            with self.assertRaises(RequestTimeoutError) as cs_ctx:
                await client.create_session("python3", timeout=0.1)
            self.assertEqual(cs_ctx.exception.phase, "session_create")
            self.assertLess(time.monotonic() - t5, 0.5)

            t6 = time.monotonic()
            with self.assertRaises(RequestTimeoutError) as h_ctx:
                await client.health(timeout=0.1)
            self.assertEqual(h_ctx.exception.phase, "health")
            self.assertLess(time.monotonic() - t6, 0.5)

            # Release the sole worker and drain queued stubs: ZERO late HTTP requests!
            release.set()
            blocker.result(timeout=2.0)
            await client.aclose(timeout=1.0)
            self.assertEqual(len(self.srv.requests), reqs_before)

    async def test_aclose_and_aexit_drain_background_cleanup_tasks(self) -> None:
        base_info = (await self.client.list_sessions()).sessions[0]
        deletes_before = self.srv.session_deletes.count("sess_slow_close")

        # 1. Exiting `async with AsyncSandboxAPI(...)` drains pending detached session DELETE tasks.
        async with AsyncSandboxAPI(direct_key="sbx_async_test", base_url=self.srv.url) as scoped:
            slow_handle = AsyncSessionHandle(
                scoped,
                type(base_info)(
                    id="sess_slow_close",
                    language="python3",
                    idle_ttl=300,
                    created_at="2026-12-07T00:00:00Z",
                    expires_at="2026-12-07T00:05:00Z",
                ),
                close_timeout=2.0,
            )
            with self.assertRaises(asyncio.TimeoutError):
                await asyncio.wait_for(slow_handle.close(), timeout=0.05)
            # Still in flight before exiting client context.
            self.assertIsNone(slow_handle.cleanup_status)
            self.assertTrue(len(scoped._background_tasks) >= 1)

        # `__aexit__` called `aclose()`, so the detached DELETE finished cleanly.
        self.assertEqual(slow_handle.cleanup_status, "closed")
        self.assertEqual(self.srv.session_deletes.count("sess_slow_close"), deletes_before + 1)
        self.assertEqual(len(scoped._background_tasks), 0)

        # 2. Explicit `aclose(timeout=...)` respects a tight budget without cancelling detached cleanup.
        client2 = AsyncSandboxAPI(direct_key="sbx_async_test", base_url=self.srv.url)
        slow_handle2 = AsyncSessionHandle(
            client2,
            type(base_info)(
                id="sess_slow_close",
                language="python3",
                idle_ttl=300,
                created_at="2026-12-07T00:00:00Z",
                expires_at="2026-12-07T00:05:00Z",
            ),
            close_timeout=2.0,
        )
        with self.assertRaises(asyncio.TimeoutError):
            await asyncio.wait_for(slow_handle2.close(), timeout=0.03)
        t0 = time.monotonic()
        await client2.aclose(timeout=0.04)
        self.assertLess(time.monotonic() - t0, 0.3)
        # Subsequent unbounded-default aclose finishes draining the same single-flight DELETE.
        await client2.aclose()
        self.assertEqual(slow_handle2.cleanup_status, "closed")
        self.assertEqual(self.srv.session_deletes.count("sess_slow_close"), deletes_before + 2)
        self.assertEqual(len(client2._background_tasks), 0)

    async def test_session_handle_close_succeeds_while_executor_saturated_and_bounds_timeout(self) -> None:
        release = threading.Event()
        base_info = (await self.client.list_sessions()).sessions[0]
        with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
            blocker = pool.submit(release.wait, 2.0)
            client = AsyncSandboxAPI(direct_key="sbx_async_test", base_url=self.srv.url, executor=pool)

            # 1. Normal session close succeeds promptly even while self._executor is 100% saturated.
            ok_handle = AsyncSessionHandle(
                client,
                type(base_info)(
                    id="sess_sat_ok",
                    language="python3",
                    idle_ttl=300,
                    created_at="2026-12-07T00:00:00Z",
                    expires_at="2026-12-07T00:05:00Z",
                ),
                close_timeout=1.0,
            )
            t0 = time.monotonic()
            s1, s2 = await asyncio.gather(ok_handle.close(), ok_handle.close())
            self.assertEqual((s1, s2), ("closed", "closed"))
            self.assertLess(time.monotonic() - t0, 0.5)
            self.assertEqual(self.srv.session_deletes.count("sess_sat_ok"), 1)
            self.assertFalse(blocker.done())  # executor was still 100% blocked the whole time

            # 2. HTTP 404 + SESSION_NOT_FOUND -> 'already_expired'; 503 spoof -> 'unconfirmed'.
            exp_handle = AsyncSessionHandle(
                client,
                type(base_info)(
                    id="sess_expired",
                    language="python3",
                    idle_ttl=300,
                    created_at="2026-12-07T00:00:00Z",
                    expires_at="2026-12-07T00:05:00Z",
                ),
                close_timeout=1.0,
            )
            self.assertEqual(await exp_handle.close(), "already_expired")

            spoof_handle = AsyncSessionHandle(
                client,
                type(base_info)(
                    id="sess_503_spoof",
                    language="python3",
                    idle_ttl=300,
                    created_at="2026-12-07T00:00:00Z",
                    expires_at="2026-12-07T00:05:00Z",
                ),
                close_timeout=1.0,
            )
            self.assertEqual(await spoof_handle.close(), "unconfirmed")

            # 3. Slow DELETE strictly respects close_timeout -> 'unconfirmed' promptly, then retries.
            slow_before = self.srv.session_deletes.count("sess_slow_close")
            slow_handle = AsyncSessionHandle(
                client,
                type(base_info)(
                    id="sess_slow_close",
                    language="python3",
                    idle_ttl=300,
                    created_at="2026-12-07T00:00:00Z",
                    expires_at="2026-12-07T00:05:00Z",
                ),
                close_timeout=0.05,
            )
            t1 = time.monotonic()
            self.assertEqual(await slow_handle.close(), "unconfirmed")
            self.assertLess(time.monotonic() - t1, 0.4)
            # The first DELETE was not confirmed, so a second close sends a new one.
            slow_handle._close_timeout = 1.0
            self.assertEqual(await slow_handle.close(), "closed")
            self.assertEqual(await slow_handle.close(), "closed")
            self.assertEqual(self.srv.session_deletes.count("sess_slow_close"), slow_before + 2)
            self.assertFalse(blocker.done())

            release.set()
            blocker.result(timeout=2.0)
            await client.aclose(timeout=1.0)

    async def test_stream_wait_for_cancels_stalled_callback_cleanly(self) -> None:
        doc = AsyncSandboxAPI.stream.__doc__ or ""
        self.assertIn("request_timeout", doc)
        self.assertIn("asyncio.wait_for", doc)
        self.assertIn("max_pending_callbacks", doc)

        def multi_chunk_stream(handler: Any, method: str, path: str, body: bytes) -> bool:
            if method == "POST" and path == "/v1/execute/stream":
                handler.send_response(200)
                handler.send_header("Content-Type", "text/event-stream")
                handler.end_headers()
                for i in range(6):
                    try:
                        handler.wfile.write(f'event: stdout\ndata: {{"data":"chunk{i}"}}\n\n'.encode("utf-8"))
                        handler.wfile.flush()
                    except OSError:
                        return True
                    time.sleep(0.02)
                return True
            return False

        self.srv.handler_hook = multi_chunk_stream
        seen: list[str] = []
        cb_cancelled = False
        try:
            async def stalled_cb(chunk: str) -> None:
                nonlocal cb_cancelled
                seen.append(chunk)
                try:
                    await asyncio.sleep(5.0)
                except asyncio.CancelledError:
                    cb_cancelled = True
                    raise

            t0 = time.monotonic()
            with self.assertRaises(asyncio.TimeoutError):
                await asyncio.wait_for(
                    self.client.stream(
                        "print('stall')",
                        request_timeout=5.0,
                        max_pending_callbacks=2,
                        on_stdout=stalled_cb,
                    ),
                    timeout=0.1,
                )
            self.assertLess(time.monotonic() - t0, 0.7)
            self.assertTrue(cb_cancelled)
            await self.client.aclose(timeout=1.0)
            self.assertEqual(seen, ["chunk0"])
            self.assertEqual(len(self.client._background_tasks), 0)
        finally:
            self.srv.handler_hook = None

    async def test_sync_late_result_and_wait_for_job_custom_clock(self) -> None:
        # 1. `_run_cancellable` invokes `handle_late_result` synchronously right after `_drain_bounded(worker)`
        #    when `worker` finishes during draining (zero 1-tick lag before draining `cleanup_task`).
        entered = threading.Event()
        release = threading.Event()
        cleanup_ran = False
        cleanup_finished = False

        def late_returning_fn(*, cancel: threading.Event) -> str:
            entered.set()
            release.wait(timeout=2.0)
            return "late_resource"

        def on_late(val: str) -> asyncio.Task[None]:
            nonlocal cleanup_ran

            async def _cleanup() -> None:
                nonlocal cleanup_finished
                await asyncio.sleep(0.02)
                cleanup_finished = True

            cleanup_ran = (val == "late_resource")
            task = asyncio.create_task(_cleanup())
            client_grace._track_background(task)
            return task

        client_grace = AsyncSandboxAPI(
            direct_key="sbx_async_test",
            base_url=self.srv.url,
            cancel_grace_seconds=0.5,
        )
        run_task = asyncio.create_task(
            client_grace._run_cancellable(
                late_returning_fn,
                _on_cancelled_result=on_late,
            )
        )
        while not entered.is_set():
            await asyncio.sleep(0.005)
        run_task.cancel()
        await asyncio.sleep(0)  # let CancelledError enter `_drain_bounded(worker)`
        release.set()
        with self.assertRaises(asyncio.CancelledError):
            await run_task
        # Immediately upon CancelledError escaping (zero extra sleep!), cleanup already ran AND drained.
        self.assertTrue(cleanup_ran)
        self.assertTrue(cleanup_finished)
        await client_grace.aclose(timeout=1.0)

        # 2. `wait_for_job` respects custom `clock` for inner attempt deadlines while STILL enforcing
        #    real wall-clock timeouts under a saturated pool.
        now_box = [100.0]
        seen_timeouts: list[float] = []

        def fake_clock() -> float:
            return now_box[0]

        async def fake_sleep(dt: float) -> None:
            now_box[0] += dt

        orig_poll = self.client._sync.poll

        def tracking_poll(job_id: str, *, timeout: float | None = None, cancel: threading.Event | None = None) -> Any:
            if timeout is not None:
                seen_timeouts.append(timeout)
            # Advance virtual clock during the poll call to verify remaining budget shrinks.
            now_box[0] += 1.5
            return orig_poll(job_id, timeout=timeout, cancel=cancel)

        self.srv.poll_count = -5  # stay queued
        self.client._sync.poll = tracking_poll  # type: ignore[method-assign]
        try:
            with self.assertRaises(UnknownOutcomeError) as clk_ctx:
                await self.client.wait_for_job(
                    "job_async_1",
                    max_polls=5,
                    max_seconds=4.0,
                    clock=fake_clock,
                    sleep=fake_sleep,
                )
            self.assertEqual(clk_ctx.exception.known_job_id, "job_async_1")
            self.assertGreaterEqual(len(seen_timeouts), 2)
            self.assertLessEqual(seen_timeouts[0], 4.0)
            self.assertLess(seen_timeouts[1], seen_timeouts[0])
        finally:
            self.client._sync.poll = orig_poll  # type: ignore[method-assign]

        # Frozen custom clock on a saturated 1-worker executor must STILL time out in real wall time
        # without dispatching a late poll.
        release_sat = threading.Event()
        with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
            blocker = pool.submit(release_sat.wait, 2.0)
            sat_client = AsyncSandboxAPI(direct_key="sbx_async_test", base_url=self.srv.url, executor=pool)
            polls_before = self.srv.poll_count
            t0 = time.monotonic()
            with self.assertRaises(UnknownOutcomeError) as sat_ctx:
                await sat_client.wait_for_job(
                    "job_async_1",
                    max_polls=3,
                    max_seconds=0.1,
                    clock=lambda: 500.0,
                )
            self.assertEqual(sat_ctx.exception.known_job_id, "job_async_1")
            self.assertLess(time.monotonic() - t0, 0.5)
            release_sat.set()
            blocker.result(timeout=2.0)
            await sat_client.aclose(timeout=1.0)
            self.assertEqual(self.srv.poll_count, polls_before)

    async def test_bounded_executor_admission_prevents_unbounded_queue_growth(self) -> None:
        # 1. Validate `max_concurrency` bounds and default sizing from executor `_max_workers`.
        for bad_mc in (0, -1, True, 4097, "2"):
            with self.assertRaises(ValueError):
                AsyncSandboxAPI(
                    direct_key="sbx_async_test",
                    base_url=self.srv.url,
                    max_concurrency=bad_mc,  # type: ignore[arg-type]
                )

        with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
            client = AsyncSandboxAPI(direct_key="sbx_async_test", base_url=self.srv.url, executor=pool)
            self.assertEqual(client.max_concurrency, 1)

            entered = threading.Event()
            release = threading.Event()
            seen_second_timeout: list[float] = []
            orig_execute = client._sync.execute

            def blocking_first_execute(code: str, *args: Any, **kwargs: Any) -> Any:
                if code == "HOLD_SLOT":
                    entered.set()
                    release.wait(timeout=2.0)
                    return orig_execute("print(1)", *args, **kwargs)
                if code == "MEASURE_BUDGET":
                    rt = kwargs.get("request_timeout")
                    if isinstance(rt, (int, float)):
                        seen_second_timeout.append(float(rt))
                return orig_execute(code, *args, **kwargs)

            client._sync.execute = blocking_first_execute  # type: ignore[method-assign]
            holder = asyncio.create_task(client.execute("HOLD_SLOT", request_timeout=5.0))
            while not entered.is_set():
                await asyncio.sleep(0.005)

            # 2. Fire 30 concurrent requests (including uploads) with short deadlines while the sole
            #    slot is occupied; all expire at the semaphore gate without entering the executor queue
            #    or accumulating in `_background_tasks`.
            reqs_before_burst = len(self.srv.requests)
            burst_tasks = [
                asyncio.create_task(
                    client.upload_session_file(
                        "sess_async_1",
                        "data/a.txt",
                        b"x" * 8192,
                        timeout=0.05,
                    )
                    if i % 2 == 0
                    else client.execute(f"print({i})", request_timeout=0.05)
                )
                for i in range(30)
            ]
            results = await asyncio.gather(*burst_tasks, return_exceptions=True)
            self.assertEqual(len(results), 30)
            for res in results:
                self.assertIsInstance(res, RequestTimeoutError)
            self.assertEqual(len(client._background_tasks), 0)
            self.assertEqual(pool._work_queue.qsize(), 0)
            self.assertEqual(len(self.srv.requests), reqs_before_burst)

            # 3. Slot wait time is charged to the second request's deadline when slot frees up.
            waiter = asyncio.create_task(client.execute("MEASURE_BUDGET", request_timeout=0.5))
            await asyncio.sleep(0.1)
            release.set()
            holder_res, waiter_res = await asyncio.gather(holder, waiter)
            self.assertTrue(holder_res.ok)
            self.assertTrue(waiter_res.ok)
            self.assertEqual(len(seen_second_timeout), 1)
            self.assertLess(seen_second_timeout[0], 0.45)

            # 4. Zero permit leaks: client remains healthy and semaphore is back to full capacity.
            await client.aclose(timeout=1.0)
            self.assertEqual((await client.health()).status, "healthy")
            sem = client._get_executor_semaphore(asyncio.get_running_loop())
            self.assertEqual(sem._value, client.max_concurrency)

    async def test_create_session_orphan_cleanup_on_cancel_and_timeout(self) -> None:
        base_info = (await self.client.list_sessions()).sessions[0]

        # Case A: create_session cancelled while POST is in flight and returns 201 after cancel.set()
        entered_a = threading.Event()
        proceed_a = threading.Event()

        def slow_create_a(*args: Any, **kwargs: Any) -> Any:
            entered_a.set()
            proceed_a.wait(timeout=2.0)
            return type(base_info)(
                id="sess_create_cancel_a",
                language="python3",
                idle_ttl=300,
                created_at="2026-12-07T00:00:00Z",
                expires_at="2026-12-07T00:05:00Z",
            )

        client_a = AsyncSandboxAPI(direct_key="sbx_async_test", base_url=self.srv.url, cancel_grace_seconds=0.5)
        client_a._sync.create_session = slow_create_a  # type: ignore[method-assign]
        task_a = asyncio.create_task(client_a.create_session("python3"))
        while not entered_a.is_set():
            await asyncio.sleep(0.005)
        task_a.cancel()
        proceed_a.set()
        with self.assertRaises(asyncio.CancelledError):
            await task_a
        await client_a.aclose(timeout=1.0)
        self.assertEqual(self.srv.session_deletes.count("sess_create_cancel_a"), 1)

        # Case B: create_session cancelled during handoff after worker already returned SessionInfo
        entered_b = threading.Event()
        release_b = threading.Event()

        def fast_create_b(*args: Any, **kwargs: Any) -> Any:
            entered_b.set()
            release_b.wait(timeout=2.0)
            return type(base_info)(
                id="sess_create_cancel_b",
                language="python3",
                idle_ttl=300,
                created_at="2026-12-07T00:00:00Z",
                expires_at="2026-12-07T00:05:00Z",
            )

        pool_b = concurrent.futures.ThreadPoolExecutor(max_workers=1)
        try:
            client_b = AsyncSandboxAPI(
                direct_key="sbx_async_test",
                base_url=self.srv.url,
                cancel_grace_seconds=0.5,
                executor=pool_b,
            )
            client_b._sync.create_session = fast_create_b  # type: ignore[method-assign]
            task_b = asyncio.create_task(client_b.create_session("python3"))
            while not entered_b.is_set():
                await asyncio.sleep(0.005)
            # Release worker and wait via single-worker barrier without yielding the event loop
            # so create_and_guard_late_cancel returns SessionInfo before task_b can resume.
            release_b.set()
            pool_b.submit(lambda: None).result(timeout=2.0)
            self.assertFalse(task_b.done())
            self.assertTrue(task_b.cancel())
            with self.assertRaises(asyncio.CancelledError):
                await task_b
            await client_b.aclose(timeout=1.0)
            self.assertEqual(self.srv.session_deletes.count("sess_create_cancel_b"), 1)
        finally:
            pool_b.shutdown(wait=True)

        # Case C: create_session times out right as POST returns 201 Created -> orphan DELETE runs
        entered_c = threading.Event()
        proceed_c = threading.Event()

        def slow_create_c(*args: Any, **kwargs: Any) -> Any:
            entered_c.set()
            proceed_c.wait(timeout=2.0)
            return type(base_info)(
                id="sess_create_timeout_c",
                language="python3",
                idle_ttl=300,
                created_at="2026-12-07T00:00:00Z",
                expires_at="2026-12-07T00:05:00Z",
            )

        client_c = AsyncSandboxAPI(direct_key="sbx_async_test", base_url=self.srv.url)
        client_c._sync.create_session = slow_create_c  # type: ignore[method-assign]
        with self.assertRaises(RequestTimeoutError):
            await client_c.create_session("python3", timeout=0.05)
        self.assertTrue(entered_c.is_set())
        proceed_c.set()
        await client_c.aclose(timeout=1.0)
        self.assertEqual(self.srv.session_deletes.count("sess_create_timeout_c"), 1)

    async def test_aclose_waits_for_same_tick_cancelled_tasks_and_handoff_cleanups(self) -> None:
        base_info = (await self.client.list_sessions()).sessions[0]
        slow_info = type(base_info)(
            id="sess_slow_close",
            language="python3",
            idle_ttl=300,
            created_at="2026-12-07T00:00:00Z",
            expires_at="2026-12-07T00:05:00Z",
        )
        deletes_before = self.srv.session_deletes.count("sess_slow_close")

        # 1. Same-tick `task.cancel(); await client.aclose()` on an in-flight create_session
        #    (even with tiny cancel_grace_seconds so cleanup must be drained by aclose).
        entered_1 = threading.Event()
        proceed_1 = threading.Event()

        def slow_create_1(*args: Any, **kwargs: Any) -> Any:
            entered_1.set()
            proceed_1.wait(timeout=2.0)
            return slow_info

        client_1 = AsyncSandboxAPI(
            direct_key="sbx_async_test",
            base_url=self.srv.url,
            cancel_grace_seconds=0.02,
        )
        client_1._sync.create_session = slow_create_1  # type: ignore[method-assign]
        task_1 = asyncio.create_task(client_1.create_session("python3"))
        while not entered_1.is_set():
            await asyncio.sleep(0.005)
        # Cancel and call aclose() on the EXACT same tick with no intermediate await!
        task_1.cancel()
        proceed_1.set()
        await client_1.aclose(timeout=2.0)
        self.assertEqual(self.srv.session_deletes.count("sess_slow_close"), deletes_before + 1)
        self.assertEqual(len(client_1._background_tasks), 0)

        # 2. Same-tick `task.cancel()` right before exiting `async with AsyncSandboxAPI(...)`
        #    when the cancelled task is inside `async with AsyncSessionHandle(...)`.
        in_session = asyncio.Event()
        handle_box: list[AsyncSessionHandle] = []

        async with AsyncSandboxAPI(direct_key="sbx_async_test", base_url=self.srv.url) as scoped:
            handle = AsyncSessionHandle(scoped, slow_info, close_timeout=2.0)
            handle_box.append(handle)

            async def use_handle() -> None:
                async with handle:
                    in_session.set()
                    await asyncio.sleep(10.0)

            task_2 = asyncio.create_task(use_handle())
            await in_session.wait()
            # Cancel on the exact same tick as leaving `async with scoped:`!
            task_2.cancel()

        self.assertEqual(handle_box[0].cleanup_status, "closed")
        self.assertEqual(self.srv.session_deletes.count("sess_slow_close"), deletes_before + 2)
        self.assertEqual(len(scoped._background_tasks), 0)

        # 3. Same-tick `task.cancel(); await client.aclose()` during creation handoff when worker
        #    already resolved with SessionInfo before the cancelled task could resume.
        entered_3 = threading.Event()
        release_3 = threading.Event()

        def fast_create_3(*args: Any, **kwargs: Any) -> Any:
            entered_3.set()
            release_3.wait(timeout=2.0)
            return slow_info

        pool_3 = concurrent.futures.ThreadPoolExecutor(max_workers=1)
        try:
            client_3 = AsyncSandboxAPI(
                direct_key="sbx_async_test",
                base_url=self.srv.url,
                cancel_grace_seconds=0.02,
                executor=pool_3,
            )
            client_3._sync.create_session = fast_create_3  # type: ignore[method-assign]
            task_3 = asyncio.create_task(client_3.create_session("python3"))
            while not entered_3.is_set():
                await asyncio.sleep(0.005)
            # Release worker and wait via single-worker barrier without yielding the event loop,
            # then cancel and call aclose() on the exact same tick while task_3 is queued to resume!
            release_3.set()
            pool_3.submit(lambda: None).result(timeout=2.0)
            self.assertFalse(task_3.done())
            self.assertTrue(task_3.cancel())
            await client_3.aclose(timeout=2.0)
            self.assertEqual(self.srv.session_deletes.count("sess_slow_close"), deletes_before + 3)
            self.assertEqual(len(client_3._background_tasks), 0)
        finally:
            pool_3.shutdown(wait=True)

    async def test_prunes_closed_loop_semaphores_and_handles_stream_thread_start_failure(self) -> None:
        from unittest import mock

        # 1. Contended semaphore across successive closed loops prunes closed loops immediately
        #    (even when strong references prevent WeakKeyDictionary GC).
        shared_client = AsyncSandboxAPI(
            direct_key="sbx_async_test",
            base_url=self.srv.url,
            max_concurrency=1,
        )
        retained_loops: list[asyncio.AbstractEventLoop] = []

        def run_contended_in_isolated_loop() -> None:
            loop = asyncio.new_event_loop()
            retained_loops.append(loop)
            try:
                async def _inner() -> None:
                    # Two overlapping calls force semaphore contention, binding sem._loop strongly.
                    h1, h2 = await asyncio.gather(shared_client.health(), shared_client.health())
                    self.assertEqual((h1.status, h2.status), ("healthy", "healthy"))

                loop.run_until_complete(_inner())
            finally:
                loop.close()

        await asyncio.to_thread(run_contended_in_isolated_loop)
        self.assertTrue(retained_loops[-1].is_closed())
        self.assertIn(retained_loops[-1], shared_client._executor_sems)
        await shared_client.aclose(timeout=1.0)
        self.assertEqual(len(shared_client._executor_sems), 0)

        await asyncio.to_thread(run_contended_in_isolated_loop)
        self.assertIn(retained_loops[-1], shared_client._executor_sems)
        # Calling health() on the active test loop prunes the closed loop inside _get_executor_semaphore.
        self.assertEqual((await shared_client.health()).status, "healthy")
        self.assertEqual(len(shared_client._executor_sems), 1)
        self.assertNotIn(retained_loops[-1], shared_client._executor_sems)
        self.assertFalse(any(lp.is_closed() for lp in tuple(shared_client._executor_sems)))

        # 2. stream() failing in threading.Thread.start() does not leak _active_ops or _background_tasks.
        stream_client = AsyncSandboxAPI(direct_key="sbx_async_test", base_url=self.srv.url)
        with mock.patch.object(threading.Thread, "start", side_effect=RuntimeError("thread limit")):
            with self.assertRaisesRegex(RuntimeError, "thread limit"):
                await stream_client.stream("print(1)")
        self.assertEqual(len(stream_client._active_ops), 0)
        self.assertEqual(len(stream_client._background_tasks), 0)
        t0 = time.monotonic()
        await stream_client.aclose(timeout=0.5)
        self.assertLess(time.monotonic() - t0, 0.2)

    async def test_download_rejects_partial_206_and_204(self) -> None:
        for bad_status in (206, 204):
            def bad_download(handler: Any, method: str, path: str, body: bytes, status: int = bad_status) -> bool:
                if method == "GET" and path == "/v1/sessions/sess_async_1/files/data/a.txt":
                    handler.send_response(status)
                    if status == 206:
                        handler.send_header("Content-Type", "text/plain")
                        handler.send_header("Content-Length", "2")
                        handler.end_headers()
                        handler.wfile.write(b"he")
                    else:
                        handler.end_headers()
                    return True
                return False

            self.srv.handler_hook = bad_download
            try:
                with self.assertRaises(ResponseError):
                    await self.client.download_session_file("sess_async_1", "data/a.txt")
            finally:
                self.srv.handler_hook = None


if __name__ == "__main__":
    unittest.main()
