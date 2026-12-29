"""Behaviour of both clients over an in-process network (see fake_network.py). Needs no TCP port."""

from __future__ import annotations

import asyncio
from collections.abc import Callable
import concurrent.futures
import functools
import json
import os
import socket
import ssl
import threading
import time
from typing import Any
import unittest
from unittest import mock

from fake_network import FakeNetwork, _ClientSocket, accept_silently, drop_packets, eventually, refuse
from sandboxapi import (
    APIError,
    AsyncSandboxAPI,
    AsyncSessionHandle,
    AuthenticationError,
    CancelledError,
    ConflictError,
    ExecutionTimeoutError,
    InvalidRequestError,
    NotFoundError,
    RateLimitError,
    RequestTimeoutError,
    ResponseError,
    SandboxAPI,
    SandboxError,
    ServiceUnavailableError,
    SessionHandle,
    StreamOutcome,
    UnknownOutcomeError,
    iter_sse_events,
)
from sandboxapi import streaming, transport
from sandboxapi.errors import make_api_error
from sandboxapi.validation import parse_execution_result, resolve_auth_and_key
from test_contracts import load_fixture

CONFIG: dict[str, Any] = {"direct_key": "sbx_test_key", "base_url": "http://localhost:9"}
RESULT = {"id": "exec_1", "language": "python3", "status": "completed", "stdout": "hi\n", "stderr": "", "exit_code": 0}
SESSION = {
    "id": "sess_1",
    "language": "python3",
    "status": "active",
    "idle_ttl": 300,
    "created_at": "2026-12-06T12:00:00Z",
    "expires_at": "2026-12-06T12:05:00Z",
}
RESULT_EVENT = b'event: result\ndata: {"status":"completed","exit_code":0}\n\n'


def call(kind: str, method: str, *args: Any, config: dict[str, Any] | None = None, **kwargs: Any) -> Any:
    """Call one method on a new sync or async client."""
    options = CONFIG if config is None else config
    if kind == "sync":
        return getattr(SandboxAPI(**options), method)(*args, **kwargs)

    async def run() -> Any:
        async with AsyncSandboxAPI(**options) as client:
            return await getattr(client, method)(*args, **kwargs)

    return asyncio.run(run())


def error_from(kind: str, method: str, *args: Any, **kwargs: Any) -> SandboxError:
    try:
        value = call(kind, method, *args, **kwargs)
    except SandboxError as err:
        return err
    raise AssertionError(f"{method} did not fail but returned {value!r}")


def sse(*chunks: bytes) -> dict[str, Any]:
    return {"type": "text/event-stream", "raw": b"".join(chunks)}


def job(status: str, **fields: Any) -> dict[str, Any]:
    return {"headers": {"Retry-After": "1"}, "body": {"job_id": "job_1", "status": status, **fields}}


DONE = job("succeeded", result=RESULT)


def both_clients(test: Callable[[Any, str], None]) -> Callable[[Any], None]:
    """Run a test once with the sync and once with the async client."""

    @functools.wraps(test)
    def run(self: Any) -> None:
        for kind in ("sync", "async"):
            with self.subTest(client=kind):
                test(self, kind)

    return run


class PortFreeTestCase(unittest.TestCase):
    def network(self, *replies: Any, **options: Any) -> FakeNetwork:
        return FakeNetwork(*replies, **options).install(self)


class ResultTests(PortFreeTestCase):
    @both_clients
    def test_execution_timeout_keeps_the_partial_result(self, kind: str) -> None:
        body = load_fixture("v4.4", "execute_result_timeout.json")
        # Larger than the budget for ordinary error bodies.
        body["stdout"] += "x" * 100_000
        self.network({"status": 408, "headers": {"X-Request-ID": "req_1"}, "body": body})
        err = error_from(kind, "execute", "while True: pass")
        self.assertIsInstance(err, ExecutionTimeoutError)
        assert isinstance(err, ExecutionTimeoutError) and err.result is not None
        self.assertEqual((err.status, err.code, err.request_id), (408, "EXECUTION_TIMEOUT", "req_1"))
        self.assertEqual(err.result.id, "exec_v44_timeout_001")
        self.assertTrue(err.result.stdout.startswith("step 1\nstep 2\n"))
        self.assertEqual((err.result.stderr, err.result.execution_time_ms), ("still working\n", 5012))
        self.assertFalse(err.result.ok)

    @both_clients
    def test_execution_timeout_outcome_exposes_the_result(self, kind: str) -> None:
        reply = {"status": 408, "body": load_fixture("v4.4", "execute_result_timeout.json")}
        self.network(reply)
        outcome = call(kind, "execute_with_outcome", "while True: pass")
        self.assertEqual((outcome["kind"], outcome["code"]), ("api_error", "EXECUTION_TIMEOUT"))
        self.assertEqual(outcome["result"].stdout, "step 1\nstep 2\n")

    def test_other_408_responses_are_unchanged(self) -> None:
        envelope = {"error": {"code": "INSTALL_TIMEOUT", "message": "Package installation timed out."}}
        for body, code in (
            (envelope, "INSTALL_TIMEOUT"),
            ({"status": "timeout"}, "HTTP_ERROR"),
            ([], "HTTP_ERROR"),
        ):
            self.network({"status": 408, "body": body})
            err = error_from("sync", "execute", "x")
            assert isinstance(err, ExecutionTimeoutError)
            self.assertEqual((err.code, err.result), (code, None))

    @both_clients
    def test_batch_keeps_results_when_an_item_has_none(self, kind: str) -> None:
        reply = {"body": load_fixture("v4.4", "batch_result_item_not_executed.json")}
        items = [{"language": "python3", "code": "print(2)"}, {"language": "javascript", "code": "1"}]
        self.network(reply)
        batch = call(kind, "batch", items)
        self.assertEqual([item.id for item in batch.results], ["exec_v44_batch_001", ""])
        self.assertEqual(batch.results[0].stdout, "2\n")

    def test_batch_id_must_still_be_a_string(self) -> None:
        item = {**RESULT, "id": 7}
        self.network({"body": {"results": [item], "total": 1, "completed": 1, "failed": 0}})
        self.assertIsInstance(error_from("sync", "batch", [{"language": "python3", "code": "x"}]), ResponseError)

    @both_clients
    def test_output_longer_than_1_mib_of_text_is_accepted(self, kind: str) -> None:
        # The server cuts at 1 MiB of raw bytes; a cut character turns into U+FFFD, which is longer.
        stdout = "\u65e5" * 349_525 + "\ufffd"
        self.assertGreater(len(stdout.encode("utf-8")), 1024 * 1024)
        self.network({"body": {**RESULT, "stdout": stdout, "truncated": True}})
        self.assertEqual(call(kind, "execute", "x").stdout, stdout)

    @both_clients
    def test_list_sessions_accepts_values_from_a_later_server(self, kind: str) -> None:
        later = load_fixture("v4.4", "forward_compat_session_status.json")
        self.network({"body": {"sessions": [SESSION, later], "total": 2}})
        sessions = call(kind, "list_sessions").sessions
        self.assertEqual([s.interpreter_mode for s in sessions], [None, "future_mode"])


class MetadataTests(PortFreeTestCase):
    HEADERS = {"X-Request-ID": "req_1", "X-Account-Request-ID": "acct_1"}

    @both_clients
    def test_both_request_ids_on_results_and_errors(self, kind: str) -> None:
        failed = {"status": 500, "headers": self.HEADERS, "body": {"error": {"code": "EXECUTION_ERROR"}}}
        self.network({"headers": self.HEADERS, "body": RESULT}, failed)
        meta = call(kind, "execute", "x").meta
        self.assertEqual((meta.request_id, meta.account_request_id), ("req_1", "acct_1"))
        err = error_from(kind, "execute", "x")
        self.assertEqual((err.request_id, err.account_request_id), ("req_1", "acct_1"))
        self.assertEqual(str(err), "SandboxAPI HTTP 500: EXECUTION_ERROR (request_id: req_1)")

    @both_clients
    def test_unreadable_answers_carry_the_request_id_too(self, kind: str) -> None:
        for reply in (
            {"raw": b"{"},
            {"raw": b"{}"},
            {"raw": b"{}", "headers": {"Content-Length": "50"}},
        ):
            reply["headers"] = {**self.HEADERS, **reply.get("headers", {})}  # type: ignore[dict-item]
            self.network(reply)
            err = error_from(kind, "execute", "x")
            self.assertIsInstance(err, ResponseError)
            assert isinstance(err, ResponseError)
            self.assertEqual((err.status, err.request_id, err.account_request_id), (200, "req_1", "acct_1"))
            self.assertIn("(request_id: req_1)", str(err))

    def test_unsafe_request_id_is_dropped(self) -> None:
        self.network({"headers": {"X-Request-ID": "a\x7fb"}, "body": RESULT})
        self.assertIsNone(call("sync", "execute", "x").meta.request_id)

    @both_clients
    def test_api_errors_carry_the_known_session_id(self, kind: str) -> None:
        gone = {"status": 404, "body": {"error": {"code": "SESSION_NOT_FOUND"}}}
        self.network(gone, gone)
        self.assertEqual(error_from(kind, "session_execute", "sess_1", "x").known_session_id, "sess_1")
        self.assertEqual(error_from(kind, "download_session_file", "sess_1", "a.txt").known_session_id, "sess_1")


class DispatchTests(PortFreeTestCase):
    def assert_not_sent(self, err: SandboxError, reason: str) -> None:
        self.assertFalse(err.dispatched)
        self.assertIn(reason, str(err))
        self.assertIn("the request was not sent", str(err))
        self.assertNotIn("completion unknown", str(err))

    @both_clients
    def test_connection_failures_say_that_nothing_was_sent(self, kind: str) -> None:
        net = self.network()
        net.on_connect = refuse
        err = error_from(kind, "execute", "x")
        self.assert_not_sent(err, "Connection refused")
        assert isinstance(err, UnknownOutcomeError)
        self.assertIsInstance(err.cause, ConnectionRefusedError)
        self.assertIs(err.__cause__, err.cause)

    @both_clients
    def test_dns_failure(self, kind: str) -> None:
        net = self.network()
        net.getaddrinfo = mock.Mock(side_effect=socket.gaierror(8, "nodename"))  # type: ignore[method-assign]
        self.assert_not_sent(error_from(kind, "execute", "x"), "DNS lookup failed")

    @both_clients
    def test_tls_failure(self, kind: str) -> None:
        def speak_http(client: Any, address: Any) -> None:
            client.peer.sendall(b"HTTP/1.1 400 Bad Request\r\n\r\n")

        net = self.network()
        net.on_connect = speak_http
        err = error_from(kind, "execute", "x", config={"direct_key": "sbx_test_key"})
        self.assert_not_sent(err, "TLS failure")

    def test_certificate_failure_text(self) -> None:
        exc = ssl.SSLCertVerificationError(1, "certificate verify failed")
        exc.verify_message = "unable to get local issuer certificate"
        err = transport._transport_error(exc, phase="execute", dispatched=False)
        self.assert_not_sent(err, "TLS certificate verification failed (unable to get local issuer certificate)")

    @both_clients
    def test_proxy_refusal(self, kind: str) -> None:
        proxies = {"HTTPS_PROXY": "http://proxy.test:3128", "https_proxy": "http://proxy.test:3128", "NO_PROXY": ""}
        config = {"direct_key": "sbx_test_key", "use_env_proxy": True}
        net = self.network({"status": 407})
        with mock.patch.dict(os.environ, proxies):
            err = error_from(kind, "execute", "x", config=config)
        self.assert_not_sent(err, "the proxy refused the connection (HTTP 407)")
        # The credential never reached the proxy.
        self.assertEqual([r[0] for r in net.requests], ["CONNECT"])
        self.assertNotIn("sbx_test_key", str(net.requests))

    @both_clients
    def test_outcome_kind_says_whether_the_request_was_sent(self, kind: str) -> None:
        cancelled = threading.Event()
        cancelled.set()
        for method, lost_kind in (
            ("execute_with_outcome", "completion_unknown"),
            ("stream", "stream_completion_unknown"),
        ):
            net = self.network({"hang_up": True})
            lost = call(kind, method, "x")
            net.on_connect = refuse
            unsent = [call(kind, method, "x")]
            if kind == "sync":
                unsent.append(call(kind, method, "x", cancel=cancelled))
            if method == "execute_with_outcome":
                self.assertEqual((lost["kind"], lost["error"].dispatched), (lost_kind, True))
                self.assertEqual([(o["kind"], o["error"].dispatched) for o in unsent], [("not_dispatched", False)] * len(unsent))
                continue
            self.assertEqual((lost.kind, lost.error.dispatched), (lost_kind, True))
            for outcome in unsent:
                self.assertEqual((outcome.kind, outcome.ok), ("not_dispatched", False))
                with self.assertRaises(UnknownOutcomeError) as caught:
                    outcome.raise_for_error()
                self.assertFalse(caught.exception.dispatched)

    @both_clients
    def test_second_address_is_tried(self, kind: str) -> None:
        net = self.network({"body": RESULT}, addresses=2)
        serve = net.on_connect
        net.on_connect = lambda c, a: refuse(c, a) if a[0].endswith(".1") else serve(c, a)
        self.assertTrue(call(kind, "execute", "x").ok)

    @both_clients
    def test_connection_lost_after_sending(self, kind: str) -> None:
        self.network({"hang_up": True})
        err = error_from(kind, "execute", "x")
        self.assertIs(type(err), UnknownOutcomeError)
        self.assertTrue(err.dispatched)
        self.assertIn("completion unknown", str(err))
        self.assertNotIn("not sent", str(err))

    @both_clients
    def test_deadline_after_sending(self, kind: str) -> None:
        net = self.network({"body": RESULT, "stall": threading.Event()})
        err = error_from(kind, "execute", "x", request_timeout=1.0)
        self.assertIsInstance(err, RequestTimeoutError)
        self.assertTrue(err.dispatched)
        self.assertEqual(len(net.requests), 1)

    @both_clients
    def test_timeout_of_a_call_replaces_the_one_of_the_client(self, kind: str) -> None:
        def late(reply: dict[str, Any]) -> Callable[[], dict[str, Any]]:
            return lambda: time.sleep(0.3) or reply  # type: ignore[func-returns-value]

        config = {**CONFIG, "timeout": 0.1}
        batch = {"results": [RESULT], "total": 1, "completed": 1, "failed": 0}
        self.network(late({"body": RESULT}), late(sse(RESULT_EVENT)), late({"body": batch}))
        self.assertTrue(call(kind, "execute", "x", request_timeout=20, config=config).ok)
        self.assertTrue(call(kind, "stream", "x", request_timeout=20, config=config).ok)
        items = [{"language": "python3", "code": "x"}]
        self.assertEqual(call(kind, "batch", items, timeout=20, config=config).completed, 1)
        self.assertIsInstance(error_from(kind, "execute", "x", request_timeout=3601), InvalidRequestError)

    @both_clients
    def test_local_validation(self, kind: str) -> None:
        net = self.network()
        err = error_from(kind, "execute", 5)
        self.assertIsInstance(err, InvalidRequestError)
        self.assertIsInstance(err, ValueError)
        self.assertFalse(err.dispatched)
        self.assertEqual(net.connects, [])
        with self.assertRaises(InvalidRequestError) as caught:
            SandboxAPI(direct_key="sbx_1", base_url="https://user:secret@host:port")
        self.assertNotIn("secret", str(caught.exception))

    @both_clients
    def test_header_values_that_cannot_be_sent(self, kind: str) -> None:
        net = self.network()
        for agent in ("a\nb", "\u65e5"):
            err = error_from(kind, "execute", "x", config={**CONFIG, "user_agent": agent})
            self.assertIsInstance(err, InvalidRequestError)
        err = error_from(kind, "upload_session_file", "sess_1", "a.txt", b"x", content_type="text/\u65e5")
        self.assertIsInstance(err, InvalidRequestError)
        self.assertEqual(net.connects, [])

    def test_unreadable_answer_is_not_a_value_error(self) -> None:
        self.assertFalse(issubclass(ResponseError, ValueError))

    def test_cancelled_before_start(self) -> None:
        net = self.network()
        cancel = threading.Event()
        cancel.set()
        self.assert_not_sent(error_from("sync", "execute", "x", cancel=cancel), "Caller cancelled")
        self.assertEqual(net.connects, [])


class UnreadableErrorBodyTests(PortFreeTestCase):
    HEADERS = {"X-Request-ID": "req_1", "X-Account-Request-ID": "acct_1", "Retry-After": "3", "Content-Length": "50"}

    def answer(self, status: int, *, stalls: bool = True) -> dict[str, Any]:
        reply = {"status": status, "headers": self.HEADERS, "raw": b'{"error": {"code": "RATE_LI'}
        return {**reply, "stall": threading.Event()} if stalls else reply

    @both_clients
    def test_status_and_headers_still_make_an_api_error(self, kind: str) -> None:
        for stalls in (True, False):
            self.network(self.answer(429, stalls=stalls), self.answer(429, stalls=stalls))
            outcome = call(kind, "execute_with_outcome", "x", request_timeout=1.0)
            self.assertEqual((outcome["kind"], outcome["request_id"]), ("api_error", "req_1"))
            streamed = call(kind, "stream", "x", request_timeout=1.0)
            self.assertEqual(streamed.kind, "api_error")
            for err in (outcome["error"], streamed.error):
                self.assertIsInstance(err, RateLimitError)
                self.assertEqual((err.status, err.code, err.message, err.retry_after), (429, "HTTP_ERROR", "", 3.0))
                self.assertEqual((err.request_id, err.account_request_id), ("req_1", "acct_1"))

    def test_gateway_failure_on_a_post_stays_unknown(self) -> None:
        self.network(self.answer(502), self.answer(502, stalls=False))
        lost = error_from("sync", "execute", "x", request_timeout=1.0)
        self.assertIs(type(lost), UnknownOutcomeError)
        assert isinstance(lost, UnknownOutcomeError)
        self.assertEqual((lost.status, lost.dispatched, lost.request_id), (502, True, "req_1"))
        self.assertIsInstance(error_from("sync", "health"), APIError)

    def test_cancelling_keeps_its_own_error(self) -> None:
        for method in ("execute", "stream"):
            cancel = threading.Event()

            def cancel_soon(cancel: threading.Event = cancel) -> dict[str, Any]:
                threading.Timer(0.3, cancel.set).start()
                return self.answer(429)

            self.network(cancel_soon)
            if method == "stream":
                err = call("sync", "stream", "x", cancel=cancel).error
            else:
                err = error_from("sync", method, "x", cancel=cancel)
            self.assertIsInstance(err, CancelledError)
            self.assertEqual((err.status, err.request_id, err.account_request_id), (429, "req_1", "acct_1"))


class GatewayTests(PortFreeTestCase):
    @both_clients
    def test_gateway_failure_on_a_post_is_an_unknown_outcome(self, kind: str) -> None:
        for status in (502, 504, 520, 599):
            reply = {"status": status, "headers": {"X-Request-ID": "req_1"}, "raw": b"<html>bad gateway</html>"}
            self.network(reply)
            err = error_from(kind, "submit", "x")
            self.assertIs(type(err), UnknownOutcomeError)
            assert isinstance(err, UnknownOutcomeError)
            self.assertEqual((err.status, err.dispatched, err.request_id), (status, True, "req_1"))
            self.assertIn(f"HTTP {status}", str(err))

    def test_definite_errors_stay_api_errors(self) -> None:
        envelope = {"error": {"code": "SERVICE_UNAVAILABLE", "message": "busy"}}
        for method, args, status, body in (
            ("execute", ("x",), 502, envelope),
            ("execute", ("x",), 500, {}),
            ("execute", ("x",), 503, {}),
            ("health", (), 502, {}),
        ):
            self.network({"status": status, "body": body})
            err = error_from("sync", method, *args)
            assert isinstance(err, APIError)
            self.assertEqual((err.status, err.dispatched), (status, True))

    def test_rapidapi_gateway_message_is_kept_and_cleaned(self) -> None:
        body = {"message": "You are not\nsubscribed\x00 to this API." + "x" * 1000}
        self.network({"status": 403, "body": body}, {"status": 504, "body": {"message": "upstream\ttimed out"}})
        err = error_from("sync", "execute", "x")
        assert isinstance(err, APIError)
        self.assertEqual(err.code, "HTTP_ERROR")
        self.assertTrue(err.message.startswith("You are not subscribed to this API."))
        self.assertLessEqual(len(err.message), 300)
        lost = error_from("sync", "execute", "x")
        assert isinstance(lost, UnknownOutcomeError)
        self.assertEqual((lost.status, lost.server_message), (504, "upstream timed out"))

    def test_code_table_matches_the_server(self) -> None:
        self.assertIsInstance(make_api_error(409, "ALREADY_CREATED"), ConflictError)
        self.assertIsInstance(make_api_error(410, "SESSION_EXPIRED"), NotFoundError)


class WaitingTests(PortFreeTestCase):
    def wait(self, kind: str, method: str = "wait_for_job", *args: Any, **kwargs: Any) -> tuple[Any, list[float]]:
        """Wait on a fake clock; return the job or error, and the delays between polls."""
        now = [100.0]
        delays: list[float] = []

        def sleep(seconds: float) -> None:
            delays.append(seconds)
            now[0] += seconds

        async def async_sleep(seconds: float) -> None:
            sleep(seconds)

        options = {"clock": lambda: now[0], "sleep": sleep if kind == "sync" else async_sleep, **kwargs}
        try:
            return call(kind, "wait_for_job", "job_1", **options), delays
        except SandboxError as err:
            return err, delays

    @both_clients
    def test_time_budget_decides_and_delays_grow(self, kind: str) -> None:
        net = self.network(*[job("running")] * 40)
        err, delays = self.wait(kind)
        self.assertIsInstance(err, UnknownOutcomeError)
        self.assertEqual(err.known_job_id, "job_1")
        self.assertEqual(delays[:6], [1.0, 1.5, 2.25, 3.375, 5.0, 5.0])
        self.assertLess(sum(delays), 60)
        self.assertGreater(sum(delays), 50)
        self.assertEqual(len(net.requests), len(delays) + 1)

    @both_clients
    def test_explicit_poll_limit_and_longer_retry_after(self, kind: str) -> None:
        slow = job("queued")
        slow["headers"] = {"Retry-After": "7"}
        net = self.network(*[slow] * 5)
        err, delays = self.wait(kind, max_polls=3)
        self.assertIsInstance(err, UnknownOutcomeError)
        self.assertEqual((delays, len(net.requests)), ([7.0, 7.0], 3))
        for bad in (0, 1001, True, 2.0):
            with self.assertRaises(InvalidRequestError):
                call("sync", "wait_for_job", "job_1", max_polls=bad)

    @both_clients
    def test_unknown_job_status_is_not_final(self, kind: str) -> None:
        later = {"body": {**load_fixture("v4.4", "forward_compat_async_job.json"), "job_id": "job_1"}}
        self.network(later, DONE)
        result, _delays = self.wait(kind)
        self.assertEqual(result.status, "succeeded")

    @both_clients
    def test_temporary_failures_are_retried(self, kind: str) -> None:
        failures = [{"status": s, "raw": b""} for s in (500, 502, 503)]
        failures += [{"hang_up": True}, {"raw": b"{", "headers": {"Content-Length": "50"}}]
        self.network(*failures, job("running"), *failures, DONE)
        result, delays = self.wait(kind)
        self.assertEqual(result.status, "succeeded")
        self.assertEqual(len(delays), 11)

    @both_clients
    def test_unreachable_server_is_retried(self, kind: str) -> None:
        net = self.network(DONE)
        serve = net.on_connect
        net.on_connect = lambda c, a: refuse(c, a) if len(net.connects) < 3 else serve(c, a)
        self.assertEqual(self.wait(kind)[0].status, "succeeded")

    @both_clients
    def test_sixth_failure_in_a_row_is_raised(self, kind: str) -> None:
        busy = {"status": 503, "body": {"error": {"code": "SERVICE_UNAVAILABLE"}}}
        net = self.network(*[busy] * 10)
        err, _ = self.wait(kind)
        self.assertIsInstance(err, ServiceUnavailableError)
        self.assertEqual((err.known_job_id, len(net.requests)), ("job_1", 6))

    @both_clients
    def test_client_errors_are_final_and_carry_the_job_id(self, kind: str) -> None:
        for status, code, cls in ((404, "JOB_NOT_FOUND", NotFoundError), (401, "UNAUTHORIZED", AuthenticationError)):
            reply = {"status": status, "headers": {"Retry-After": "2"}, "body": {"error": {"code": code}}}
            net = self.network(reply)
            err, _ = self.wait(kind)
            self.assertIsInstance(err, cls)
            self.assertEqual((err.known_job_id, len(net.requests)), ("job_1", 1))

    @both_clients
    def test_rate_limit_is_waited_out_when_there_is_time(self, kind: str) -> None:
        def limited(**headers: str) -> dict[str, Any]:
            return {"status": 429, "headers": headers, "body": {"error": {"code": "RATE_LIMITED"}}}

        # Eight in a row: they do not count as failures.
        net = self.network(*[limited(**{"Retry-After": "6"})] * 8, DONE)
        result, delays = self.wait(kind)
        self.assertEqual((result.status, delays, len(net.requests)), ("succeeded", [6.0] * 8, 9))

        # The server does not say how long, or longer than the time left.
        for reply in (limited(), limited(**{"Retry-After": "60"})):
            net = self.network(reply)
            err, delays = self.wait(kind)
            self.assertIsInstance(err, RateLimitError)
            self.assertEqual((err.known_job_id, delays, len(net.requests)), ("job_1", [], 1))

    @both_clients
    def test_unsent_polls_do_not_say_that_the_job_was_not_sent(self, kind: str) -> None:
        net = self.network()
        net.on_connect = refuse
        err, _ = self.wait(kind)
        self.assertIs(type(err), UnknownOutcomeError)
        self.assertEqual((err.dispatched, err.known_job_id, len(net.connects)), (True, "job_1", 6))
        self.assertNotIn("not sent", str(err))
        self.assertIn("Connection refused", str(err.cause))

    def test_cancelling_while_a_poll_connects_does_not_say_so_either(self) -> None:
        net = self.network()
        cancel = threading.Event()

        def cancel_soon(client: Any, address: Any) -> None:
            cancel.set()
            drop_packets(client, address)

        net.on_connect = cancel_soon
        err = error_from("sync", "wait_for_job", "job_1", cancel=cancel)
        self.assertIsInstance(err, CancelledError)
        self.assertEqual((err.dispatched, err.known_job_id, len(net.connects)), (True, "job_1", 1))
        self.assertNotIn("not sent", str(err))

    @both_clients
    def test_malformed_result_carries_the_job_id(self, kind: str) -> None:
        self.network(job("succeeded", result={"status": "completed"}))
        err, _ = self.wait(kind)
        self.assertIsInstance(err, ResponseError)
        self.assertEqual(err.known_job_id, "job_1")

    @both_clients
    def test_exhausted_budget_names_the_last_failure(self, kind: str) -> None:
        net = self.network()
        net.on_connect = refuse
        err, _ = self.wait(kind, max_seconds=4.0)
        self.assertIn("budget exhausted", str(err))
        self.assertIn("Connection refused", str(err.cause))

    @both_clients
    def test_run_async_waits_for_the_execution_timeout_plus_a_minute(self, kind: str) -> None:
        accepted = {"status": 202, "body": {"job_id": "job_1", "status": "queued", "poll_url": "/v1/executions/job_1"}}
        for timeout, budget, expected in ((None, None, 60.0), (300, None, 360.0), (300, 5.0, 5.0)):
            self.network(accepted)
            target = SandboxAPI if kind == "sync" else AsyncSandboxAPI
            waiter = mock.Mock() if kind == "sync" else mock.AsyncMock()
            with mock.patch.object(target, "wait_for_job", waiter):
                call(kind, "run_async", "x", timeout=timeout, max_seconds=budget)
            self.assertEqual(waiter.call_args.kwargs["max_seconds"], expected)
            self.assertIsNone(waiter.call_args.kwargs["max_polls"])


class StreamTests(PortFreeTestCase):
    @both_clients
    def test_many_small_events(self, kind: str) -> None:
        # 80,000 output lines are under half the server's output cap, but over 3 MiB on the wire.
        events = b"".join(b'event: stdout\ndata: {"data":"%d\\n"}\n\n' % n for n in range(80_000))
        self.assertGreater(len(events), 3 * 1024 * 1024)
        self.network(sse(events, RESULT_EVENT))
        outcome = call(kind, "stream", "x")
        self.assertEqual((outcome.kind, outcome.stdout.count("\n")), ("stream_result", 80_000))

    @both_clients
    def test_budgets_can_be_lowered_and_raised(self, kind: str) -> None:
        self.assertEqual(streaming.DEFAULT_MAX_STREAM_WIRE_BYTES, 48 * 1024 * 1024)
        self.assertEqual(streaming.DEFAULT_MAX_STREAM_OUTPUT_BYTES, 4 * 1024 * 1024)
        big = b'event: stdout\ndata: {"data":"%s"}\n\n' % (b"x" * (5 * 1024 * 1024))
        reply = sse(big, RESULT_EVENT)
        self.network(reply, reply, reply)
        outcome = call(kind, "stream", "x")
        self.assertEqual((outcome.kind, outcome.error_code), ("stream_incomplete", "OUTPUT_BYTE_BUDGET"))
        self.assertEqual(len(outcome.stdout), 4 * 1024 * 1024)
        raised = call(kind, "stream", "x", max_output_bytes=6 * 1024 * 1024)
        self.assertTrue(raised.ok)
        lowered = call(kind, "stream", "x", max_wire_bytes=4096)
        self.assertEqual((lowered.kind, lowered.error_code), ("stream_incomplete", "STREAM_BYTE_BUDGET"))

    @both_clients
    def test_unknown_events_are_skipped_unparsed(self, kind: str) -> None:
        extra = b"event: ping\ndata: keep-alive, not JSON\n\ndata: no name\n\n"
        self.network(sse(extra, b'event: stdout\ndata: {"data":"a"}\n\n', extra, RESULT_EVENT))
        outcome = call(kind, "stream", "x")
        self.assertEqual((outcome.kind, outcome.stdout), ("stream_result", "a"))

    @both_clients
    def test_unknown_result_status_is_not_ok(self, kind: str) -> None:
        reply = sse(b'event: result\ndata: {"status":"future_status","exit_code":0}\n\n')
        self.network(reply)
        outcome = call(kind, "stream", "x")
        self.assertEqual((outcome.kind, outcome.result.status, outcome.ok), ("stream_result", "future_status", False))

    def test_line_ends_split_over_chunks(self) -> None:
        wire = ': c\r\nevent: stdout\r\ndata: {"data":"\u65e5"}\r\n\r\nevent: stderr\rdata: {"data":"b"}\r\r'.encode()
        expected = [("stdout", {"data": "\u65e5"}), ("stderr", {"data": "b"})]
        for size in (1, 2, 3, 5, len(wire)):
            chunks = [wire[i : i + size] for i in range(0, len(wire), size)]
            self.assertEqual(list(iter_sse_events(chunks)), expected)

    def test_one_long_line_is_scanned_once(self) -> None:
        wire = b'event: stdout\ndata: {"data":"' + b"x" * (8 * 1024 * 1024) + b'"}\n\n'
        chunks = [wire[i : i + 16384] for i in range(0, len(wire), 16384)]
        started = time.monotonic()
        events = list(iter_sse_events(chunks))
        self.assertEqual(len(events[0][1]["data"]), 8 * 1024 * 1024)
        # Rescanning the line for every chunk took over a minute.
        self.assertLess(time.monotonic() - started, 10)

    @both_clients
    def test_ok_and_raise_for_error(self, kind: str) -> None:
        good = sse(RESULT_EVENT)
        failed_program = sse(b'event: result\ndata: {"status":"completed","exit_code":3}\n\n')
        self.network(good, failed_program)
        outcome = call(kind, "stream", "x")
        self.assertTrue(outcome.ok)
        self.assertIs(outcome.raise_for_error(), outcome)
        outcome = call(kind, "stream", "x")
        self.assertFalse(outcome.ok)
        self.assertEqual(outcome.raise_for_error().result.exit_code, 3)

        rejected = {"status": 429, "body": {"error": {"code": "RATE_LIMITED", "message": "slow down"}}}
        midway = sse(
            b'event: stdout\ndata: {"data":"a"}\n\n',
            b'event: error\ndata: {"code":"SERVICE_UNAVAILABLE","message":"busy"}\n\n',
        )
        for reply, outcome_kind, cls in (
            (rejected, "api_error", RateLimitError),
            (midway, "stream_error", ServiceUnavailableError),
            (sse(b""), "stream_incomplete", ResponseError),
            ({"hang_up": True}, "stream_completion_unknown", UnknownOutcomeError),
        ):
            self.network(reply)
            outcome = call(kind, "stream", "x")
            self.assertEqual((outcome.kind, outcome.ok), (outcome_kind, False))
            with self.assertRaises(cls) as caught:
                outcome.raise_for_error()
            self.assertIs(caught.exception, outcome.error)

    @both_clients
    def test_callback_errors_reach_the_caller(self, kind: str) -> None:
        def fail(_text: str) -> None:
            raise RateLimitError(429, "RATE_LIMITED")

        self.network(sse(b'event: stdout\ndata: {"data":"a"}\n\n', RESULT_EVENT))
        self.assertIsInstance(error_from(kind, "stream", "x", on_stdout=fail), RateLimitError)

    @both_clients
    def test_errors_after_the_headers_have_status_and_request_ids(self, kind: str) -> None:
        output = b'event: stdout\ndata: {"data":"a"}\n\n'
        for reply, outcome_kind, code in (
            (sse(output), "stream_incomplete", "MISSING_FINAL_RESULT"),
            (sse(output, b"event: result\ndata: {\n\n"), "stream_incomplete", None),
            (sse(output, b'event: error\ndata: {"code":"SERVICE_UNAVAILABLE"}\n\n'), "stream_error", "SERVICE_UNAVAILABLE"),
            ({**sse(output), "stall": threading.Event()}, "stream_completion_unknown", None),
            ({"raw": b"{}"}, "stream_incomplete", "EXPECTED_EVENT_STREAM"),
        ):
            self.network({**reply, "headers": {"X-Request-ID": "req_1", "X-Account-Request-ID": "acct_1"}})
            outcome = call(kind, "stream", "x", request_timeout=1.0)
            self.assertEqual((outcome.kind, outcome.stdout), (outcome_kind, "" if code == "EXPECTED_EVENT_STREAM" else "a"))
            if code is not None:
                self.assertEqual(outcome.error_code, code)
            err = outcome.error
            self.assertEqual((err.status, err.request_id, err.account_request_id), (200, "req_1", "acct_1"))


class RequestTests(PortFreeTestCase):
    @both_clients
    def test_json_is_not_escaped_more_than_needed(self, kind: str) -> None:
        code = 'print("\u65e5 <b> & \'c\'")'
        net = self.network({"body": RESULT})
        call(kind, "execute", code)
        self.assertIn("\u65e5 <b> & 'c'".encode(), net.requests[0][3])

    @both_clients
    def test_install_idempotency_key(self, kind: str) -> None:
        body = {"session_id": "sess_1", "manager": "pip", "status": "completed", "installed": [], "skipped": []}
        net = self.network({"body": body})
        call(kind, "install_packages", "sess_1", "pip", ["httpx"], idempotency_key="key-1")
        self.assertEqual(net.requests[0][2]["Idempotency-Key"], "key-1")
        for bad in ("", "a b", "x" * 129):
            self.assertIsInstance(
                error_from(kind, "install_packages", "sess_1", "pip", ["httpx"], idempotency_key=bad),
                InvalidRequestError,
            )
        rapid = {"api_key": "rapid", "auth": "rapidapi", "base_url": "http://localhost:9"}
        err = error_from(
            kind, "install_packages", "sess_1", "pip", ["httpx"], idempotency_key="key-1", config=rapid
        )
        self.assertIsInstance(err, InvalidRequestError)

    @both_clients
    def test_empty_idempotency_key_is_refused(self, kind: str) -> None:
        net = self.network()
        items = [{"language": "python3", "code": "x"}]
        for method, args in (
            ("execute", ("x",)),
            ("execute_with_outcome", ("x",)),
            ("stream", ("x",)),
            ("submit", ("x",)),
            ("run_async", ("x",)),
            ("batch", (items,)),
            ("create_session", ()),
            ("open_session", ()),
            ("session_execute", ("sess_1", "x")),
        ):
            err = error_from(kind, method, *args, idempotency_key="")
            self.assertIsInstance(err, InvalidRequestError)
            self.assertIn("Idempotency-Key", str(err))
        self.assertEqual(net.connects, [])

    def test_session_handles_forward_the_install_key(self) -> None:
        body = {"session_id": "sess_1", "manager": "pip", "status": "completed", "installed": [], "skipped": []}
        net = self.network({"status": 201, "body": SESSION}, {"body": body}, {"status": 204})
        with SandboxAPI(**CONFIG).open_session() as session:
            session.install("pip", ["httpx"], idempotency_key="key-1")
        self.assertEqual(net.requests[1][2]["Idempotency-Key"], "key-1")

        async def run() -> None:
            async with AsyncSandboxAPI(**CONFIG) as client:
                async with await client.open_session() as handle:
                    await handle.install("pip", ["httpx"], idempotency_key="key-2")

        net = self.network({"status": 201, "body": SESSION}, {"body": body}, {"status": 204})
        asyncio.run(run())
        self.assertEqual(net.requests[1][2]["Idempotency-Key"], "key-2")

    @both_clients
    def test_idempotency_key_on_a_batch_item_is_refused(self, kind: str) -> None:
        net = self.network()
        err = error_from(kind, "batch", [{"language": "python3", "code": "x", "idempotency_key": "k"}])
        self.assertIsInstance(err, InvalidRequestError)
        self.assertEqual(net.connects, [])

    def test_environment_keys(self) -> None:
        direct, key, api, rapid = (
            "SANDBOXAPI_DIRECT_KEY",
            "SANDBOXAPI_KEY",
            "SANDBOXAPI_API_KEY",
            "SANDBOXAPI_RAPIDAPI_KEY",
        )
        for env, auth, expected in (
            ({direct: "sbx_1"}, None, ("direct", "sbx_1")),
            ({key: "sbx_1"}, None, ("direct", "sbx_1")),
            ({api: "sbx_1"}, None, ("direct", "sbx_1")),
            ({api: "rapid_1"}, None, ("rapidapi", "rapid_1")),
            ({rapid: "rapid_1"}, None, ("rapidapi", "rapid_1")),
            ({direct: "sbx_1", key: "sbx_1", api: "sbx_1"}, None, ("direct", "sbx_1")),
            ({direct: "sbx_1", rapid: "rapid_1"}, None, ("direct", "sbx_1")),
            ({direct: "sbx_1", rapid: "rapid_1"}, "rapidapi", ("rapidapi", "rapid_1")),
            # The prefix of SANDBOXAPI_API_KEY shows its channel; a key of the other channel never conflicts.
            ({direct: "sbx_1", api: "rapid_1"}, None, ("direct", "sbx_1")),
            ({direct: "sbx_1", api: "rapid_1"}, "direct", ("direct", "sbx_1")),
            ({direct: "sbx_1", api: "rapid_1"}, "rapidapi", ("rapidapi", "rapid_1")),
            ({key: "sbx_1", api: "rapid_1", rapid: "rapid_2"}, None, ("direct", "sbx_1")),
            ({key: "sbx_1", api: "rapid_1", rapid: "rapid_2"}, "direct", ("direct", "sbx_1")),
            ({api: "sbx_1", rapid: "rapid_1"}, None, ("direct", "sbx_1")),
            ({api: "sbx_1", rapid: "rapid_1"}, "rapidapi", ("rapidapi", "rapid_1")),
            # With auth="direct", SANDBOXAPI_API_KEY is the last resort whatever its prefix.
            ({api: "plain_1", rapid: "rapid_1"}, "direct", ("direct", "plain_1")),
            ({direct: "sbx_1", api: "sbx_2", rapid: "rapid_1"}, "rapidapi", ("rapidapi", "rapid_1")),
            ({api: "rapid_1"}, "rapidapi", ("rapidapi", "rapid_1")),
            ({direct: "", key: "", api: "", rapid: "rapid_1"}, None, ("rapidapi", "rapid_1")),
            ({direct: "", key: "sbx_1", api: "", rapid: ""}, None, ("direct", "sbx_1")),
        ):
            with self.subTest(env=env, auth=auth):
                self.assertEqual(resolve_auth_and_key(auth=auth, environ=env), expected)
        for env, auth in (
            ({}, None),
            ({direct: "", key: "", api: "", rapid: ""}, None),
            ({direct: "sbx_1", key: "sbx_2"}, None),
            ({direct: "sbx_1", api: "sbx_2"}, None),
            ({direct: "sbx_1", api: "sbx_2"}, "direct"),
            ({key: "sbx_1", api: "sbx_2"}, None),
            ({api: "rapid_1", rapid: "rapid_2"}, None),
            ({api: "rapid_1", rapid: "rapid_2"}, "rapidapi"),
            ({key: "sbx_1", api: "rapid_1", rapid: "rapid_2"}, "rapidapi"),
            ({rapid: "rapid_1"}, "direct"),
            ({direct: "sbx_1"}, "rapidapi"),
            ({rapid: "sbx_1"}, "rapidapi"),
        ):
            with self.subTest(env=env, auth=auth), self.assertRaises(InvalidRequestError) as caught:
                resolve_auth_and_key(auth=auth, environ=env)
            for secret in filter(None, env.values()):
                self.assertNotIn(secret, str(caught.exception))


class SessionCloseTests(PortFreeTestCase):
    BUSY = {"status": 503, "body": {"error": {"code": "SERVICE_UNAVAILABLE"}}}

    def close_repeatedly(self, kind: str, times: int) -> list[str]:
        info = mock.Mock(id="sess_1")
        if kind == "sync":
            handle = SessionHandle(SandboxAPI(**CONFIG), info)
            return [handle.close() for _ in range(times)]

        async def run() -> list[str]:
            async_handle = AsyncSessionHandle(AsyncSandboxAPI(**CONFIG), info)
            return [await async_handle.close() for _ in range(times)]

        return asyncio.run(run())

    @both_clients
    def test_only_a_confirmed_close_is_remembered(self, kind: str) -> None:
        net = self.network(self.BUSY, {"hang_up": True}, {"status": 204})
        self.assertEqual(self.close_repeatedly(kind, 4), ["unconfirmed", "unconfirmed", "closed", "closed"])
        self.assertEqual(len(net.requests), 3)

    @both_clients
    def test_expired_sessions_count_as_closed(self, kind: str) -> None:
        for status, code in ((404, "SESSION_NOT_FOUND"), (410, "SESSION_EXPIRED")):
            net = self.network({"status": status, "body": {"error": {"code": code}}})
            self.assertEqual(self.close_repeatedly(kind, 2), ["already_expired", "already_expired"])
            self.assertEqual(len(net.requests), 1)


class ConnectDeadlineTests(PortFreeTestCase):
    """The deadline and cancellation cover connecting and the TLS handshake."""

    HTTPS = {"direct_key": "sbx_test_key"}

    @both_clients
    def test_addresses_that_drop_packets_share_one_deadline(self, kind: str) -> None:
        net = self.network(addresses=4)
        net.on_connect = drop_packets
        err = error_from(kind, "execute", "x", request_timeout=0.3)
        self.assertEqual(len(net.connects), 1)
        self.assertIsInstance(err, RequestTimeoutError)
        self.assertFalse(err.dispatched)
        self.assertIn("not sent", str(err))

    @both_clients
    def test_stalled_tls_handshake(self, kind: str) -> None:
        net = self.network()
        net.on_connect = accept_silently
        err = error_from(kind, "execute", "x", request_timeout=0.3, config=self.HTTPS)
        self.assertIsInstance(err, RequestTimeoutError)
        self.assertFalse(err.dispatched)

    def test_cancel_interrupts_connecting(self) -> None:
        for connect in (drop_packets, accept_silently):
            net = self.network(addresses=4)
            cancel = threading.Event()

            def cancel_soon(client: Any, address: Any, connect: Any = connect) -> None:
                threading.Timer(0.05, cancel.set).start()
                connect(client, address)

            net.on_connect = cancel_soon
            err = error_from("sync", "execute", "x", cancel=cancel, config=self.HTTPS)
            self.assertIsInstance(err, CancelledError)
            self.assertFalse(err.dispatched)
            self.assertEqual(len(net.connects), 1)

    def test_cancel_interrupts_a_blocked_write(self) -> None:
        net = self.network()
        net.on_connect = accept_silently
        cancel = threading.Event()
        threading.Timer(0.2, cancel.set).start()
        started = time.monotonic()
        # SSLSocket.shutdown() drops the TLS state, so this write could then go on in plain text.
        calls: list[Any] = []
        with mock.patch.object(_ClientSocket, "shutdown", lambda *args: calls.append(args)):
            err = error_from("sync", "execute", "x" * 1_500_000, cancel=cancel, request_timeout=20)
        self.assertIsInstance(err, CancelledError)
        self.assertTrue(err.dispatched)
        self.assertLess(time.monotonic() - started, 15)
        self.assertEqual(calls, [])

    @both_clients
    def test_stream_deadline_while_connecting(self, kind: str) -> None:
        net = self.network(addresses=4)
        net.on_connect = drop_packets
        outcome = call(kind, "stream", "x", request_timeout=0.3)
        self.assertEqual(len(net.connects), 1)
        self.assertEqual(outcome.kind, "not_dispatched")
        self.assertIsInstance(outcome.error, RequestTimeoutError)
        self.assertFalse(outcome.error.dispatched)

    def test_async_stream_does_not_wait_for_a_stuck_dns_lookup(self) -> None:
        net = self.network({"body": RESULT})
        release = threading.Event()
        lookup = net.getaddrinfo

        def slow_lookup(*args: Any) -> Any:
            release.wait(20)
            return lookup(*args)

        net.getaddrinfo = slow_lookup  # type: ignore[method-assign]

        async def run() -> StreamOutcome:
            client = AsyncSandboxAPI(**CONFIG)
            started = time.monotonic()
            outcome = await client.stream("x", request_timeout=0.1)
            self.assertLess(time.monotonic() - started, 10)
            release.set()
            await client.aclose()
            self.assertEqual((len(client._background_tasks), len(client._active_ops)), (0, 0))
            return outcome

        outcome = asyncio.run(run())
        self.assertEqual(outcome.kind, "not_dispatched")
        self.assertIsInstance(outcome.error, RequestTimeoutError)
        assert isinstance(outcome.error, RequestTimeoutError)
        self.assertFalse(outcome.error.dispatched)
        self.assertEqual(net.connects, [])

    def test_socket_timeout_is_reported_as_the_deadline(self) -> None:
        # The socket can time out a moment before the deadline check sees it.
        scope = mock.Mock(deadline=time.monotonic() + 60, phase="execute")
        response = mock.Mock(fp=None)
        response.read1.side_effect = TimeoutError("timed out")
        with self.assertRaises(RequestTimeoutError) as caught:
            transport.read_chunk(response, 1024, scope)
        self.assertTrue(caught.exception.dispatched)
        # ETIMEDOUT comes from the system, not from the client deadline.
        err = transport._transport_error(TimeoutError(60, "Operation timed out"), phase="execute", dispatched=False)
        self.assertIs(type(err), UnknownOutcomeError)

    @both_clients
    def test_no_sockets_or_threads_are_left_open(self, kind: str) -> None:
        duplicates: list[socket.socket] = []
        net = self.network({"body": RESULT}, {"hang_up": True}, {"status": 500})
        new_socket = net.socket

        def tracked(*args: Any) -> Any:
            sock = new_socket(*args)
            original = sock.dup
            sock.dup = lambda: duplicates.append(original()) or duplicates[-1]  # type: ignore[func-returns-value]
            return sock

        net.socket = tracked  # type: ignore[method-assign]
        before = threading.active_count()
        for _ in range(3):
            try:
                call(kind, "execute", "x")
            except SandboxError:
                pass
        net.on_connect = refuse
        error_from(kind, "execute", "x")
        self.assertEqual([d.fileno() for d in duplicates], [-1] * len(duplicates))
        self.assertTrue(eventually(lambda: threading.active_count() <= before))
        self.assertEqual(len(duplicates), 4)


class AsyncCancellationTests(PortFreeTestCase):
    def test_cleanup_in_a_cancelled_task_waits_for_a_slot(self) -> None:
        stall = threading.Event()
        net = self.network({"body": RESULT, "stall": stall}, {"status": 204})

        async def run() -> None:
            client = AsyncSandboxAPI(**CONFIG, max_concurrency=1)
            ready = asyncio.Event()

            async def work() -> None:
                try:
                    ready.set()
                    await asyncio.sleep(30)
                finally:
                    await client.close_session("sess_1")

            task = asyncio.create_task(work())
            await ready.wait()
            busy = asyncio.create_task(client.execute("x"))
            while not net.requests:
                await asyncio.sleep(0.005)
            task.cancel()
            await asyncio.sleep(0.05)
            self.assertFalse(task.done())
            stall.set()
            with self.assertRaises(asyncio.CancelledError):
                await task
            self.assertTrue((await busy).ok)
            await client.aclose()

        asyncio.run(run())
        self.assertEqual([r[:2] for r in net.requests][1:], [("DELETE", "/v1/sessions/sess_1")])

    def test_waiting_for_a_slot_can_be_cancelled_or_expire_without_losing_it(self) -> None:
        stall = threading.Event()
        net = self.network({"body": RESULT, "stall": stall}, {"body": RESULT})

        async def run() -> None:
            client = AsyncSandboxAPI(**CONFIG, max_concurrency=1)
            busy = asyncio.create_task(client.execute("x"))
            while not net.requests:
                await asyncio.sleep(0.005)
            with self.assertRaises(RequestTimeoutError) as caught:
                await client.execute("late", request_timeout=0.05)
            self.assertFalse(caught.exception.dispatched)
            self.assertIn("free slot; the request was not sent", str(caught.exception))

            waiting = asyncio.create_task(client.execute("cancelled"))
            await asyncio.sleep(0.02)
            waiting.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await waiting

            # Cancel in the same tick in which the slot becomes free.
            racing = asyncio.create_task(client.execute("racing"))
            await asyncio.sleep(0.02)
            sem = client._get_executor_semaphore(asyncio.get_running_loop())
            sem.release()
            racing.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await racing
            await asyncio.sleep(0.02)
            self.assertEqual(sem._value, 1)
            await sem.acquire()

            stall.set()
            await busy
            self.assertTrue((await client.execute("next")).ok)
            self.assertEqual(sem._value, 1)
            await client.aclose()

        asyncio.run(run())
        self.assertEqual([json.loads(r[3])["code"] for r in net.requests], ["x", "next"])

    def test_deadline_while_the_executor_is_busy_was_not_sent(self) -> None:
        net = self.network()
        release = threading.Event()

        async def run() -> None:
            with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
                pool.submit(release.wait, 5)
                client = AsyncSandboxAPI(**CONFIG, executor=pool)
                with self.assertRaises(RequestTimeoutError) as caught:
                    await client.execute("x", request_timeout=0.05)
                self.assertFalse(caught.exception.dispatched)
                release.set()
                await client.aclose()

        asyncio.run(run())
        self.assertEqual(net.connects, [])

    def test_session_created_at_the_deadline_is_closed_and_reported_as_a_timeout(self) -> None:
        def answers_too_late(*, cancel: Any, **_options: Any) -> Any:
            cancel.dispatched = True
            cancel.wait(10)
            return mock.Mock(id="sess_1")

        async def run() -> None:
            client = AsyncSandboxAPI(**CONFIG)
            with mock.patch.object(client._sync, "create_session", answers_too_late):
                with mock.patch.object(client._sync, "close_session") as close:
                    with self.assertRaises(RequestTimeoutError) as caught:
                        await client.create_session(timeout=0.05)
            self.assertEqual((caught.exception.known_session_id, caught.exception.dispatched), ("sess_1", True))
            close.assert_called_once()
            await client.aclose()

        asyncio.run(run())

    def test_cancelling_wakes_the_request_without_polling(self) -> None:
        net = self.network({"body": RESULT, "stall": threading.Event()}, sse() | {"stall": threading.Event()})

        async def run() -> None:
            client = AsyncSandboxAPI(**CONFIG)
            for sent, start in enumerate((client.execute, client.stream), 1):
                task = asyncio.create_task(start("x"))
                while len(net.requests) < sent:
                    await asyncio.sleep(0.005)
                task.cancel()
                with self.assertRaises(asyncio.CancelledError):
                    await task
                # The worker ended within the grace period, so nothing is left to wait for.
                self.assertEqual(len(client._background_tasks), 0)

        with mock.patch.object(transport, "_CANCEL_POLL_SECONDS", 60):
            asyncio.run(run())

    def test_slow_callback_past_the_deadline_ends_the_stream_with_a_timeout(self) -> None:
        events = b'event: stdout\ndata: {"data":"a"}\n\n' * 5
        self.network(sse(events, RESULT_EVENT))
        seen: list[str] = []

        async def slow(text: str) -> None:
            seen.append(text)
            await asyncio.sleep(1.2)

        outcome = call("async", "stream", "x", request_timeout=1.0, max_pending_callbacks=1, on_stdout=slow)
        self.assertEqual(outcome.kind, "stream_completion_unknown")
        self.assertIsInstance(outcome.error, RequestTimeoutError)
        self.assertTrue(outcome.error.dispatched)
        self.assertEqual(seen, ["a"])
        self.assertTrue(outcome.stdout)


class ParserTests(unittest.TestCase):
    def test_types_stay_strict(self) -> None:
        for change in ({"status": None}, {"status": 1}, {"status": ""}, {"exit_code": "0"}, {"stdout": None}):
            with self.assertRaises(ResponseError):
                parse_execution_result({**RESULT, **change})


if __name__ == "__main__":
    unittest.main()
