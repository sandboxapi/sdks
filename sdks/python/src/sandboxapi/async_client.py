"""Asynchronous, zero-dependency Python client for SandboxAPI (/v1 REST).

Built strictly on Python's standard library (`asyncio` + `SandboxAPI`) so it
requires zero third-party packages while preserving 100% parity with the
hardened synchronous transport, origin/channel guards, bounded reads, and
v4.4 persistent-session silent-downgrade cleanup.

Concurrency notes:
- Calls execute via `loop.run_in_executor(executor, ...)`. When `executor` is
  `None`, Python uses the loop's default `ThreadPoolExecutor`
  (`min(32, (os.cpu_count() or 1) + 4)` threads). Supply a custom `executor`
  if you need higher concurrent in-flight request fan-out.
- Read `result.meta` rather than `client.last_meta` when overlapping requests
  run concurrently on the same `AsyncSandboxAPI` instance.
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Mapping, Sequence
import concurrent.futures
import inspect
import itertools
import os
import threading
import time
from typing import Any, TypeVar
import weakref

from .client import (
    DEFAULT_WAIT_SECONDS,
    PollPacer,
    SandboxAPI,
    default_wait_seconds,
    polling_exhausted,
    unknown_outcome,
)
from .errors import (
    CancelledError as SDKCancelledError,
    InvalidRequestError,
    RequestTimeoutError,
    SandboxError,
    UnknownOutcomeError,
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
from .streaming import DEFAULT_MAX_STREAM_OUTPUT_BYTES, DEFAULT_MAX_STREAM_WIRE_BYTES
from .transport import DEFAULT_USER_AGENT, CancelToken, completion_text
from .validation import (
    MAX_BATCH_RESPONSE_BYTES,
    MAX_JSON_RESPONSE_BYTES,
    known_identifier,
    validate_identifier,
    validate_max_polls,
    validate_positive_budget,
)

_T = TypeVar("_T")
_StreamCallback = Callable[[str], Any]
_RestartCallback = Callable[[SessionResult], Any]
_DEFAULT_CANCEL_GRACE_SECONDS = 0.25
_DEFAULT_ACLOSE_TIMEOUT_SECONDS = 5.0
_DEFAULT_STREAM_MAX_PENDING = 256


async def _maybe_await(result: Any) -> Any:
    if inspect.isawaitable(result):
        return await result
    return result


def _consume_background_result(task: asyncio.Future[Any]) -> None:
    try:
        if not task.cancelled():
            task.exception()
    except BaseException:
        pass


def _resolve_max_concurrency(
    executor: concurrent.futures.Executor | None,
    max_concurrency: int | None,
) -> int:
    if max_concurrency is not None:
        if type(max_concurrency) is not int or not 1 <= max_concurrency <= 4096:
            raise InvalidRequestError("max_concurrency must be an integer between 1 and 4096")
        return max_concurrency
    if executor is not None:
        max_workers = getattr(executor, "_max_workers", None)
        if isinstance(max_workers, int) and not isinstance(max_workers, bool) and max_workers > 0:
            return min(4096, max_workers)
    return min(32, (os.cpu_count() or 1) + 4)


def _is_task_cancelling(task: asyncio.Task[Any]) -> bool:
    if task.cancelled():
        return True
    cancelling = getattr(task, "cancelling", None)
    if callable(cancelling):
        return bool(cancelling())
    if getattr(task, "_must_cancel", False):
        return True
    # Python 3.10 lacks Task.cancelling(); walk _fut_waiter to detect in-flight
    # cancellation forwarded to an awaited future/task before the task resumes.
    seen: set[int] = set()
    waiter: Any = getattr(task, "_fut_waiter", None)
    while waiter is not None and id(waiter) not in seen:
        seen.add(id(waiter))
        try:
            if waiter.cancelled():
                return True
        except Exception:
            break
        if getattr(waiter, "_must_cancel", False):
            return True
        waiter = getattr(waiter, "_fut_waiter", None)
    return False


async def _await_shielded_with_timeout(
    fut: asyncio.Future[_T],
    timeout: float,
) -> _T:
    """Await `fut` with a bounded timeout without cancelling `fut` and without
    Python 3.10's `asyncio.wait_for` bug that swallows `CancelledError` when
    `fut` completes on the same tick as caller cancellation.
    """
    loop = asyncio.get_running_loop()
    waiter: asyncio.Future[_T] = loop.create_future()

    def on_done(done_fut: asyncio.Future[_T]) -> None:
        if waiter.done():
            _consume_background_result(done_fut)
            return
        if done_fut.cancelled():
            waiter.cancel()
            return
        exc = done_fut.exception()
        if exc is not None:
            waiter.set_exception(exc)
        else:
            waiter.set_result(done_fut.result())

    def on_timeout() -> None:
        if not waiter.done():
            waiter.set_exception(asyncio.TimeoutError())

    if fut.done():
        on_done(fut)
        try:
            return await waiter
        finally:
            if waiter.done() and not waiter.cancelled():
                _consume_background_result(waiter)

    fut.add_done_callback(on_done)
    timer = loop.call_later(max(0.0, timeout), on_timeout)
    try:
        return await waiter
    finally:
        timer.cancel()
        fut.remove_done_callback(on_done)
        if waiter.done() and not waiter.cancelled():
            _consume_background_result(waiter)


async def _acquire_slot(sem: asyncio.Semaphore, timeout: float) -> None:
    """Take one permit within `timeout`. A failed or cancelled wait never keeps a permit,
    and a cancellation is always passed on (Python 3.10's `asyncio.wait_for` can lose it).
    """
    acquiring = asyncio.ensure_future(sem.acquire())
    try:
        await _await_shielded_with_timeout(acquiring, timeout)
    except BaseException:
        if acquiring.done() and not acquiring.cancelled():
            sem.release()
        else:
            acquiring.cancel()
        raise


class AsyncSessionHandle:
    """Async context-managed session handle that sends one single-flight DELETE on close.

    `cleanup_status` holds the outcome of the last close(). After "unconfirmed" the
    session may still be open: call close() again to retry.
    """

    def __init__(
        self,
        client: AsyncSandboxAPI,
        info: SessionInfo,
        *,
        on_kernel_restart: _RestartCallback | None = None,
        close_timeout: float = 5.0,
    ) -> None:
        self._client = client
        self.info = info
        self.id = info.id
        self._on_kernel_restart = on_kernel_restart
        self._close_timeout = validate_positive_budget(close_timeout)
        self._close_task: asyncio.Task[CleanupStatus] | None = None
        self.cleanup_status: CleanupStatus | None = None

    async def __aenter__(self) -> AsyncSessionHandle:
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        # Attempt one single-flight cleanup without masking block exceptions,
        # while always letting asyncio.CancelledError / BaseException propagate.
        try:
            await self.close()
        except Exception:
            if self.cleanup_status is None:
                self.cleanup_status = "unconfirmed"

    async def execute(
        self,
        code: str,
        *,
        stdin: str | None = None,
        timeout: int | None = None,
        request_timeout: float | None = None,
        idempotency_key: str | None = None,
        on_kernel_restart: _RestartCallback | None = None,
    ) -> SessionResult:
        return await self._client.session_execute(
            self.id,
            code,
            stdin=stdin,
            timeout=timeout,
            request_timeout=request_timeout,
            idempotency_key=idempotency_key,
            on_kernel_restart=on_kernel_restart or self._on_kernel_restart,
        )

    async def status(self, *, timeout: float | None = None) -> SessionInfo:
        info = await self._client.get_session(self.id, timeout=timeout)
        self.info = info
        return info

    async def install(
        self,
        manager: str,
        packages: Sequence[str],
        *,
        hashes: Mapping[str, Sequence[str]] | None = None,
        upgrade: bool = False,
        timeout: float | None = None,
        idempotency_key: str | None = None,
    ) -> InstallResult:
        return await self._client.install_packages(
            self.id,
            manager,
            packages,
            hashes=hashes,
            upgrade=upgrade,
            timeout=timeout,
            idempotency_key=idempotency_key,
        )

    async def list_files(self, *, timeout: float | None = None) -> SessionFileList:
        return await self._client.list_session_files(self.id, timeout=timeout)

    async def upload_file(
        self,
        remote_path: str,
        data: bytes | str,
        *,
        content_type: str = "application/octet-stream",
        multipart: bool = False,
        timeout: float | None = None,
    ) -> SessionFileUpload:
        return await self._client.upload_session_file(
            self.id,
            remote_path,
            data,
            content_type=content_type,
            multipart=multipart,
            timeout=timeout,
        )

    async def download_file(
        self,
        remote_path: str,
        *,
        timeout: float | None = None,
    ) -> SessionFileDownload:
        return await self._client.download_session_file(
            self.id,
            remote_path,
            timeout=timeout,
        )

    async def delete_file(
        self,
        remote_path: str,
        *,
        timeout: float | None = None,
    ) -> None:
        await self._client.delete_session_file(
            self.id,
            remote_path,
            timeout=timeout,
        )

    async def _run_close_once(self) -> CleanupStatus:
        """Issue one bounded DELETE on a dedicated daemon thread so user executor saturation cannot starve cleanup."""
        close_deadline = time.monotonic() + self._close_timeout
        loop = asyncio.get_running_loop()
        cancel = CancelToken()
        done_fut: asyncio.Future[CleanupStatus] = loop.create_future()

        def finish(status: CleanupStatus) -> None:
            if loop.is_closed():
                return
            try:
                loop.call_soon_threadsafe(
                    lambda: None if done_fut.done() else done_fut.set_result(status)
                )
            except RuntimeError:
                pass

        def worker() -> None:
            status: CleanupStatus = "unconfirmed"
            try:
                remaining = close_deadline - time.monotonic()
                if remaining > 0 and not cancel.is_set():
                    status = self._client._sync._best_effort_close(self.id, remaining, cancel)
            finally:
                finish(status)

        thread = threading.Thread(target=worker, name="sandboxapi-session-close", daemon=True)
        thread_started = False
        try:
            thread.start()
            thread_started = True
            wait_budget = max(0.0, close_deadline - time.monotonic())
            status = await _await_shielded_with_timeout(done_fut, wait_budget)
        except asyncio.TimeoutError:
            cancel.set()
            if done_fut.done():
                _consume_background_result(done_fut)
            elif thread_started:
                self._client._track_background(done_fut)
            status = "unconfirmed"
        except asyncio.CancelledError:
            cancel.set()
            if thread_started:
                await self._client._drain_bounded(done_fut)
            if self.cleanup_status is None:
                self.cleanup_status = "unconfirmed"
            raise
        except Exception:
            cancel.set()
            if done_fut.done():
                _consume_background_result(done_fut)
            elif thread_started:
                self._client._track_background(done_fut)
            status = "unconfirmed"
        self.cleanup_status = status
        return status

    async def close(self) -> CleanupStatus:
        """Send one unmetered DELETE /v1/sessions/{id} unless the session is known to be gone.

        Owned by one single-flight task so cancelling an individual waiter neither
        aborts the in-flight DELETE nor causes a duplicate DELETE while it runs.
        """
        if self.cleanup_status in ("closed", "already_expired"):
            return self.cleanup_status
        if self._close_task is None or self._close_task.done():
            task = asyncio.create_task(self._run_close_once())
            self._close_task = task
            self._client._track_background(task)
        return await asyncio.shield(self._close_task)


class AsyncSandboxAPI:
    """Official zero-dependency asyncio REST client for SandboxAPI (4.3.0+ with v4.4 sessions)."""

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
        executor: concurrent.futures.Executor | None = None,
        max_concurrency: int | None = None,
        cancel_grace_seconds: float = _DEFAULT_CANCEL_GRACE_SECONDS,
    ) -> None:
        self._sync = SandboxAPI(
            api_key=api_key,
            base_url=base_url,
            timeout=timeout,
            auth=auth,
            direct_key=direct_key,
            allow_custom_origin=allow_custom_origin,
            max_response_bytes=max_response_bytes,
            max_batch_response_bytes=max_batch_response_bytes,
            user_agent=user_agent,
            use_env_proxy=use_env_proxy,
            environ=environ,
        )
        self._executor = executor
        self._max_concurrency = _resolve_max_concurrency(executor, max_concurrency)
        self._executor_sems: weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, asyncio.Semaphore] = (
            weakref.WeakKeyDictionary()
        )
        self._cancel_grace_seconds = validate_positive_budget(cancel_grace_seconds, maximum=30.0)
        self._background_tasks: set[asyncio.Future[Any]] = set()
        self._active_ops: dict[asyncio.Future[None], asyncio.Task[Any] | None] = {}
        self._cancelling_ops: set[asyncio.Future[None]] = set()

    async def __aenter__(self) -> AsyncSandboxAPI:
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        await self.aclose()

    def _prune_closed_executor_sems(self) -> None:
        for lp in [k for k in tuple(self._executor_sems) if k.is_closed()]:
            self._executor_sems.pop(lp, None)

    def _get_executor_semaphore(self, loop: asyncio.AbstractEventLoop) -> asyncio.Semaphore:
        self._prune_closed_executor_sems()
        sem = self._executor_sems.get(loop)
        if sem is None:
            sem = asyncio.Semaphore(self._max_concurrency)
            self._executor_sems[loop] = sem
        return sem

    async def aclose(self, *, timeout: float | None = None) -> None:
        """Drain tracked background tasks (including detached session cleanups) within a bounded budget."""
        budget = (
            validate_positive_budget(timeout)
            if timeout is not None
            else max(_DEFAULT_ACLOSE_TIMEOUT_SECONDS, self._cancel_grace_seconds)
        )
        self._prune_closed_executor_sems()
        deadline = time.monotonic() + budget
        current_task = asyncio.current_task()
        # Yield at least one loop tick so tasks cancelled on the same tick can enter their
        # cancellation handlers and register detached cleanup tasks before we inspect state.
        await asyncio.sleep(0)
        while True:
            pending_bg = [t for t in tuple(self._background_tasks) if not t.done()]
            cancelling_ops = [
                op
                for op, owner in tuple(self._active_ops.items())
                if not op.done()
                and owner is not None
                and owner is not current_task
                and (op in self._cancelling_ops or _is_task_cancelling(owner))
            ]
            pending: list[asyncio.Future[Any]] = [*pending_bg, *cancelling_ops]
            if not pending:
                if not self._background_tasks:
                    return
                await asyncio.sleep(0)
                if not any(not t.done() for t in tuple(self._background_tasks)) and not any(
                    not op.done()
                    and owner is not None
                    and owner is not current_task
                    and (op in self._cancelling_ops or _is_task_cancelling(owner))
                    for op, owner in tuple(self._active_ops.items())
                ):
                    return
                continue
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return
            done, _ = await asyncio.wait(pending, timeout=remaining)
            if not done:
                return
            # Allow done callbacks (e.g., late orphan cleanup scheduling) to run before re-checking.
            await asyncio.sleep(0)

    def _effective_timeout(self, timeout: float | None) -> float:
        if timeout is None:
            return self.timeout
        return validate_positive_budget(timeout)

    def _track_background(self, task: asyncio.Future[Any]) -> None:
        self._background_tasks.add(task)

        def _done(t: asyncio.Future[Any]) -> None:
            self._background_tasks.discard(t)
            _consume_background_result(t)

        task.add_done_callback(_done)

    async def _drain_bounded(self, task: asyncio.Future[Any]) -> None:
        if task.done():
            _consume_background_result(task)
            return
        self._track_background(task)
        try:
            await _await_shielded_with_timeout(task, self._cancel_grace_seconds)
        except BaseException:
            # Worker stays tracked in self._background_tasks until it exits cleanly.
            pass

    @property
    def auth(self) -> str:
        return self._sync.auth

    @property
    def channel(self) -> str:
        return self._sync.channel

    @property
    def base_url(self) -> str:
        return self._sync.base_url

    @property
    def timeout(self) -> float:
        return self._sync.timeout

    @property
    def max_response_bytes(self) -> int:
        return self._sync.max_response_bytes

    @property
    def max_batch_response_bytes(self) -> int:
        return self._sync.max_batch_response_bytes

    @property
    def last_meta(self) -> ResponseMeta | None:
        return self._sync.last_meta

    @property
    def max_concurrency(self) -> int:
        return self._max_concurrency

    async def _run_cancellable(
        self,
        fn: Callable[..., _T],
        *args: Any,
        _deadline: float | None = None,
        _clock: Callable[[], float] | None = None,
        _clock_deadline: float | None = None,
        _timeout_kwarg: str | None = None,
        _phase: str = "request",
        _known_job_id: str | None = None,
        _known_session_id: str | None = None,
        _on_cancelled_result: Callable[[_T], asyncio.Task[Any] | None] | None = None,
        **kwargs: Any,
    ) -> _T:
        def remaining_budget() -> float | None:
            rem: float | None = None
            if _deadline is not None:
                rem = _deadline - time.monotonic()
            if _clock is not None and _clock_deadline is not None:
                clock_rem = _clock_deadline - _clock()
                rem = clock_rem if rem is None else min(rem, clock_rem)
            return rem

        def expired(
            when: str,
            *,
            dispatched: bool = False,
            cause: BaseException | None = None,
        ) -> RequestTimeoutError:
            return RequestTimeoutError(
                f"Client deadline exceeded {when}; {completion_text(dispatched)}",
                phase=_phase,
                known_job_id=_known_job_id,
                known_session_id=_known_session_id,
                cause=cause,
                dispatched=dispatched,
            )

        rem = remaining_budget()
        if rem is not None and rem <= 0:
            raise expired("before the request started")

        loop = asyncio.get_running_loop()
        current_task = asyncio.current_task()
        op_done: asyncio.Future[None] = loop.create_future()
        self._active_ops[op_done] = current_task
        sem = self._get_executor_semaphore(loop)
        permit_acquired = False
        permit_handed_off = False

        try:
            if rem is None or not sem.locked():
                await sem.acquire()
            else:
                try:
                    await _acquire_slot(sem, rem)
                except asyncio.TimeoutError as exc:
                    raise expired("while waiting for a free slot", cause=exc) from exc
            permit_acquired = True
            rem = remaining_budget()
            if rem is not None and rem <= 0:
                raise expired("while waiting for a free slot")

            cancel = CancelToken()
            kwargs["cancel"] = cancel

            def invoke() -> _T:
                if cancel.is_set():
                    raise SDKCancelledError(
                        f"Caller cancelled; {completion_text(False)}",
                        phase=_phase,
                        known_job_id=_known_job_id,
                        known_session_id=_known_session_id,
                        dispatched=False,
                    )
                call_kwargs = kwargs
                budget = remaining_budget()
                if budget is not None:
                    if budget <= 0:
                        raise expired("while waiting for the executor")
                    if _timeout_kwarg is not None:
                        call_kwargs = dict(kwargs)
                        existing = call_kwargs.get(_timeout_kwarg)
                        if existing is None or (
                            isinstance(existing, (int, float))
                            and not isinstance(existing, bool)
                            and budget < existing
                        ):
                            call_kwargs[_timeout_kwarg] = budget
                return fn(*args, **call_kwargs)

            worker: asyncio.Task[_T] = asyncio.ensure_future(loop.run_in_executor(self._executor, invoke))
            worker.add_done_callback(lambda _fut: sem.release())
            permit_handed_off = True

            cleanup_started = False
            cleanup_task: asyncio.Task[Any] | None = None

            def handle_late_result(fut: asyncio.Future[_T]) -> None:
                nonlocal cleanup_started, cleanup_task
                if cleanup_started or _on_cancelled_result is None:
                    return
                try:
                    if fut.cancelled() or fut.exception() is not None:
                        return
                    res = fut.result()
                except BaseException:
                    return
                cleanup_started = True
                cleanup_task = _on_cancelled_result(res)

            try:
                # Shield the first await so caller cancellation signals `cancel` and drains
                # cleanly rather than immediately cancelling the future while the thread runs.
                if rem is None:
                    return await asyncio.shield(worker)
                try:
                    return await _await_shielded_with_timeout(worker, rem)
                except RequestTimeoutError:
                    raise
                except asyncio.TimeoutError:
                    cancel.expire()
                    if not cancel.dispatched:
                        raise
                # Past connecting, the worker stops at once, and knows what the server already answered.
                return await _await_shielded_with_timeout(worker, self._cancel_grace_seconds)
            except RequestTimeoutError:
                raise
            except asyncio.TimeoutError as exc:
                if _on_cancelled_result is not None:
                    if worker.done():
                        handle_late_result(worker)
                    else:
                        worker.add_done_callback(handle_late_result)
                if worker.done():
                    _consume_background_result(worker)
                else:
                    self._track_background(worker)
                raise expired(f"during {_phase}", dispatched=cancel.dispatched, cause=exc) from exc
            except asyncio.CancelledError:
                self._cancelling_ops.add(op_done)
                cancel.set()
                if _on_cancelled_result is not None:
                    if worker.done():
                        handle_late_result(worker)
                    else:
                        worker.add_done_callback(handle_late_result)
                await self._drain_bounded(worker)
                if _on_cancelled_result is not None and worker.done():
                    handle_late_result(worker)
                if cleanup_task is not None and not cleanup_task.done():
                    await self._drain_bounded(cleanup_task)
                raise
        finally:
            if permit_acquired and not permit_handed_off:
                sem.release()
            self._cancelling_ops.discard(op_done)
            self._active_ops.pop(op_done, None)
            if not op_done.done():
                op_done.set_result(None)

    # --- Discovery & health ---

    async def health(self, *, timeout: float | None = None) -> HealthStatus:
        eff_timeout = self._effective_timeout(timeout)
        return await self._run_cancellable(
            self._sync.health,
            timeout=eff_timeout,
            _deadline=time.monotonic() + eff_timeout,
            _timeout_kwarg="timeout",
            _phase="health",
        )

    async def languages(self, *, timeout: float | None = None) -> LanguageList:
        eff_timeout = self._effective_timeout(timeout)
        return await self._run_cancellable(
            self._sync.languages,
            timeout=eff_timeout,
            _deadline=time.monotonic() + eff_timeout,
            _timeout_kwarg="timeout",
            _phase="languages",
        )

    async def me(self, *, timeout: float | None = None) -> CallerCapabilities:
        eff_timeout = self._effective_timeout(timeout)
        return await self._run_cancellable(
            self._sync.me,
            timeout=eff_timeout,
            _deadline=time.monotonic() + eff_timeout,
            _timeout_kwarg="timeout",
            _phase="me",
        )

    async def packages(
        self,
        *,
        language: str | None = None,
        manager: str | None = None,
        q: str | None = None,
        source: str | None = None,
        limit: int | None = None,
        timeout: float | None = None,
    ) -> PackageCatalog:
        eff_timeout = self._effective_timeout(timeout)
        return await self._run_cancellable(
            self._sync.packages,
            language=language,
            manager=manager,
            q=q,
            source=source,
            limit=limit,
            timeout=eff_timeout,
            _deadline=time.monotonic() + eff_timeout,
            _timeout_kwarg="timeout",
            _phase="packages",
        )

    # --- Stateless, streaming, batch & async execution ---

    async def execute(
        self,
        code: str,
        language: str = "python3",
        *,
        timeout: int | None = None,
        stdin: str | None = None,
        network: NetworkPolicy | Mapping[str, Any] | None = None,
        request_timeout: float | None = None,
        idempotency_key: str | None = None,
    ) -> ExecutionResult:
        eff_timeout = self._effective_timeout(request_timeout)
        return await self._run_cancellable(
            self._sync.execute,
            code,
            language=language,
            timeout=timeout,
            stdin=stdin,
            network=network,
            request_timeout=eff_timeout,
            idempotency_key=idempotency_key,
            _deadline=time.monotonic() + eff_timeout,
            _timeout_kwarg="request_timeout",
            _phase="execute",
        )

    async def execute_with_outcome(
        self,
        code: str,
        language: str = "python3",
        *,
        timeout: int | None = None,
        stdin: str | None = None,
        network: NetworkPolicy | Mapping[str, Any] | None = None,
        request_timeout: float | None = None,
        idempotency_key: str | None = None,
    ) -> dict[str, Any]:
        """Submit once and return a dict whose "kind" says how it ended, instead of raising.

        The kinds and fields are those of `SandboxAPI.execute_with_outcome()`.
        """
        eff_timeout = self._effective_timeout(request_timeout)
        try:
            return await self._run_cancellable(
                self._sync.execute_with_outcome,
                code,
                language=language,
                timeout=timeout,
                stdin=stdin,
                network=network,
                request_timeout=eff_timeout,
                idempotency_key=idempotency_key,
                _deadline=time.monotonic() + eff_timeout,
                _timeout_kwarg="request_timeout",
                _phase="execute",
            )
        except UnknownOutcomeError as err:
            return unknown_outcome(err)

    async def stream(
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
        idempotency_key: str | None = None,
        on_stdout: _StreamCallback | None = None,
        on_stderr: _StreamCallback | None = None,
        max_pending_callbacks: int = _DEFAULT_STREAM_MAX_PENDING,
    ) -> StreamOutcome:
        """Stream execution output via SSE, invoking sync or async callbacks with backpressure.

        API errors are returned in the outcome, not raised: check `outcome.ok`, or call
        `outcome.raise_for_error()`.

        Runs the blocking SSE reader on a dedicated daemon thread rather than occupying
        a slot in `self._executor`, so async callbacks can safely await other SDK methods
        even when `self._executor` is a single-worker pool.

        `request_timeout` governs the SSE reader and backpressure queue waits. Callers
        wanting a total wall-clock cap over slow or stalled user callbacks should wrap
        the call with `asyncio.wait_for(client.stream(...), total_timeout)`.
        `max_pending_callbacks` bounds the depth of queued chunks awaiting callback
        execution (1 to 4096, default 256).
        """
        if type(max_pending_callbacks) is not int or not 1 <= max_pending_callbacks <= 4096:
            raise InvalidRequestError("max_pending_callbacks must be an integer between 1 and 4096")
        effective_timeout = self._effective_timeout(request_timeout)
        deadline = time.monotonic() + effective_timeout

        loop = asyncio.get_running_loop()
        queue: asyncio.Queue[tuple[str, Any]] = asyncio.Queue()
        cancel = CancelToken()
        stop_callbacks = threading.Event()
        slots = threading.Semaphore(max_pending_callbacks)
        done_fut: asyncio.Future[None] = loop.create_future()

        def safe_put(item: tuple[str, Any]) -> None:
            if loop.is_closed():
                return
            try:
                loop.call_soon_threadsafe(queue.put_nowait, item)
            except RuntimeError:
                pass

        def mark_done() -> None:
            if loop.is_closed():
                return
            try:
                loop.call_soon_threadsafe(lambda: None if done_fut.done() else done_fut.set_result(None))
            except RuntimeError:
                pass

        def emit_chunk(kind: str, chunk: str) -> None:
            while not cancel.is_set() and not stop_callbacks.is_set():
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    # The reader checks `cancel` next and ends the stream with a timeout outcome.
                    stop_callbacks.set()
                    cancel.expire()
                    return
                if slots.acquire(timeout=min(0.02, remaining)):
                    if cancel.is_set() or stop_callbacks.is_set():
                        slots.release()
                        return
                    safe_put((kind, chunk))
                    return

        def worker() -> None:
            try:
                outcome = self._sync.stream(
                    code,
                    language=language,
                    timeout=timeout,
                    stdin=stdin,
                    network=network,
                    request_timeout=effective_timeout,
                    max_output_bytes=max_output_bytes,
                    max_wire_bytes=max_wire_bytes,
                    cancel=cancel,
                    idempotency_key=idempotency_key,
                    on_stdout=(lambda c: emit_chunk("stdout", c)) if on_stdout is not None else None,
                    on_stderr=(lambda c: emit_chunk("stderr", c)) if on_stderr is not None else None,
                )
                safe_put(("done", outcome))
            except BaseException as exc:
                safe_put(("exc", exc))
            finally:
                mark_done()

        op_done: asyncio.Future[None] = loop.create_future()
        self._active_ops[op_done] = asyncio.current_task()
        thread = threading.Thread(target=worker, name="sandboxapi-stream", daemon=True)
        thread_started = False
        # Normally the reader thread reports its own timeout, with the partial output. It
        # cannot do that while it is stuck in the system's DNS lookup.
        overdue = loop.call_later(
            effective_timeout + _DEFAULT_CANCEL_GRACE_SECONDS, queue.put_nowait, ("overdue", None)
        )
        try:
            thread.start()
            thread_started = True
            while True:
                kind, payload = await queue.get()
                if kind == "stdout":
                    slots.release()
                    if not stop_callbacks.is_set() and on_stdout is not None:
                        await _maybe_await(on_stdout(payload))
                elif kind == "stderr":
                    slots.release()
                    if not stop_callbacks.is_set() and on_stderr is not None:
                        await _maybe_await(on_stderr(payload))
                elif kind == "done":
                    await asyncio.shield(done_fut)
                    return payload
                elif kind == "exc":
                    await asyncio.shield(done_fut)
                    raise payload
                elif kind == "overdue":
                    cancel.expire()
                    if cancel.dispatched:
                        continue  # Past connecting, so the reader is interruptible and will report.
                    self._track_background(done_fut)
                    return StreamOutcome(
                        kind="not_dispatched",
                        stdout="",
                        stderr="",
                        error=RequestTimeoutError(
                            f"Client deadline exceeded during stream; {completion_text(False)}",
                            phase="stream",
                            dispatched=False,
                        ),
                    )
        except BaseException:
            stop_callbacks.set()
            cancel.set()
            if thread_started:
                await self._drain_bounded(done_fut)
            raise
        finally:
            overdue.cancel()
            self._active_ops.pop(op_done, None)
            if not op_done.done():
                op_done.set_result(None)

    async def batch(
        self,
        executions: Sequence[ExecutionRequest | Mapping[str, Any]],
        *,
        timeout: float | None = None,
        idempotency_key: str | None = None,
    ) -> BatchResult:
        eff_timeout = self._effective_timeout(timeout)
        return await self._run_cancellable(
            self._sync.batch,
            executions,
            timeout=eff_timeout,
            idempotency_key=idempotency_key,
            _deadline=time.monotonic() + eff_timeout,
            _timeout_kwarg="timeout",
            _phase="batch",
        )

    async def submit(
        self,
        code: str,
        language: str = "python3",
        *,
        timeout: int | None = None,
        stdin: str | None = None,
        network: NetworkPolicy | Mapping[str, Any] | None = None,
        request_timeout: float | None = None,
        idempotency_key: str | None = None,
    ) -> AsyncSubmission:
        eff_timeout = self._effective_timeout(request_timeout)
        return await self._run_cancellable(
            self._sync.submit,
            code,
            language=language,
            timeout=timeout,
            stdin=stdin,
            network=network,
            request_timeout=eff_timeout,
            idempotency_key=idempotency_key,
            _deadline=time.monotonic() + eff_timeout,
            _timeout_kwarg="request_timeout",
            _phase="submit",
        )

    async def poll(self, job_id: str, *, timeout: float | None = None) -> AsyncJob:
        eff_timeout = self._effective_timeout(timeout)
        return await self._run_cancellable(
            self._sync.poll,
            job_id,
            timeout=eff_timeout,
            _deadline=time.monotonic() + eff_timeout,
            _timeout_kwarg="timeout",
            _phase="poll",
            _known_job_id=known_identifier(job_id),
        )

    async def cancel(self, job_id: str, *, timeout: float | None = None) -> None:
        eff_timeout = self._effective_timeout(timeout)
        await self._run_cancellable(
            self._sync.cancel,
            job_id,
            timeout=eff_timeout,
            _deadline=time.monotonic() + eff_timeout,
            _timeout_kwarg="timeout",
            _phase="cancel",
            _known_job_id=known_identifier(job_id),
        )

    async def wait_for_job(
        self,
        job_id: str,
        *,
        max_polls: int | None = None,
        max_seconds: float = DEFAULT_WAIT_SECONDS,
        clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    ) -> AsyncJob:
        """Poll an existing async job without holding a worker thread while waiting.

        Uses the same budget, delays and retries as `SandboxAPI.wait_for_job()`.
        """
        clean_id = validate_identifier(job_id, "job_id")
        validate_max_polls(max_polls)
        deadline = clock() + validate_positive_budget(max_seconds)
        pacer = PollPacer(clean_id)
        failure: SandboxError | None = None

        for polls in itertools.count(1):
            now = clock()
            remaining = deadline - now
            if remaining <= 0:
                break
            attempt_budget = min(self.timeout, remaining)
            if clock is time.monotonic:
                attempt_wall_deadline = min(deadline, now + self.timeout)
                attempt_clock = None
                attempt_clock_deadline = None
            else:
                attempt_wall_deadline = time.monotonic() + attempt_budget
                attempt_clock = clock
                attempt_clock_deadline = min(deadline, now + self.timeout)
            try:
                job = await self._run_cancellable(
                    self._sync.poll,
                    clean_id,
                    timeout=attempt_budget,
                    _deadline=attempt_wall_deadline,
                    _clock=attempt_clock,
                    _clock_deadline=attempt_clock_deadline,
                    _timeout_kwarg="timeout",
                    _phase="poll",
                    _known_job_id=clean_id,
                )
                if job.is_terminal:
                    return job
                failure = None
                delay = pacer.after_job(job)
            except SandboxError as err:
                failure = err
                delay = pacer.after_error(err, deadline - clock())
            if polls == max_polls or delay >= deadline - clock():
                break
            await sleep(delay)

        raise polling_exhausted(clean_id, failure) from failure

    async def run_async(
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
        idempotency_key: str | None = None,
    ) -> AsyncJob:
        """Submit once and poll until terminal state without resubmitting.

        `max_seconds` defaults to the execution `timeout` plus 60 seconds.
        """
        validate_max_polls(max_polls)
        if max_seconds is not None:
            validate_positive_budget(max_seconds)
        submission = await self.submit(
            code,
            language=language,
            timeout=timeout,
            stdin=stdin,
            network=network,
            request_timeout=request_timeout,
            idempotency_key=idempotency_key,
        )
        return await self.wait_for_job(
            submission.job_id,
            max_polls=max_polls,
            max_seconds=default_wait_seconds(timeout) if max_seconds is None else max_seconds,
        )

    # --- Sessions (v4.3 + v4.4 additive persistent Python kernel) ---

    async def _create_session_guarded(
        self,
        language: str = "python3",
        *,
        idle_ttl: int | None = None,
        memory_limit: str | None = None,
        network: NetworkPolicy | Mapping[str, Any] | None = None,
        interpreter_mode: InterpreterMode | None = None,
        timeout: float | None = None,
        close_timeout: float = 5.0,
        idempotency_key: str | None = None,
    ) -> SessionInfo:
        validated_close_timeout = validate_positive_budget(close_timeout)
        eff_timeout = self._effective_timeout(timeout)

        def create_and_guard_late_cancel(*, cancel: CancelToken, **create_kwargs: Any) -> SessionInfo:
            created = self._sync.create_session(cancel=cancel, **create_kwargs)
            if cancel.is_set():
                try:
                    self._sync.close_session(created.id, timeout=validated_close_timeout)
                except Exception:
                    pass
                error = RequestTimeoutError if cancel.expired else SDKCancelledError
                raise error(
                    f"Session creation {'timed out' if cancel.expired else 'cancelled'} after server response; "
                    "cleanup attempted",
                    phase="session_create",
                    known_session_id=created.id,
                )
            return created

        def cleanup_orphaned_session(created: SessionInfo) -> asyncio.Task[CleanupStatus]:
            orphan = AsyncSessionHandle(
                self,
                created,
                close_timeout=validated_close_timeout,
            )
            task = asyncio.create_task(orphan.close())
            self._track_background(task)
            return task

        return await self._run_cancellable(
            create_and_guard_late_cancel,
            language=language,
            idle_ttl=idle_ttl,
            memory_limit=memory_limit,
            network=network,
            interpreter_mode=interpreter_mode,
            timeout=eff_timeout,
            idempotency_key=idempotency_key,
            _deadline=time.monotonic() + eff_timeout,
            _timeout_kwarg="timeout",
            _phase="session_create",
            _on_cancelled_result=cleanup_orphaned_session,
        )

    async def create_session(
        self,
        language: str = "python3",
        *,
        idle_ttl: int | None = None,
        memory_limit: str | None = None,
        network: NetworkPolicy | Mapping[str, Any] | None = None,
        interpreter_mode: InterpreterMode | None = None,
        timeout: float | None = None,
        idempotency_key: str | None = None,
    ) -> SessionInfo:
        return await self._create_session_guarded(
            language=language,
            idle_ttl=idle_ttl,
            memory_limit=memory_limit,
            network=network,
            interpreter_mode=interpreter_mode,
            timeout=timeout,
            close_timeout=5.0,
            idempotency_key=idempotency_key,
        )

    async def open_session(
        self,
        language: str = "python3",
        *,
        idle_ttl: int | None = None,
        memory_limit: str | None = None,
        network: NetworkPolicy | Mapping[str, Any] | None = None,
        interpreter_mode: InterpreterMode | None = None,
        on_kernel_restart: _RestartCallback | None = None,
        timeout: float | None = None,
        close_timeout: float = 5.0,
        idempotency_key: str | None = None,
    ) -> AsyncSessionHandle:
        validated_close_timeout = validate_positive_budget(close_timeout)
        info = await self._create_session_guarded(
            language=language,
            idle_ttl=idle_ttl,
            memory_limit=memory_limit,
            network=network,
            interpreter_mode=interpreter_mode,
            timeout=timeout,
            close_timeout=validated_close_timeout,
            idempotency_key=idempotency_key,
        )
        return AsyncSessionHandle(
            self,
            info,
            on_kernel_restart=on_kernel_restart,
            close_timeout=validated_close_timeout,
        )

    async def list_sessions(self, *, timeout: float | None = None) -> SessionList:
        eff_timeout = self._effective_timeout(timeout)
        return await self._run_cancellable(
            self._sync.list_sessions,
            timeout=eff_timeout,
            _deadline=time.monotonic() + eff_timeout,
            _timeout_kwarg="timeout",
            _phase="session_list",
        )

    async def get_session(self, session_id: str, *, timeout: float | None = None) -> SessionInfo:
        eff_timeout = self._effective_timeout(timeout)
        return await self._run_cancellable(
            self._sync.get_session,
            session_id,
            timeout=eff_timeout,
            _deadline=time.monotonic() + eff_timeout,
            _timeout_kwarg="timeout",
            _phase="session_get",
            _known_session_id=known_identifier(session_id),
        )

    async def session_execute(
        self,
        session_id: str,
        code: str,
        *,
        stdin: str | None = None,
        timeout: int | None = None,
        request_timeout: float | None = None,
        idempotency_key: str | None = None,
        on_kernel_restart: _RestartCallback | None = None,
    ) -> SessionResult:
        eff_timeout = self._effective_timeout(request_timeout)
        result = await self._run_cancellable(
            self._sync.session_execute,
            session_id,
            code,
            stdin=stdin,
            timeout=timeout,
            request_timeout=eff_timeout,
            idempotency_key=idempotency_key,
            _deadline=time.monotonic() + eff_timeout,
            _timeout_kwarg="request_timeout",
            _phase="session_execute",
            _known_session_id=known_identifier(session_id),
        )
        if result.kernel_restarted and on_kernel_restart is not None:
            await _maybe_await(on_kernel_restart(result))
        return result

    async def install_packages(
        self,
        session_id: str,
        manager: str,
        packages: Sequence[str],
        *,
        hashes: Mapping[str, Sequence[str]] | None = None,
        upgrade: bool = False,
        timeout: float | None = None,
        idempotency_key: str | None = None,
    ) -> InstallResult:
        eff_timeout = self._effective_timeout(timeout)
        return await self._run_cancellable(
            self._sync.install_packages,
            session_id,
            manager,
            packages,
            hashes=hashes,
            upgrade=upgrade,
            timeout=eff_timeout,
            idempotency_key=idempotency_key,
            _deadline=time.monotonic() + eff_timeout,
            _timeout_kwarg="timeout",
            _phase="install",
            _known_session_id=known_identifier(session_id),
        )

    async def close_session(self, session_id: str, *, timeout: float | None = None) -> None:
        eff_timeout = self._effective_timeout(timeout)
        await self._run_cancellable(
            self._sync.close_session,
            session_id,
            timeout=eff_timeout,
            _deadline=time.monotonic() + eff_timeout,
            _timeout_kwarg="timeout",
            _phase="session_close",
            _known_session_id=known_identifier(session_id),
        )

    # --- Session workspace files (v4.3) ---

    async def list_session_files(
        self,
        session_id: str,
        *,
        timeout: float | None = None,
    ) -> SessionFileList:
        eff_timeout = self._effective_timeout(timeout)
        return await self._run_cancellable(
            self._sync.list_session_files,
            session_id,
            timeout=eff_timeout,
            _deadline=time.monotonic() + eff_timeout,
            _timeout_kwarg="timeout",
            _phase="files_list",
            _known_session_id=known_identifier(session_id),
        )

    async def upload_session_file(
        self,
        session_id: str,
        remote_path: str,
        data: bytes | str,
        *,
        content_type: str = "application/octet-stream",
        multipart: bool = False,
        timeout: float | None = None,
    ) -> SessionFileUpload:
        eff_timeout = self._effective_timeout(timeout)
        return await self._run_cancellable(
            self._sync.upload_session_file,
            session_id,
            remote_path,
            data,
            content_type=content_type,
            multipart=multipart,
            timeout=eff_timeout,
            _deadline=time.monotonic() + eff_timeout,
            _timeout_kwarg="timeout",
            _phase="file_upload",
            _known_session_id=known_identifier(session_id),
        )

    async def download_session_file(
        self,
        session_id: str,
        remote_path: str,
        *,
        timeout: float | None = None,
    ) -> SessionFileDownload:
        eff_timeout = self._effective_timeout(timeout)
        return await self._run_cancellable(
            self._sync.download_session_file,
            session_id,
            remote_path,
            timeout=eff_timeout,
            _deadline=time.monotonic() + eff_timeout,
            _timeout_kwarg="timeout",
            _phase="file_download",
            _known_session_id=known_identifier(session_id),
        )

    async def delete_session_file(
        self,
        session_id: str,
        remote_path: str,
        *,
        timeout: float | None = None,
    ) -> None:
        eff_timeout = self._effective_timeout(timeout)
        await self._run_cancellable(
            self._sync.delete_session_file,
            session_id,
            remote_path,
            timeout=eff_timeout,
            _deadline=time.monotonic() + eff_timeout,
            _timeout_kwarg="timeout",
            _phase="file_delete",
            _known_session_id=known_identifier(session_id),
        )
