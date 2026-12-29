"""Managed session context-manager handle for SandboxAPI."""

from __future__ import annotations

import threading
from collections.abc import Callable, Mapping, Sequence
from typing import TYPE_CHECKING, Any

from .models import (
    CleanupStatus,
    InstallResult,
    SessionFileDownload,
    SessionFileList,
    SessionFileUpload,
    SessionInfo,
    SessionResult,
)
from .validation import validate_positive_budget

if TYPE_CHECKING:
    from .client import SandboxAPI


class SessionHandle:
    """Context-managed session handle that sends one best-effort DELETE on exit.

    `cleanup_status` holds the outcome of the last close(). After "unconfirmed" the
    session may still be open: call close() again to retry.
    """

    def __init__(
        self,
        client: SandboxAPI,
        info: SessionInfo,
        *,
        on_kernel_restart: Callable[[SessionResult], None] | None = None,
        close_timeout: float = 5.0,
    ) -> None:
        self._client = client
        self.info = info
        self.id = info.id
        self._on_kernel_restart = on_kernel_restart
        self._close_timeout = validate_positive_budget(close_timeout)
        self._close_lock = threading.Lock()
        self.cleanup_status: CleanupStatus | None = None

    def __enter__(self) -> SessionHandle:
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        # Attempt one cleanup call and never mask an exception from the with-block.
        self.close()

    def execute(
        self,
        code: str,
        *,
        stdin: str | None = None,
        timeout: int | None = None,
        request_timeout: float | None = None,
        cancel: threading.Event | None = None,
        idempotency_key: str | None = None,
        on_kernel_restart: Callable[[SessionResult], None] | None = None,
    ) -> SessionResult:
        result = self._client.session_execute(
            self.id,
            code,
            stdin=stdin,
            timeout=timeout,
            request_timeout=request_timeout,
            cancel=cancel,
            idempotency_key=idempotency_key,
            on_kernel_restart=on_kernel_restart or self._on_kernel_restart,
        )
        return result

    def status(
        self,
        *,
        timeout: float | None = None,
        cancel: threading.Event | None = None,
    ) -> SessionInfo:
        info = self._client.get_session(self.id, timeout=timeout, cancel=cancel)
        self.info = info
        return info

    def install(
        self,
        manager: str,
        packages: Sequence[str],
        *,
        hashes: Mapping[str, Sequence[str]] | None = None,
        upgrade: bool = False,
        timeout: float | None = None,
        cancel: threading.Event | None = None,
        idempotency_key: str | None = None,
    ) -> InstallResult:
        return self._client.install_packages(
            self.id,
            manager,
            packages,
            hashes=hashes,
            upgrade=upgrade,
            timeout=timeout,
            cancel=cancel,
            idempotency_key=idempotency_key,
        )

    def list_files(
        self,
        *,
        timeout: float | None = None,
        cancel: threading.Event | None = None,
    ) -> SessionFileList:
        return self._client.list_session_files(self.id, timeout=timeout, cancel=cancel)

    def upload_file(
        self,
        remote_path: str,
        data: bytes | str,
        *,
        content_type: str = "application/octet-stream",
        multipart: bool = False,
        timeout: float | None = None,
        cancel: threading.Event | None = None,
    ) -> SessionFileUpload:
        return self._client.upload_session_file(
            self.id,
            remote_path,
            data,
            content_type=content_type,
            multipart=multipart,
            timeout=timeout,
            cancel=cancel,
        )

    def download_file(
        self,
        remote_path: str,
        *,
        timeout: float | None = None,
        cancel: threading.Event | None = None,
    ) -> SessionFileDownload:
        return self._client.download_session_file(
            self.id,
            remote_path,
            timeout=timeout,
            cancel=cancel,
        )

    def delete_file(
        self,
        remote_path: str,
        *,
        timeout: float | None = None,
        cancel: threading.Event | None = None,
    ) -> None:
        self._client.delete_session_file(
            self.id,
            remote_path,
            timeout=timeout,
            cancel=cancel,
        )

    def close(self) -> CleanupStatus:
        """Send one unmetered DELETE /v1/sessions/{id} unless the session is known to be gone."""
        with self._close_lock:
            if self.cleanup_status in (None, "unconfirmed"):
                self.cleanup_status = self._client._best_effort_close(self.id, self._close_timeout)
            return self.cleanup_status
