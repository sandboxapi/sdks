"""Golden contract tests against v4.3 and v4.4 responses of the server."""

from __future__ import annotations

import dataclasses
import json
import os
from pathlib import Path
import re
import unittest

import sandboxapi
from sandboxapi import (
    RateLimitError,
    ValidationError,
)
from sandboxapi.errors import make_api_error
from sandboxapi.validation import (
    parse_async_job,
    parse_async_submission,
    parse_batch_result,
    parse_caller_capabilities,
    parse_execution_result,
    parse_install_result,
    parse_language_list,
    parse_package_catalog,
    parse_response_meta,
    parse_session_file_list,
    parse_session_file_upload,
    parse_session_info,
    parse_session_list,
    parse_session_result,
)

SDK_ROOT = Path(__file__).resolve().parents[1]


def contracts_root() -> Path:
    override = os.environ.get("SANDBOXAPI_CONTRACTS_DIR")
    candidates = [Path(override)] if override else []
    candidates += [SDK_ROOT.parent / "contracts", SDK_ROOT / "contracts"]
    for candidate in candidates:
        if candidate.is_dir():
            return candidate
    raise FileNotFoundError("Set SANDBOXAPI_CONTRACTS_DIR to the directory with the contract fixtures")


def load_fixture(version: str, name: str) -> dict:
    return json.loads((contracts_root() / version / name).read_text(encoding="utf-8"))


class GoldenContractFixtureTests(unittest.TestCase):
    def test_v43_go_exported_fixtures_parse_cleanly(self) -> None:
        exec_res = parse_execution_result(load_fixture("v4.3", "execute_result.json"))
        self.assertTrue(exec_res.ok)
        self.assertEqual(exec_res.id, "exec_fixture_001")
        self.assertIsNotNone(exec_res.install_hint)
        assert exec_res.install_hint is not None
        self.assertEqual(exec_res.install_hint.package, "pandas")
        self.assertEqual(exec_res.install_hint.api_request.packages, ("pandas",))

        batch = parse_batch_result(load_fixture("v4.3", "batch_result.json"), 2)
        self.assertEqual((batch.total, batch.completed, batch.failed), (2, 1, 1))
        self.assertTrue(batch.results[0].ok)
        self.assertFalse(batch.results[1].ok)
        self.assertTrue(batch.results[1].truncated)

        langs = parse_language_list(load_fixture("v4.3", "languages.json"))
        self.assertEqual(langs.languages[0].id, "python3")
        self.assertIn("py", langs.languages[0].aliases)

        sub = parse_async_submission(load_fixture("v4.3", "async_enqueue.json"))
        self.assertEqual(sub.job_id, "job_fixture_001")

        job_ok = parse_async_job(load_fixture("v4.3", "async_job_succeeded.json"), "job_fixture_001")
        self.assertTrue(job_ok.is_terminal)
        self.assertIsNotNone(job_ok.result)
        self.assertEqual(job_ok.request_id, "req_fixture_001")

        job_fail = parse_async_job(load_fixture("v4.3", "async_job_failed.json"), "job_fixture_002")
        self.assertTrue(job_fail.is_terminal)
        self.assertEqual(job_fail.error_code, "SERVICE_UNAVAILABLE")

        sess = parse_session_info(load_fixture("v4.3", "session_create.json"))
        self.assertIsNone(sess.interpreter_mode)
        self.assertEqual(sess.effective_interpreter_mode, "fresh")

        sess_status = parse_session_info(load_fixture("v4.3", "session_status.json"), require_status=True)
        self.assertEqual(sess_status.status, "active")
        self.assertEqual(sess_status.remaining_ttl_seconds, 298)

        sess_list = parse_session_list(load_fixture("v4.3", "session_list.json"))
        self.assertEqual(sess_list.total, 1)

        sess_exec = parse_session_result(load_fixture("v4.3", "session_execute.json"), "sess_fixture_001")
        self.assertTrue(sess_exec.ok)
        self.assertFalse(sess_exec.kernel_restarted)

        upload = parse_session_file_upload(load_fixture("v4.3", "session_file_upload.json"), "sess_fixture_001")
        self.assertEqual(upload.path, "data/orders.csv")
        self.assertEqual(upload.total_bytes, 128)

        flist = parse_session_file_list(load_fixture("v4.3", "session_file_list.json"), "sess_fixture_001")
        self.assertEqual(flist.total, 1)
        self.assertEqual(flist.files[0].path, "data/orders.csv")

        install = parse_install_result(load_fixture("v4.3", "session_install.json"), "sess_fixture_001", "pip")
        self.assertEqual(install.status, "partial")
        self.assertEqual(install.installed[0].name, "factory-boy")
        self.assertEqual(install.skipped[0].suggested_name, "pandas")
        # Every documented field, and no field that the server never sends.
        fields = {f.name for f in dataclasses.fields(install)} - {"meta"}
        self.assertEqual(fields, set(load_fixture("v4.3", "session_install.json")))

        catalog = parse_package_catalog(load_fixture("v4.3", "packages_catalog.json"))
        self.assertEqual(catalog.packages[0].name, "pandas")
        self.assertTrue(catalog.coverage.preinstalled_manifest)

        me = parse_caller_capabilities(load_fixture("v4.3", "me_direct_pro.json"))
        self.assertEqual((me.billing_channel, me.tier), ("direct", "pro"))
        self.assertTrue(me.quota.known)
        self.assertEqual(me.quota.remaining, 9950)
        self.assertTrue(me.limits.session_files_enabled)
        self.assertTrue(me.limits.network_allowed_domains_enabled)

        err_val = load_fixture("v4.3", "error_validation.json")["error"]
        val_exc = make_api_error(
            400,
            err_val["code"],
            message=err_val["message"],
            reason=err_val.get("reason"),
            field=err_val.get("field"),
        )
        self.assertIsInstance(val_exc, ValidationError)
        self.assertEqual((val_exc.reason, val_exc.field), ("unsupported_language", "language"))

        err_rl = load_fixture("v4.3", "error_retryable.json")["error"]
        meta = parse_response_meta(
            {"X-Quota-Limit": "500", "X-Quota-Remaining": "0", "X-Quota-Reset": "1798761600"},
            body_retry_after=err_rl.get("retry_after"),
        )
        rl_exc = make_api_error(
            429,
            err_rl["code"],
            message=err_rl["message"],
            reason=err_rl.get("reason"),
            retry_after=meta.retry_after,
            retry_after_raw=meta.retry_after_raw,
            meta=meta,
        )
        self.assertIsInstance(rl_exc, RateLimitError)
        self.assertEqual(rl_exc.retry_after, 7.0)
        self.assertEqual(rl_exc.quota.remaining, 0)
        self.assertEqual(rl_exc.quota.reset_at, 1798761600)

    def test_v44_additive_session_fixtures_parse_cleanly(self) -> None:
        created = parse_session_info(load_fixture("v4.4", "session_create_persistent.json"))
        self.assertEqual(created.interpreter_mode, "persistent")
        self.assertEqual(created.effective_interpreter_mode, "persistent")

        status = parse_session_info(load_fixture("v4.4", "session_status_persistent.json"), require_status=True)
        self.assertEqual(status.interpreter_mode, "persistent")

        exec_res = parse_session_result(
            load_fixture("v4.4", "session_execute_restarted.json"),
            "sess_v44_persistent_001",
        )
        self.assertTrue(exec_res.ok)
        self.assertTrue(exec_res.kernel_restarted)

        sess_list = parse_session_list(load_fixture("v4.4", "session_list_persistent.json"))
        self.assertEqual(sess_list.total, 1)
        self.assertEqual(sess_list.sessions[0].interpreter_mode, "persistent")
        self.assertEqual(sess_list.sessions[0].status, "active")

        normal_res = parse_session_result(
            load_fixture("v4.4", "session_execute_persistent_normal.json"),
            "sess_v44_persistent_001",
        )
        self.assertTrue(normal_res.ok)
        self.assertFalse(normal_res.kernel_restarted)

    def test_batch_item_without_a_result(self) -> None:
        batch = parse_batch_result(load_fixture("v4.4", "batch_result_item_not_executed.json"), 2)
        complete, unknown = batch.results
        self.assertTrue(complete.ok)
        self.assertEqual((unknown.id, unknown.status, unknown.exit_code), ("", "error", -1))
        self.assertEqual(unknown.created_at, "0001-01-01T00:00:00Z")
        self.assertFalse(unknown.ok)

    def test_truncated_multibyte_output(self) -> None:
        res = parse_execution_result(load_fixture("v4.4", "execute_result_truncated_multibyte.json"))
        self.assertTrue(res.truncated)
        self.assertEqual(res.stdout, "\u65e5\u672c\ufffd\ufffd")

    def test_values_and_fields_from_a_later_server(self) -> None:
        run = parse_execution_result(load_fixture("v4.4", "forward_compat_execute_result.json"))
        self.assertEqual((run.status, run.exit_code, run.ok), ("future_status", 0, False))

        job = parse_async_job(load_fixture("v4.4", "forward_compat_async_job.json"), "job_future_001")
        self.assertEqual((job.status, job.is_terminal, job.result), ("future_status", False, None))

        info = parse_session_info(load_fixture("v4.4", "forward_compat_session_status.json"), require_status=True)
        self.assertEqual((info.status, info.interpreter_mode), ("future_status", "future_mode"))
        self.assertEqual(info.effective_interpreter_mode, "future_mode")

        install = load_fixture("v4.3", "session_install.json")
        install |= {"status": "future_status", "future_field": 1}
        self.assertEqual(parse_install_result(install, "sess_fixture_001", "pip").status, "future_status")


class PackageMetadataTests(unittest.TestCase):
    def test_version_matches_manifest(self) -> None:
        manifest = (SDK_ROOT / "pyproject.toml").read_text(encoding="utf-8")
        match = re.search(r'^version = "([^"]+)"$', manifest, re.MULTILINE)
        self.assertIsNotNone(match)
        self.assertEqual(sandboxapi.__version__, match.group(1) if match else None)


if __name__ == "__main__":
    unittest.main()
