# Changelog

All notable changes to the `sandboxapi-sdk` Python SDK (`import sandboxapi`) will be documented in this file.

## 0.1.0.dev0 (unreleased)

- Initial zero-dependency synchronous (`SandboxAPI`, `SessionHandle`) and `asyncio` (`AsyncSandboxAPI`, `AsyncSessionHandle`) Python SDK targeting SandboxAPI `/v1` REST (`MIN_API_VERSION = "4.3.0"`, with forward-compatible v4.4 persistent Python session support).
- Full endpoint parity: `health`, `languages`, `me`, `packages`, `execute`, `stream`, `batch`, async `submit`/`poll`/`wait_for_job`/`run_async`/`cancel`, sessions (`create_session`, `open_session` context manager, `list_sessions`, `get_session`, `session_execute`, `install_packages`, `close_session`), and bounded session workspace file CRUD (`list_session_files`, `upload_session_file` raw + multipart, `download_session_file`, `delete_session_file`).
- v4.4 session contract support: opt-in `interpreter_mode="persistent"` with client-side fail-closed validation, silent-v4.3 downgrade detection (`UnsupportedFeatureError` + best-effort cleanup), and `kernel_restarted` reporting with optional `on_kernel_restart` callback.
- Hardened transport: strict Direct and RapidAPI channel and origin isolation, no redirects, no automatic replay of billable requests, one elapsed deadline from connecting to the last byte, `threading.Event` cancellation, strict UTF-8/JSON parsing, and 13 MiB single / 40 MiB batch / 64 KiB error / 5 MiB file budgets.
- Credentials from `SANDBOXAPI_DIRECT_KEY`, `SANDBOXAPI_KEY`, `SANDBOXAPI_API_KEY` or `SANDBOXAPI_RAPIDAPI_KEY`. The prefix of `SANDBOXAPI_API_KEY` shows whether it is a Direct or a RapidAPI key. A Direct key wins unless `auth="rapidapi"` is passed, and different keys for the same channel are an error.
- Errors: `InvalidRequestError` for local input, typed `APIError` subclasses for definite answers, and `UnknownOutcomeError` when there is no usable answer. `dispatched` says whether the request can have been sent. `request_id`, `account_request_id`, `known_job_id` and `known_session_id` are on every error when known, and `status` when response headers arrived. An error answer whose body stalls or breaks off is still an `APIError` with its status and headers.
- `execute_with_outcome()` and `stream()` report a request that was not sent as `not_dispatched`, and one that may have run as `completion_unknown` or `stream_completion_unknown`.
- `timeout` and `request_timeout` on a call replace the client's `timeout` for that call, shorter or longer.
- `ExecutionTimeoutError.result` keeps the partial output of a run that hit its time limit.
- `batch()` keeps all results when the server has no result for an item. That item has an empty `id`.
- `stream()` reports every outcome without raising; `StreamOutcome.ok` and `raise_for_error()` tell them apart. Default budgets are 48 MiB on the wire and 4 MiB of output per stream.
- `wait_for_job()` and `run_async()` are limited by time, with delays from 1 to 5 seconds. Temporary failures of a status poll are retried and a rate limit is waited out. Every error after the submission carries `known_job_id`.
- A session handle only remembers a confirmed close: calling `close()` after an unconfirmed attempt sends the DELETE again.
- Statuses and modes added by a later server are passed through as strings.
