# `sandboxapi-sdk` (Python SDK)

Zero-dependency synchronous and `asyncio` Python SDK for [SandboxAPI](https://sandboxapi.dev) (`/v1` REST). API documentation: <https://sandboxapi.dev/docs/>.

> **Status (`0.1.0.dev0`):** A development version, only for testing. The first stable version is not yet published. The distribution name is `sandboxapi-sdk`; import it as `sandboxapi`.

## Server Compatibility

| SDK Version | SandboxAPI Server | Notes |
|---|---|---|
| `0.1.0.dev0` | `>= 4.3.0` (`MIN_API_VERSION = "4.3.0"`) | Full support for `/v1/execute`, streaming, batch, async jobs, `/v1/me`, `/v1/packages`, sessions, curated installs, and session workspace file CRUD. |
| `0.1.0.dev0` | `>= 4.4.0` | Adds opt-in `interpreter_mode="persistent"` on networkless `python3` sessions and `kernel_restarted` reporting. Explicitly requesting `"persistent"` against a `4.3.x` server fails fast with `UnsupportedFeatureError` and cleans up the created session. |

Values that a later server may add, such as a new status or `interpreter_mode`, reach you as the raw string. An unknown status is never `ok`, and an unknown job status is not final.

## Install

```bash
pip install sandboxapi-sdk
```

## Free key, help and security

Sign in at <https://sandboxapi.dev/login/> with Google, GitHub or email, and create an API key in the dashboard. You do not need to enter payment details. Put it in the quickstart below in place of the example key. Or set it as `SANDBOXAPI_DIRECT_KEY` and leave the example key out of the code, because a key in the code comes first.

The free plan has 1,000 runs per month, up to 30 seconds per run, one trial session at a time and no outbound network. All limits and paid plans: <https://sandboxapi.dev/pricing/>.

- **Help:** email `hello@sandboxapi.dev` with the SDK version and the request ID from the error.
- **Security problem:** report it privately to `security@sandboxapi.dev`. See <https://sandboxapi.dev/security/>.
- **Keep secrets out of public posts:** never put an API key, or code or data that is not public, in an issue, forum or chat. Revoke a leaked key in the dashboard.
- **Early version:** before 1.0, a minor release (0.1 to 0.2) can change names and behavior. Pin the version you use.

## Quickstart

```python
from sandboxapi import SandboxAPI

client = SandboxAPI(api_key="sbx_your_direct_key")

result = client.execute("print(sum(range(1, 101)))")
if result.ok:
    print(result.stdout)  # 5050
print(result.meta.quota.remaining)

# Streaming returns a refused request as an outcome instead of raising, so check it.
# Only a bad argument still raises InvalidRequestError.
outcome = client.stream("print('hello')", on_stdout=lambda text: print(text, end=""))
outcome.raise_for_error()  # raises for a rejected request (401, 429) or a broken stream
if not outcome.ok:
    print("The program failed with exit code", outcome.result.exit_code)
```

Without `api_key` or `direct_key`, the client reads the environment:

| Variable | Key |
|---|---|
| `SANDBOXAPI_DIRECT_KEY` or `SANDBOXAPI_KEY` | Direct API key |
| `SANDBOXAPI_API_KEY` | Direct key if it starts with `sbx_`, otherwise RapidAPI key |
| `SANDBOXAPI_RAPIDAPI_KEY` | RapidAPI key |

- Without `auth`, the client uses the Direct key if one is set, and otherwise the RapidAPI key. A RapidAPI key next to a Direct key is not a conflict.
- `auth="direct"` uses the Direct key. Only if there is none, it uses `SANDBOXAPI_API_KEY` whatever its prefix.
- `auth="rapidapi"` uses the RapidAPI key.
- Two variables with different keys for the channel that is used raise an error. An empty variable counts as unset.

### Errors and timeouts

```python
from sandboxapi import APIError, ExecutionTimeoutError, UnknownOutcomeError

try:
    result = client.execute("while True: print('working')", timeout=5)
except ExecutionTimeoutError as err:
    # The run hit its time limit. The output up to that point is not lost.
    if err.result is not None:
        print(err.result.stdout[:100])
except APIError as err:
    print("Rejected:", err.status, err.code, err.message)
except UnknownOutcomeError as err:
    if err.dispatched:
        print("The request may have run. Do not resend it blindly:", err)
    else:
        print("The request was not sent, so it is safe to try again:", err)
```

- `InvalidRequestError` (also a `ValueError`) means a bad argument or setting. Nothing was sent.
- `APIError` is a definite answer from the API. Subclasses such as `RateLimitError` and `NotFoundError` name the common cases.
- `UnknownOutcomeError` means there was no usable answer. Its `dispatched` attribute is `False` only when the request was certainly not sent, for example after a failed DNS lookup, connection or TLS check. HTTP 502, 504 and 52x from a gateway on anything but a GET also raise it, with the code in `status`.
- `execute_with_outcome()` returns a dict instead of raising, except `InvalidRequestError`, which it still raises. Its `kind` is `program_result`, `api_error`, `completion_unknown` (the request may have run) or `not_dispatched` (it was not sent). A stream outcome uses `not_dispatched` in the same way.
- Every error has `request_id` (the `X-Request-ID` to quote to support), `account_request_id`, `known_job_id` and `known_session_id` when they are known.

### Batches

`batch()` returns one result per item. An empty `id` means that the server has no result for that item. Usually it never started, for example because the batch ran out of time. With status `error` it may still have run, because the server can lose the result of a finished run. Do not repeat such an item blindly.

```python
batch = client.batch([
    {"language": "python3", "code": "print(1)"},
    {"language": "javascript", "code": "console.log(2)"},
])
without_result = [item for item in batch.results if not item.id]
```

### Async jobs

```python
job = client.run_async("import time; time.sleep(20); print('done')", timeout=30)
if job.result is not None:
    print(job.result.stdout)
```

`run_async()` waits for the execution `timeout` plus 60 seconds. `wait_for_job(job_id)` waits 60 seconds. Pass `max_seconds` to change that. The delay between polls grows from 1 to 5 seconds, because each poll is a billed request on RapidAPI. Lost connections and HTTP 500, 502, 503 and 504 are retried up to 5 times in a row. HTTP 429 is waited out if the server's `Retry-After` fits in the time left. Every error after the submission has `known_job_id`: continue with `wait_for_job()` instead of submitting again.

### Sessions, workspace files, and v4.4 persistent Python kernel

```python
# v4.3+ filesystem session with automatic cleanup
with client.open_session("python3") as s:
    s.upload_file("orders.csv", b"id,amount\n1,42\n", content_type="text/csv")
    run = s.execute("import pandas as pd; print(pd.read_csv('/home/sandbox/orders.csv')['amount'].sum())")
    print(run.stdout)
if s.cleanup_status == "unconfirmed":
    s.close()  # The session may still be open; this sends the DELETE again.

# v4.4+ opt-in persistent Python kernel (networkless python3 only)
with client.open_session("python3", interpreter_mode="persistent") as s:
    s.execute("counter = 41")
    turn = s.execute("counter += 1; print(counter)")
    if turn.kernel_restarted:
        print("Kernel restarted after prior timeout/crash; in-memory state was reset.")
```

A session has no network access unless you ask for it. On a paid plan, open it with `network=NetworkPolicy(enabled=True, allowed_domains=("api.example.com",))` and import `NetworkPolicy` from `sandboxapi`.

### Async (`asyncio`) client

```python
import asyncio
from sandboxapi import AsyncSandboxAPI

async def main() -> None:
    async with AsyncSandboxAPI(api_key="sbx_your_direct_key") as client:
        res = await client.execute("print(2 + 2)")
        print(res.stdout)

        async with await client.open_session("python3", interpreter_mode="persistent") as s:
            await s.execute("x = 10")
            turn = await s.execute("print(x * 4)")
            print(turn.stdout)  # 40

asyncio.run(main())
```

## Safety Guarantees

- **Strict channel isolation:** Direct (`Authorization: Bearer` -> `https://api.sandboxapi.dev`) and RapidAPI (`X-RapidAPI-Key` + `X-RapidAPI-Host` -> `https://sandboxapi.p.rapidapi.com`) credentials never cross origins (`sbx_*` keys are rejected on `auth="rapidapi"`). Non-default HTTPS origins (staging/proxies) require explicit `allow_custom_origin=True`, while loopback HTTP (`localhost`/`127.0.0.1`/`::1`) works for local tests. Redirects are disabled.
- **Zero-dependency synchronous transport:** Uses Python's stdlib `urllib` (one connection per request, no connection pooling) so it installs anywhere on Python `>= 3.10` with zero transitive dependencies. Proxy environment variables such as `HTTPS_PROXY` are ignored unless you pass `use_env_proxy=True`.
- **No automatic replay of billable work:** The SDK never resends a request, apart from the status polls while waiting for an async job. Non-zero program exits return normally (`result.ok is False`).
- **Idempotency keys (Direct API):** `execute()`, `stream()`, `batch()`, `submit()`, `create_session()`, `session_execute()` and `install_packages()` accept `idempotency_key`. The server refuses a key that it has already accepted with `ConflictError` (`ALREADY_CREATED`). A batch takes one key for the whole call, not per item.
- **Bounded payloads and deadlines:** One deadline covers connecting, TLS, headers and body. It is 170 seconds by default. Change it with `timeout` on the client. For one call, pass `request_timeout` to methods whose `timeout` limits the code itself, and `timeout` to the others. That value replaces the client's, shorter or longer, up to 3600 seconds. Only the system's DNS lookup cannot be interrupted. Request (2 MiB), JSON response (13 MiB), batch response (40 MiB), error (64 KiB) and file (5 MiB) limits are enforced locally. A stream may use 48 MiB on the wire and 4 MiB of decoded output per stream; change that with `max_wire_bytes` and `max_output_bytes`.
