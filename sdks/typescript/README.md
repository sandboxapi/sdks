# `@sandboxapi/sdk` (TypeScript / JavaScript SDK)

Zero-dependency TypeScript/JavaScript SDK for [SandboxAPI](https://sandboxapi.dev) (`/v1` REST), built on standard `fetch`, `AbortSignal`, and Web Streams (Node `>= 20` and edge runtimes; dual ESM + CJS).

> **Status (`0.1.0-dev.0`):** A development version, only for testing. The first stable version is not yet published. `npm ci && npm pack` in the SDK's own directory builds a package for local use.

## Server Compatibility

| SDK Version | SandboxAPI Server | Notes |
|---|---|---|
| `0.1.0-dev.0` | `>= 4.3.0` (`MIN_API_VERSION = "4.3.0"`) | Full support for `/v1/execute`, streaming, batch, async jobs, `/v1/me`, `/v1/packages`, sessions, curated installs, and session workspace file CRUD. |
| `0.1.0-dev.0` | `>= 4.4.0` | Adds opt-in `interpreter_mode: 'persistent'` on networkless `python3` sessions and `kernel_restarted` reporting. Explicitly requesting `'persistent'` against a `4.3.x` server fails fast with `UnsupportedFeatureError` and cleans up the created session. |

## Install

```bash
npm install @sandboxapi/sdk
```

## Free key, help and security

Sign in at <https://sandboxapi.dev/login/> with Google, GitHub or email, and create an API key in the dashboard. You do not need to enter payment details. Put it in the quickstart below in place of the example key. Or set it as `SANDBOXAPI_DIRECT_KEY` and leave the example key out of the code, because a key in the code comes first.

The free plan has 1,000 runs per month, up to 30 seconds per run, one trial session at a time and no outbound network. All limits and paid plans: <https://sandboxapi.dev/pricing/>.

- **Help:** email `hello@sandboxapi.dev` with the SDK version and the request ID from the error.
- **Security problem:** report it privately to `security@sandboxapi.dev`. See <https://sandboxapi.dev/security/>.
- **Keep secrets out of public posts:** never put an API key, or code or data that is not public, in an issue, forum or chat. Revoke a leaked key in the dashboard.
- **Early version:** before 1.0, a minor release (0.1 to 0.2) can change names and behavior. Pin the version you use.

## Quickstart

```ts
import { SandboxAPI } from '@sandboxapi/sdk';

const client = new SandboxAPI({ directKey: 'sbx_your_direct_key' }); // or set SANDBOXAPI_DIRECT_KEY and leave this out

const run = await client.execute({
  language: 'python3',
  code: 'print(sum(range(1, 101)))',
});
if (run.ok) {
  console.log(run.stdout); // 5050
}
console.log(run.meta.quota.remaining);

// Streaming returns a refused request as an outcome instead of throwing, so check it: the output is then empty too.
const outcome = await client.stream(
  { language: 'python3', code: 'for i in range(3): print(i)' },
  { onStdout: (chunk) => process.stdout.write(chunk) }
);
outcome.throwIfError(); // the request was refused, or the stream ended without a result
if (!outcome.ok) {
  console.error(outcome.result?.status, outcome.stderr); // the program itself failed or timed out
}
```

The examples are ES modules: save them as `.mjs`, or set `"type": "module"` in your `package.json`.

`stream()` still throws `InvalidRequestError` for an invalid option. `onStdout`, `onStderr` and `onKernelRestart` may be async: a returned promise is awaited, and an error in a callback is thrown to you.

### Credentials

Pass `directKey`, or `apiKey` for either kind of key. Without them the client reads the environment:

| Variable | Key |
|---|---|
| `SANDBOXAPI_DIRECT_KEY` or `SANDBOXAPI_KEY` | Direct API key |
| `SANDBOXAPI_API_KEY` | Direct key if it starts with `sbx_`, otherwise RapidAPI key |
| `SANDBOXAPI_RAPIDAPI_KEY` | RapidAPI key |

- Without `auth`, the client uses the Direct key if one is set, and otherwise the RapidAPI key. A RapidAPI key next to a Direct key is not a conflict.
- `auth: 'direct'` uses the Direct key. Only if there is none, it uses `SANDBOXAPI_API_KEY` whatever its prefix.
- `auth: 'rapidapi'` uses the RapidAPI key.
- Two variables with different keys for the channel that is used throw an error. An empty variable counts as unset.

Runtimes without `process.env` can pass their own variables as `env`.

### Errors and timeouts

```ts
import { APIError, ExecutionTimeoutError, UnknownOutcomeError } from '@sandboxapi/sdk';

try {
  await client.execute({
    language: 'python3',
    code: 'import time\nprint("step 1", flush=True)\ntime.sleep(60)',
    timeout: 5,
  });
} catch (err) {
  if (err instanceof ExecutionTimeoutError && err.result) {
    console.log(err.result.stdout); // what the program printed before the limit
  } else if (err instanceof APIError) {
    console.error(err.status, err.code, err.requestId); // the server answered with an error
  } else if (err instanceof UnknownOutcomeError && !err.dispatched) {
    console.error(err.message); // never sent (DNS, connection, certificate): safe to try again
  } else {
    throw err; // it may have run and may be billed: do not repeat it blindly
  }
}
```

| Error | Meaning |
|---|---|
| `InvalidRequestError` | An option or argument was refused locally. Nothing was sent. |
| `APIError` and its subclasses | The server or the gateway answered with an error. Redirects are never followed and end up here too. |
| `UnknownOutcomeError` and its subclasses | No usable answer. `dispatched` is `false` only when the request was certainly not sent. A gateway's 502, 504 or 52x on a write is also reported here, with its `status`. |

All of them extend `SandboxError` and have `dispatched`. Errors from the server carry `requestId` (`X-Request-ID`), which support needs, and `accountRequestId` (`X-Account-Request-ID`) for metered Direct calls. `executeWithOutcome()` returns the same information as a value instead of throwing, except `InvalidRequestError`, which it still throws. Its `kind` is `'program_result'`, `'api_error'`, `'completion_unknown'` (the request may have run) or `'not_dispatched'` (it was not sent). A stream outcome uses `'not_dispatched'` in the same way.

### Batches

```ts
const batch = await client.batch([
  { language: 'python3', code: 'print(1)' },
  { language: 'javascript', code: 'console.log(2)' },
]);
const withoutResult = batch.results.filter((item) => item.id === '');
```

An empty `id` means that the server has no result for that item. Usually it never started, for example because the batch ran out of time. With status `'error'` it may still have run, because the server can lose the result of a finished run. Do not repeat such an item blindly.

### Async jobs

```ts
const job = await client.runAsync({ language: 'python3', code: 'print("done")', timeout: 30 });
console.log(job.status, job.result?.stdout);
```

`runAsync()` submits once and waits for the requested timeout plus 60 seconds; `waitForJob()` waits 60 seconds. Set `maxSeconds` to change that, and `maxPolls` to limit the number of status requests, which RapidAPI bills. Polls are 1 to 5 seconds apart, or further when the server asks for it. HTTP 429 is waited out if the server's `Retry-After` fits in the time left. Every error after the submission has `knownJobId`: pass it to `waitForJob()` instead of submitting again.

### Sessions, workspace files, and v4.4 persistent Python kernel

```ts
// Managed cleanup via withSession() (portable across all Node >= 20 and edge runtimes;
// `await using session = await client.openSession(...)` also works on Node 24 or later,
// or when TypeScript 5.2 or later compiles it to a `target` older than `esnext`.
// TypeScript also needs `esnext.disposable` in `lib`, unless `@types/node` is installed.)
const { result, cleanup } = await client.withSession(
  { language: 'python3' },
  async (session) => {
    await session.uploadFile('orders.csv', 'id,amount\n1,42\n', { contentType: 'text/csv' });
    return session.execute("import pandas as pd; print(pd.read_csv('/home/sandbox/orders.csv')['amount'].sum())");
  }
);
console.log(result.stdout); // 42
if (cleanup === 'unconfirmed') {
  // The session may stay open until its idle timeout. The free plan refuses a second one until then.
  throw new Error('Could not confirm that the first session is closed');
}

// v4.4+ opt-in persistent Python kernel (networkless python3 only)
const persistent = await client.openSession({
  language: 'python3',
  interpreter_mode: 'persistent',
});
try {
  await persistent.execute('counter = 41');
  const turn = await persistent.execute('counter += 1; print(counter)');
  if (turn.kernel_restarted) {
    console.warn('Kernel restarted after timeout/crash; in-memory state was reset.');
  }
} finally {
  await persistent.close();
}
```

`close()` returns `'closed'`, `'already_expired'` or `'unconfirmed'`. After `'unconfirmed'` you can call it again.

A session has no network access unless you ask for it. On a paid plan, open it with `network: { enabled: true, allowed_domains: ['api.example.com'] }`.

### Names and newer servers

Requests and results use the snake_case field names of the HTTP API. Everything that belongs to the SDK itself is camelCase: client options, methods, `meta` and errors.

Statuses and modes that this version does not know are passed through as strings. An unknown job status counts as not finished, and an unknown execution status as not `ok`.

## Limits

| Option | Default |
|---|---|
| `timeoutMs` (client) | 170 seconds per request, from connecting to the last byte |
| `maxResponseBytes` (client) | 13 MiB per JSON response |
| `maxBatchResponseBytes` (client) | 40 MiB per batch |
| `maxOutputBytes` (`stream()`) | 4 MiB of decoded text each for stdout and stderr |
| `maxWireBytes` (`stream()`) | 48 MiB, including event framing |

The `timeoutMs` of a call replaces the client's for that call, shorter or longer, up to one hour.

A stream that exceeds a byte limit ends as `'stream_incomplete'` with the output so far.

## Safety Guarantees

- **Strict channel isolation:** Direct (`Authorization: Bearer` -> `https://api.sandboxapi.dev`) and RapidAPI (`X-RapidAPI-Key` + `X-RapidAPI-Host` -> `https://sandboxapi.p.rapidapi.com`) credentials never cross origins (`sbx_*` keys are rejected on `auth: 'rapidapi'`). Non-default HTTPS origins require explicit `allowCustomOrigin: true`, while loopback HTTP (`localhost`/`127.0.0.1`/`::1`) works for local tests. API keys and transport state live in ECMAScript private fields (`#apiKey`, `#transport`) so ordinary serialization never exposes credentials.
- **No hidden replays:** The SDK never repeats a request that can run code or be billed as an execution. Only status requests for a job you wait for are repeated.
- **No redirects:** Redirects are refused, so a credential never leaves its origin.

Documentation: https://sandboxapi.dev/docs/
