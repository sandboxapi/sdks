# Changelog

All notable changes to `@sandboxapi/sdk` will be documented in this file.

## 0.1.0-dev.0 (unreleased)

- Zero-dependency TypeScript/JavaScript SDK for SandboxAPI `/v1` REST (`MIN_API_VERSION = "4.3.0"`), as ESM and CommonJS for Node 20 and later and for edge runtimes. The types also compile without the DOM library.
- Covers every endpoint: `health`, `languages`, `me`, `packages`, `execute`, `stream`, `batch`, async `submit`/`poll`/`waitForJob`/`runAsync`/`cancel`, sessions (`createSession`, `openSession`, `withSession`, `listSessions`, `getSession`, `sessionExecute`, `installPackages`, `closeSession`) and session files (`listSessionFiles`, `uploadSessionFile` raw and multipart, `downloadSessionFile`, `deleteSessionFile`).
- v4.4 persistent Python sessions: opt-in `interpreter_mode: 'persistent'`, `UnsupportedFeatureError` with cleanup when an older server ignores it, and `kernel_restarted` reporting with an optional `onKernelRestart` callback.
- A timed-out `execute()` throws `ExecutionTimeoutError` with code `EXECUTION_TIMEOUT` and the partial output in `result`. A batch item that the server has no result for has an empty `id`.
- `stream()` returns an outcome with `ok` and `throwIfError()`. Its callbacks may be async.
- Every error extends `SandboxError` and has `dispatched`, which is `false` only when the request was certainly not sent. `InvalidRequestError` reports a local mistake, `APIError` an error answer from the server, and `UnknownOutcomeError` everything that may have run. Errors and metadata carry `requestId` and `accountRequestId`. An error answer whose body stalls or breaks off is still an `APIError` with its status and headers.
- `executeWithOutcome()` and `stream()` report a request that was not sent as `'not_dispatched'`, and one that may have run as `'completion_unknown'` or `'stream_completion_unknown'`.
- The `timeoutMs` of a call replaces the client's for that call, shorter or longer.
- `waitForJob()` and `runAsync()` are limited by time and not by a number of polls. They survive short failures, wait out a rate limit when there is time, and always name the job in an error.
- Credentials come from `SANDBOXAPI_DIRECT_KEY`, `SANDBOXAPI_KEY`, `SANDBOXAPI_API_KEY` or `SANDBOXAPI_RAPIDAPI_KEY`. The prefix of `SANDBOXAPI_API_KEY` shows whether it is a Direct or a RapidAPI key. A Direct key wins unless `auth: 'rapidapi'` is passed, and different keys for the same channel are refused.
- Statuses, modes and fields of newer servers are passed through instead of refused.
- Results use the API's snake_case field names. Client options, methods, metadata and errors are camelCase.
- Safety: Direct and RapidAPI credentials stay with their own origin, redirects are refused, billable requests are never repeated, deadlines and `AbortSignal` cover the whole response, invalid UTF-8 and duplicate JSON keys are rejected, and every response has a size limit.
