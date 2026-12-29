/** Official zero-dependency TypeScript/JavaScript client for SandboxAPI (/v1 REST). */

import {
  APIError,
  CancelledError,
  ExecutionTimeoutError,
  InvalidRequestError,
  ResponseError,
  UnknownOutcomeError,
  UnsupportedFeatureError,
} from './errors.js';
import { SessionHandle, tryCloseSession, type ManagedSessionHandle } from './sessions.js';
import { streamExecute } from './streaming.js';
import {
  DEFAULT_USER_AGENT,
  FetchTransport,
  encodeMultipartFile,
  readBoundedBytes,
} from './transport.js';
import type {
  AsyncJob,
  AsyncSubmission,
  AuthChannel,
  BatchResult,
  CallerCapabilities,
  CleanupStatus,
  ClientOptions,
  CreateSessionRequest,
  ExecutionOutcome,
  ExecutionRequest,
  ExecutionResult,
  HealthStatus,
  InstallRequest,
  InstallResult,
  LanguageList,
  OpenSessionOptions,
  PackageCatalog,
  PackagesQuery,
  RequestOptions,
  ResponseMeta,
  SessionExecuteRequest,
  SessionFileDownload,
  SessionFileList,
  SessionFileUpload,
  SessionInfo,
  SessionList,
  SessionResult,
  StreamOptions,
  StreamOutcome,
  UploadFileOptions,
  WaitOptions,
} from './types.js';
import {
  MAX_BATCH_RESPONSE_BYTES,
  MAX_JSON_RESPONSE_BYTES,
  MAX_SESSION_FILE_BYTES,
  cleanSessionFilePath,
  encodeSessionFilePath,
  parseAsyncJob,
  parseAsyncSubmission,
  parseBatchResult,
  parseCallerCapabilities,
  parseExecutionResult,
  parseHealthStatus,
  parseInstallResult,
  parseLanguageList,
  parsePackageCatalog,
  parseResponseMeta,
  parseSessionFileList,
  parseSessionFileUpload,
  parseSessionInfo,
  parseSessionList,
  parseSessionResult,
  parseStrictJSON,
  resolveAuthAndKey,
  serializeExecutionRequest,
  serializeNetworkPolicy,
  serializeSessionExecuteRequest,
  validateBaseURL,
  validateIdentifier,
  validateInterpreterMode,
  validatePositiveBudget,
} from './validation.js';
import { MIN_API_VERSION } from './version.js';

export { MIN_API_VERSION };

const encoder = new TextEncoder();

const MAX_POLL_FAILURES_IN_A_ROW = 5;

function validateMaxPolls(maxPolls: number | undefined): number {
  if (maxPolls === undefined) return Infinity;
  if (!Number.isSafeInteger(maxPolls) || maxPolls < 1 || maxPolls > 1000) {
    throw new InvalidRequestError('maxPolls must be an integer between 1 and 1000');
  }
  return maxPolls;
}

/** A failed status request that says nothing about the job itself. */
function isTransientPollFailure(err: unknown): err is APIError | UnknownOutcomeError {
  if (err instanceof APIError) return [500, 502, 503, 504].includes(err.status);
  return err instanceof UnknownOutcomeError && !(err instanceof ResponseError) && !(err instanceof CancelledError);
}

function pickRequestOptions(
  options: RequestOptions = {},
  allowIdempotencyKey = true
): RequestOptions {
  return {
    signal: options.signal,
    timeoutMs: options.timeoutMs,
    ...(allowIdempotencyKey && options.idempotencyKey !== undefined
      ? { idempotencyKey: options.idempotencyKey }
      : {}),
  };
}

export class SandboxAPI {
  readonly channel: AuthChannel;
  readonly baseURL: string;
  readonly timeoutMs: number;
  readonly maxResponseBytes: number;
  readonly maxBatchResponseBytes: number;
  lastMeta: ResponseMeta | null = null;

  readonly #transport: FetchTransport;

  constructor(options: ClientOptions = {}) {
    const { auth, apiKey } = resolveAuthAndKey(options);
    const baseURL = validateBaseURL(options.baseURL, auth, options.allowCustomOrigin ?? false);
    const timeoutMs = validatePositiveBudget(options.timeoutMs ?? 170_000);
    const maxResponseBytes = options.maxResponseBytes ?? MAX_JSON_RESPONSE_BYTES;
    const maxBatchResponseBytes = options.maxBatchResponseBytes ?? MAX_BATCH_RESPONSE_BYTES;
    if (!Number.isSafeInteger(maxBatchResponseBytes) || maxBatchResponseBytes < 1 || maxBatchResponseBytes > 64 * 1024 * 1024) {
      throw new InvalidRequestError('maxBatchResponseBytes must be an integer between 1 byte and 64 MiB');
    }
    this.channel = auth;
    this.baseURL = baseURL;
    this.timeoutMs = timeoutMs;
    this.maxResponseBytes = maxResponseBytes;
    this.maxBatchResponseBytes = maxBatchResponseBytes;
    this.#transport = new FetchTransport({
      auth,
      apiKey,
      baseURL,
      timeoutMs,
      maxResponseBytes,
      userAgent: options.userAgent ?? DEFAULT_USER_AGENT,
      fetcher: options.fetch ?? fetch,
    });
  }

  #recordMeta(meta: ResponseMeta): ResponseMeta {
    this.lastMeta = meta;
    return meta;
  }

  async #requestJSON<T>(
    method: string,
    endpoint: string,
    body: unknown,
    callerOptions: RequestOptions,
    internal: {
      phase: string;
      knownJobId?: string;
      knownSessionId?: string;
      maxResponseBytes?: number;
      allowIdempotencyKey?: boolean;
    },
    parse: (value: unknown, meta: ResponseMeta) => T
  ): Promise<T> {
    const safeOpts = pickRequestOptions(callerOptions, internal.allowIdempotencyKey ?? method === 'POST');
    try {
      return await this.#transport.requestJSON(
        method,
        endpoint,
        body,
        {
          ...safeOpts,
          phase: internal.phase,
          knownJobId: internal.knownJobId,
          knownSessionId: internal.knownSessionId,
          maxResponseBytes: internal.maxResponseBytes,
        },
        (value, meta) => parse(value, this.#recordMeta(meta))
      );
    } catch (err) {
      if (err instanceof APIError && err.meta) {
        this.#recordMeta(err.meta);
      }
      throw err;
    }
  }

  // --- Discovery & health ---

  async health(options: RequestOptions = {}): Promise<HealthStatus> {
    return this.#requestJSON('GET', '/v1/health', undefined, options, { phase: 'health' }, parseHealthStatus);
  }

  async languages(options: RequestOptions = {}): Promise<LanguageList> {
    return this.#requestJSON('GET', '/v1/languages', undefined, options, { phase: 'languages' }, parseLanguageList);
  }

  async me(options: RequestOptions = {}): Promise<CallerCapabilities> {
    return this.#requestJSON('GET', '/v1/me', undefined, options, { phase: 'me' }, parseCallerCapabilities);
  }

  async packages(query: PackagesQuery = {}, options: RequestOptions = {}): Promise<PackageCatalog> {
    const params = new URLSearchParams();
    if (query.language) params.set('language', query.language);
    if (query.manager) params.set('manager', query.manager);
    if (query.q) params.set('q', query.q);
    if (query.source) {
      if (!['all', 'preinstalled', 'curated'].includes(query.source)) {
        throw new InvalidRequestError("source must be 'all', 'preinstalled', or 'curated'");
      }
      params.set('source', query.source);
    }
    if (query.limit !== undefined) {
      if (!Number.isSafeInteger(query.limit) || query.limit < 1 || query.limit > 500) {
        throw new InvalidRequestError('limit must be an integer between 1 and 500');
      }
      params.set('limit', String(query.limit));
    }
    const qs = params.toString();
    const endpoint = qs ? `/v1/packages?${qs}` : '/v1/packages';
    return this.#requestJSON('GET', endpoint, undefined, options, { phase: 'packages' }, parsePackageCatalog);
  }

  // --- Stateless, streaming, batch & async execution ---

  async execute(request: ExecutionRequest, options: RequestOptions = {}): Promise<ExecutionResult> {
    const body = serializeExecutionRequest(request);
    return this.#requestJSON('POST', '/v1/execute', body, options, { phase: 'execute' }, (value, meta) =>
      parseExecutionResult(value, meta)
    );
  }

  async executeWithOutcome(
    request: ExecutionRequest,
    options: RequestOptions = {}
  ): Promise<ExecutionOutcome> {
    try {
      const result = await this.execute(request, options);
      return { kind: 'program_result', succeeded: result.ok, result };
    } catch (err) {
      if (err instanceof APIError) {
        return {
          kind: 'api_error',
          http_status: err.status,
          code: err.code,
          ...(err.requestId ? { request_id: err.requestId } : {}),
          ...(err.accountRequestId ? { account_request_id: err.accountRequestId } : {}),
          ...(err.reason ? { reason: err.reason } : {}),
          ...(err.field ? { field: err.field } : {}),
          ...(err instanceof ExecutionTimeoutError && err.result ? { result: err.result } : {}),
          error: err,
        };
      }
      if (err instanceof UnknownOutcomeError) {
        return { kind: err.dispatched ? 'completion_unknown' : 'not_dispatched', error: err };
      }
      throw err;
    }
  }

  async stream(request: ExecutionRequest, options: StreamOptions = {}): Promise<StreamOutcome> {
    const body = serializeExecutionRequest(request);
    const outcome = await streamExecute(this.#transport, body, options);
    if (outcome.meta) {
      this.#recordMeta(outcome.meta);
    }
    return outcome;
  }

  async batch(executions: ExecutionRequest[], options: RequestOptions = {}): Promise<BatchResult> {
    if (!Array.isArray(executions) || executions.length === 0) {
      throw new InvalidRequestError('executions must contain at least one item');
    }
    const items = executions.map((item) => {
      const { idempotencyKey, idempotency_key } = item as { idempotencyKey?: unknown; idempotency_key?: unknown };
      if (idempotencyKey !== undefined || idempotency_key !== undefined) {
        throw new InvalidRequestError('A batch item cannot have its own idempotency key; pass idempotencyKey in the batch options');
      }
      return serializeExecutionRequest(item);
    });
    return this.#requestJSON(
      'POST',
      '/v1/execute/batch',
      { executions: items },
      options,
      {
        phase: 'batch',
        maxResponseBytes: this.maxBatchResponseBytes,
      },
      (value, meta) => parseBatchResult(value, items.length, meta)
    );
  }

  async submit(request: ExecutionRequest, options: RequestOptions = {}): Promise<AsyncSubmission> {
    const body = serializeExecutionRequest(request);
    return this.#requestJSON('POST', '/v1/execute?async=true', body, options, { phase: 'submit' }, (value, meta) =>
      parseAsyncSubmission(value, meta, this.baseURL)
    );
  }

  async poll(jobId: string, options: RequestOptions = {}): Promise<AsyncJob> {
    const cleanId = validateIdentifier(jobId, 'jobId');
    return this.#requestJSON(
      'GET',
      `/v1/executions/${cleanId}`,
      undefined,
      options,
      { phase: 'poll', knownJobId: cleanId, allowIdempotencyKey: false },
      (value, meta) => parseAsyncJob(value, cleanId, meta)
    );
  }

  async cancel(jobId: string, options: RequestOptions = {}): Promise<void> {
    const cleanId = validateIdentifier(jobId, 'jobId');
    await this.#requestJSON(
      'DELETE',
      `/v1/executions/${cleanId}`,
      undefined,
      options,
      { phase: 'cancel', knownJobId: cleanId, allowIdempotencyKey: false },
      () => undefined
    );
  }

  /**
   * Poll a job until it finishes or `maxSeconds` (60 by default) has passed.
   *
   * The delay between polls grows from 1 to 5 seconds and is never shorter than the server's
   * Retry-After. A lost connection or HTTP 500, 502, 503 or 504 is retried, at most 5 times in a
   * row. HTTP 429 is waited out if the server's Retry-After fits in the time left. Other errors are
   * thrown. Every error carries `knownJobId`.
   */
  async waitForJob(jobId: string, options: WaitOptions = {}): Promise<AsyncJob> {
    const cleanId = validateIdentifier(jobId, 'jobId');
    const maxPolls = validateMaxPolls(options.maxPolls);
    const maxMs = validatePositiveBudget((options.maxSeconds ?? 60) * 1000);
    const deadline = performance.now() + maxMs;
    const ctx = { phase: 'poll', knownJobId: cleanId };
    let backoffMs = 1000;
    let failures = 0;
    let lastError: unknown;

    for (let polls = 1; ; polls += 1) {
      if (options.signal?.aborted) {
        throw new CancelledError('Cancelled while waiting for job', ctx);
      }
      const remaining = deadline - performance.now();
      if (remaining <= 0) break;

      let retryAfter: number | null = null;
      let rateLimit: APIError | undefined;
      try {
        // Strip idempotencyKey: polls are GET requests and must never replay submit's Idempotency-Key.
        const job = await this.poll(cleanId, {
          signal: options.signal,
          timeoutMs: Math.min(options.timeoutMs ?? this.timeoutMs, remaining),
        });
        if (job.is_terminal) return job;
        retryAfter = job.meta.retryAfter;
        failures = 0;
        lastError = undefined;
      } catch (err) {
        lastError = err;
        if (err instanceof APIError) retryAfter = err.retryAfter;
        if (err instanceof APIError && err.status === 429 && retryAfter !== null) {
          rateLimit = err;
          failures = 0;
        } else if (!isTransientPollFailure(err)) {
          throw err;
        } else if (++failures > MAX_POLL_FAILURES_IN_A_ROW) {
          if (err.dispatched) throw err;
          // Only the last poll was not sent. The job itself was, so do not report `dispatched: false`.
          throw new UnknownOutcomeError('Async job status could not be read; the job may still run', { ...ctx, cause: err });
        }
      }

      const delayMs = Math.max((retryAfter ?? 0) * 1000, backoffMs);
      backoffMs = Math.min(backoffMs * 1.5, 5000);
      if (rateLimit && delayMs >= deadline - performance.now()) throw rateLimit;
      // Polls can be billed, so do not send one that would come after the deadline.
      if (polls === maxPolls || delayMs >= deadline - performance.now()) break;

      await new Promise<void>((resolve) => {
        const finish = (): void => {
          clearTimeout(timer);
          options.signal?.removeEventListener('abort', finish);
          resolve();
        };
        const timer = setTimeout(finish, delayMs);
        options.signal?.addEventListener('abort', finish, { once: true });
      });
    }

    throw new UnknownOutcomeError('Async job polling budget exhausted before terminal state', { ...ctx, cause: lastError });
  }

  /**
   * Submit once, then wait as `waitForJob()` does. `maxSeconds` defaults to the requested timeout
   * plus 60, because a job can wait for a slot first. After a submission, errors carry `knownJobId`:
   * use it with `waitForJob()` or `poll()` instead of submitting again.
   */
  async runAsync(request: ExecutionRequest, options: WaitOptions = {}): Promise<AsyncJob> {
    validateMaxPolls(options.maxPolls);
    const maxSeconds = options.maxSeconds ?? Math.min((request.timeout ?? 0) + 60, 3600);
    validatePositiveBudget(maxSeconds * 1000);
    const sub = await this.submit(request, pickRequestOptions(options, true));
    return this.waitForJob(sub.job_id, {
      signal: options.signal,
      timeoutMs: options.timeoutMs,
      maxPolls: options.maxPolls,
      maxSeconds,
    });
  }

  // --- Sessions (v4.3 + v4.4 additive persistent Python kernel) ---

  async createSession(
    request: CreateSessionRequest = {},
    options: RequestOptions = {}
  ): Promise<SessionInfo> {
    const language = request.language ?? 'python3';
    const validatedMode = validateInterpreterMode(
      request.interpreter_mode,
      language,
      request.network
    );
    const body: Record<string, unknown> = { language };
    if (request.idle_ttl !== undefined) body.idle_ttl = request.idle_ttl;
    if (request.memory_limit !== undefined) body.memory_limit = request.memory_limit;
    if (request.network !== undefined) body.network = serializeNetworkPolicy(request.network);
    // Omit interpreter_mode unless explicitly requested so default calls work identically on v4.3 and v4.4.
    if (validatedMode !== undefined) body.interpreter_mode = validatedMode;

    const info = await this.#requestJSON('POST', '/v1/sessions', body, options, { phase: 'session_create' }, (value, meta) =>
      parseSessionInfo(value, meta, 'session_create')
    );
    if (validatedMode === 'persistent' && info.interpreter_mode !== 'persistent') {
      const cleanup = await tryCloseSession(this, info.id, 5000);
      throw new UnsupportedFeatureError(
        'Server did not confirm interpreter_mode="persistent" (requires SandboxAPI 4.4.0+)',
        { feature: 'interpreter_mode:persistent', sessionId: info.id, cleanup }
      );
    }
    return info;
  }

  async openSession(options: OpenSessionOptions = {}): Promise<ManagedSessionHandle> {
    const { onKernelRestart, closeTimeoutMs, signal, timeoutMs, idempotencyKey, ...createReq } = options;
    const validatedCloseMs = validatePositiveBudget(closeTimeoutMs ?? 5000);
    const info = await this.createSession(createReq, { signal, timeoutMs, idempotencyKey });
    return new SessionHandle(this, info, {
      onKernelRestart,
      closeTimeoutMs: validatedCloseMs,
    }) as ManagedSessionHandle;
  }

  async withSession<T>(
    options: OpenSessionOptions,
    fn: (session: SessionHandle) => Promise<T>
  ): Promise<{ result: T; cleanup: CleanupStatus }> {
    const handle = await this.openSession(options);
    try {
      const result = await fn(handle);
      const cleanup = await handle.close();
      return { result, cleanup };
    } catch (err) {
      await handle.close();
      throw err;
    }
  }

  async listSessions(options: RequestOptions = {}): Promise<SessionList> {
    return this.#requestJSON('GET', '/v1/sessions', undefined, options, { phase: 'session_list' }, parseSessionList);
  }

  async getSession(sessionId: string, options: RequestOptions = {}): Promise<SessionInfo> {
    const cleanId = validateIdentifier(sessionId, 'sessionId');
    return this.#requestJSON(
      'GET',
      `/v1/sessions/${cleanId}`,
      undefined,
      options,
      { phase: 'session_get', knownSessionId: cleanId },
      (value, meta) => {
        const info = parseSessionInfo(value, meta, 'session_get', true);
        if (info.id !== cleanId) {
          throw new ResponseError('Mismatched session id in status response', {
            phase: 'session_get',
            knownSessionId: cleanId,
          });
        }
        return info;
      }
    );
  }

  async sessionExecute(
    sessionId: string,
    request: SessionExecuteRequest,
    options: RequestOptions & { onKernelRestart?: (result: SessionResult) => unknown } = {}
  ): Promise<SessionResult> {
    const cleanId = validateIdentifier(sessionId, 'sessionId');
    const { onKernelRestart, ...reqOpts } = options;
    const body = serializeSessionExecuteRequest(request);
    const result = await this.#requestJSON(
      'POST',
      `/v1/sessions/${cleanId}/execute`,
      body,
      reqOpts,
      {
        phase: 'session_execute',
        knownSessionId: cleanId,
      },
      (value, meta) => parseSessionResult(value, cleanId, meta)
    );
    if (result.kernel_restarted && onKernelRestart) {
      await onKernelRestart(result);
    }
    return result;
  }

  async installPackages(
    sessionId: string,
    request: InstallRequest,
    options: RequestOptions = {}
  ): Promise<InstallResult> {
    const cleanId = validateIdentifier(sessionId, 'sessionId');
    if (!Array.isArray(request.packages) || request.packages.length === 0) {
      throw new InvalidRequestError('packages must contain at least one package specification');
    }
    // SandboxAPI enforces direct-install (no unchecked transitive closure) server-side.
    const body: Record<string, unknown> = {
      manager: request.manager,
      packages: [...request.packages],
      options: { upgrade: Boolean(request.upgrade), no_deps: true },
    };
    if (request.hashes !== undefined) {
      body.hashes = request.hashes;
    }
    return this.#requestJSON(
      'POST',
      `/v1/sessions/${cleanId}/install`,
      body,
      options,
      {
        phase: 'install',
        knownSessionId: cleanId,
      },
      (value, meta) => parseInstallResult(value, cleanId, request.manager, meta)
    );
  }

  async closeSession(sessionId: string, options: RequestOptions = {}): Promise<void> {
    const cleanId = validateIdentifier(sessionId, 'sessionId');
    await this.#requestJSON(
      'DELETE',
      `/v1/sessions/${cleanId}`,
      undefined,
      options,
      { phase: 'session_close', knownSessionId: cleanId, allowIdempotencyKey: false },
      () => undefined
    );
  }

  // --- Session workspace files (v4.3) ---

  async listSessionFiles(
    sessionId: string,
    options: RequestOptions = {}
  ): Promise<SessionFileList> {
    const cleanId = validateIdentifier(sessionId, 'sessionId');
    return this.#requestJSON(
      'GET',
      `/v1/sessions/${cleanId}/files`,
      undefined,
      options,
      {
        phase: 'files_list',
        knownSessionId: cleanId,
      },
      (value, meta) => parseSessionFileList(value, cleanId, meta)
    );
  }

  async uploadSessionFile(
    sessionId: string,
    remotePath: string,
    data: Uint8Array | string,
    options: UploadFileOptions = {}
  ): Promise<SessionFileUpload> {
    const cleanId = validateIdentifier(sessionId, 'sessionId');
    const cleanPath = cleanSessionFilePath(remotePath);
    const bytes = typeof data === 'string' ? encoder.encode(data) : data;
    if (bytes.byteLength > MAX_SESSION_FILE_BYTES) {
      throw new InvalidRequestError(`File exceeds ${MAX_SESSION_FILE_BYTES}-byte upload limit`);
    }
    const baseCt = options.contentType || 'application/octet-stream';
    const filename = cleanPath.split('/').pop() ?? 'upload.bin';
    let wireBody: Uint8Array;
    let wireCt: string;
    if (options.multipart) {
      const encoded = encodeMultipartFile(filename, bytes, baseCt);
      wireBody = encoded.body;
      wireCt = encoded.contentType;
    } else {
      if (/[\x00-\x1f\x7f]/.test(baseCt)) {
        throw new InvalidRequestError('Content-Type contains disallowed control characters');
      }
      wireBody = bytes;
      wireCt = baseCt;
    }
    const endpoint = `/v1/sessions/${cleanId}/files/${encodeSessionFilePath(cleanPath)}`;
    try {
      return await this.#transport.withResponse(
        'PUT',
        endpoint,
        { body: wireBody, contentType: wireCt, accept: 'application/json' },
        {
          ...pickRequestOptions(options, false),
          phase: 'file_upload',
          knownSessionId: cleanId,
        },
        async (response, signal, makeAbortError) => {
          const meta = this.#recordMeta(parseResponseMeta(response.headers));
          const raw = await readBoundedBytes(response, this.maxResponseBytes, signal, makeAbortError, {
            phase: 'file_upload',
            knownSessionId: cleanId,
          });
          const parsed = parseStrictJSON(raw, 'file_upload');
          return parseSessionFileUpload(parsed, cleanId, meta);
        }
      );
    } catch (err) {
      if (err instanceof APIError && err.meta) {
        this.#recordMeta(err.meta);
      }
      throw err;
    }
  }

  async downloadSessionFile(
    sessionId: string,
    remotePath: string,
    options: RequestOptions = {}
  ): Promise<SessionFileDownload> {
    const cleanId = validateIdentifier(sessionId, 'sessionId');
    const cleanPath = cleanSessionFilePath(remotePath);
    const endpoint = `/v1/sessions/${cleanId}/files/${encodeSessionFilePath(cleanPath)}`;
    try {
      return await this.#transport.withResponse(
        'GET',
        endpoint,
        { accept: '*/*' },
        {
          ...pickRequestOptions(options, false),
          phase: 'file_download',
          knownSessionId: cleanId,
        },
        async (response, signal, makeAbortError) => {
          const meta = this.#recordMeta(parseResponseMeta(response.headers));
          const bytes = await readBoundedBytes(
            response,
            MAX_SESSION_FILE_BYTES,
            signal,
            makeAbortError,
            { phase: 'file_download', knownSessionId: cleanId }
          );
          const contentType = response.headers.get('content-type') ?? 'application/octet-stream';
          const contentDisposition = response.headers.get('content-disposition');
          const nosniff =
            (response.headers.get('x-content-type-options') ?? '').trim().toLowerCase() === 'nosniff';
          return {
            path: cleanPath,
            data: bytes,
            size_bytes: bytes.byteLength,
            content_type: contentType,
            content_disposition: contentDisposition,
            nosniff,
            meta,
          };
        }
      );
    } catch (err) {
      if (err instanceof APIError && err.meta) {
        this.#recordMeta(err.meta);
      }
      throw err;
    }
  }

  async deleteSessionFile(
    sessionId: string,
    remotePath: string,
    options: RequestOptions = {}
  ): Promise<void> {
    const cleanId = validateIdentifier(sessionId, 'sessionId');
    const cleanPath = cleanSessionFilePath(remotePath);
    const endpoint = `/v1/sessions/${cleanId}/files/${encodeSessionFilePath(cleanPath)}`;
    await this.#requestJSON(
      'DELETE',
      endpoint,
      undefined,
      options,
      { phase: 'file_delete', knownSessionId: cleanId, allowIdempotencyKey: false },
      () => undefined
    );
  }
}
