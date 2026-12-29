/** Zero-dependency hardened fetch transport for SandboxAPI (Node >= 20 and edge-safe). */

import {
  APIError,
  CancelledError,
  InvalidRequestError,
  RequestTimeoutError,
  ResponseError,
  UnknownOutcomeError,
  addResponseContext,
  makeAPIError,
} from './errors.js';
import type { AuthChannel, ExecutionResult, RequestOptions, ResponseMeta } from './types.js';
import {
  MAX_ERROR_RESPONSE_BYTES,
  MAX_JSON_RESPONSE_BYTES,
  MAX_REQUEST_BODY_BYTES,
  RAPIDAPI_HOST_HEADER,
  isRecord,
  isString,
  parseExecutionResult,
  parseResponseMeta,
  parseStrictJSON,
  sanitizeErrorCode,
  sanitizeServerText,
  validateEndpoint,
  validateIdempotencyKey,
  validatePositiveBudget,
} from './validation.js';
import { VERSION } from './version.js';

export const DEFAULT_USER_AGENT = `SandboxAPI-TypeScript/${VERSION}`;

/** Internal wrapper so that what a caller's callback throws is never taken for an error of the request. */
export class UserCallbackError extends Error {
  readonly original: unknown;
  constructor(original: unknown) {
    super('User callback threw');
    this.original = original;
  }
}

/** Run a caller's callback, wait for the promise it may return, and mark what it throws. */
export async function runUserCallback<T>(callback: (value: T) => unknown, value: T): Promise<void> {
  try {
    await callback(value);
  } catch (err) {
    throw new UserCallbackError(err);
  }
}

// OpenSSL verification codes as Node reports them; the TLS handshake fails before HTTP starts.
const CERTIFICATE_CODE_RE = /^(CERT_|UNABLE_TO_|DEPTH_ZERO_|SELF_SIGNED_|ERR_TLS_CERT_|HOSTNAME_MISMATCH$)/;

/**
 * Why a failed fetch certainly sent nothing, or null when that is not certain. Reads the error
 * chain of Node's fetch; runtimes that do not say why a fetch failed always give null.
 */
function notSentReason(err: unknown, depth = 0): string | null {
  if (!isRecord(err) || depth > 4) return null;
  const code = sanitizeErrorCode(err.code);
  if (err.syscall === 'getaddrinfo') return `DNS lookup failed (${code})`;
  if (err.syscall === 'connect' || code === 'UND_ERR_CONNECT_TIMEOUT') return `connection failed (${code})`;
  if (CERTIFICATE_CODE_RE.test(code)) return `TLS certificate rejected (${code})`;
  if (code === 'UND_ERR_PRX_TLS' || (isString(err.message) && /^Proxy response \(\d+\) !== 200/.test(err.message))) {
    return 'proxy connection failed';
  }
  // One host with several addresses fails with one error per connection attempt.
  if (Array.isArray(err.errors) && err.errors.length > 0) {
    const reasons = err.errors.map((item) => notSentReason(item, depth + 1));
    return reasons.every(isString) ? reasons[0]! : null;
  }
  return notSentReason(err.cause, depth + 1);
}

/** The first system or library error code in the chain, such as ECONNRESET. */
function failureCode(err: unknown, depth = 0): string | null {
  if (!isRecord(err) || depth > 4) return null;
  return isString(err.code) && sanitizeErrorCode(err.code) === err.code
    ? err.code
    : failureCode(err.cause, depth + 1);
}

/** Statuses a gateway sends on its own, whether or not the request had already reached the server. */
function isGatewayStatus(status: number): boolean {
  return status === 502 || status === 504 || (status >= 520 && status <= 599);
}

const encoder = new TextEncoder();

export interface TransportConfig {
  auth: AuthChannel;
  apiKey: string;
  baseURL: string;
  timeoutMs: number;
  maxResponseBytes: number;
  userAgent: string;
  fetcher: typeof fetch;
}

export interface RequestContext extends RequestOptions {
  phase?: string;
  knownJobId?: string;
  knownSessionId?: string;
  maxResponseBytes?: number;
}

export function interrupted<T>(
  promise: Promise<T>,
  signal: AbortSignal,
  makeAbortError: () => UnknownOutcomeError,
  onLate?: (value: T) => void
): Promise<T> {
  return new Promise<T>((resolve, reject) => {
    let settled = false;
    const onAbort = (): void => {
      if (settled) return;
      settled = true;
      reject(makeAbortError());
    };
    signal.addEventListener('abort', onAbort, { once: true });
    promise.then(
      (value) => {
        signal.removeEventListener('abort', onAbort);
        if (settled) {
          onLate?.(value);
        } else {
          settled = true;
          resolve(value);
        }
      },
      (err) => {
        signal.removeEventListener('abort', onAbort);
        if (!settled) {
          settled = true;
          reject(err);
        }
      }
    );
    if (signal.aborted) onAbort();
  });
}

export async function readBoundedBytes(
  response: Response,
  limit: number,
  signal: AbortSignal,
  makeAbortError: () => UnknownOutcomeError,
  ctx: { phase: string; knownJobId?: string; knownSessionId?: string }
): Promise<Uint8Array> {
  if (!Number.isSafeInteger(limit) || limit < 1 || limit > 64 * 1024 * 1024) {
    throw new InvalidRequestError('Response byte limit must be an integer between 1 byte and 64 MiB');
  }
  if (!response.body) return new Uint8Array();
  const reader = response.body.getReader();
  const chunks: Uint8Array[] = [];
  let used = 0;
  try {
    while (true) {
      const { value, done } = await interrupted(reader.read(), signal, makeAbortError);
      if (done) break;
      used += value.byteLength;
      if (used > limit) {
        throw new ResponseError(`Response exceeds client byte budget (${limit} bytes)`, ctx);
      }
      chunks.push(value);
    }
  } finally {
    void reader.cancel().catch(() => {});
    reader.releaseLock();
  }
  // Detect truncated responses when uncompressed Content-Length disagrees.
  const clRaw = response.headers.get('content-length')?.trim();
  const ce = response.headers.get('content-encoding')?.trim();
  if (clRaw && /^\d+$/.test(clRaw) && !ce && Number(clRaw) !== used) {
    throw new ResponseError('Truncated HTTP response body; completion unknown', ctx);
  }
  const out = new Uint8Array(used);
  let offset = 0;
  for (const chunk of chunks) {
    out.set(chunk, offset);
    offset += chunk.byteLength;
  }
  return out;
}

export function encodeMultipartFile(
  filename: string,
  data: Uint8Array,
  contentType = 'application/octet-stream'
): { body: Uint8Array; contentType: string } {
  const safeName = filename.replace(/[\\"\r\n]/g, '_') || 'upload.bin';
  if (/[\x00-\x1f\x7f]/.test(contentType)) {
    throw new InvalidRequestError('Content-Type contains disallowed control characters');
  }
  let boundary = '';
  const bytes = new Uint8Array(16);
  for (;;) {
    crypto.getRandomValues(bytes);
    boundary = 'sandboxapi-' + Array.from(bytes, (b) => b.toString(16).padStart(2, '0')).join('');
    const needle = encoder.encode(boundary);
    if (!containsSubarray(data, needle)) break;
  }
  const head = encoder.encode(
    `--${boundary}\r\n` +
      `Content-Disposition: form-data; name="file"; filename="${safeName}"\r\n` +
      `Content-Type: ${contentType}\r\n\r\n`
  );
  const tail = encoder.encode(`\r\n--${boundary}--\r\n`);
  const body = new Uint8Array(head.byteLength + data.byteLength + tail.byteLength);
  body.set(head, 0);
  body.set(data, head.byteLength);
  body.set(tail, head.byteLength + data.byteLength);
  return { body, contentType: `multipart/form-data; boundary=${boundary}` };
}

function containsSubarray(haystack: Uint8Array, needle: Uint8Array): boolean {
  if (needle.byteLength === 0 || needle.byteLength > haystack.byteLength) return false;
  outer: for (let i = 0; i <= haystack.byteLength - needle.byteLength; i += 1) {
    for (let j = 0; j < needle.byteLength; j += 1) {
      if (haystack[i + j] !== needle[j]) continue outer;
    }
    return true;
  }
  return false;
}

export class FetchTransport {
  readonly auth: AuthChannel;
  readonly baseURL: string;
  readonly timeoutMs: number;
  readonly maxResponseBytes: number;
  readonly #apiKey: string;
  readonly #userAgent: string;
  readonly #fetcher: typeof fetch;

  constructor(config: TransportConfig) {
    this.auth = config.auth;
    this.#apiKey = config.apiKey;
    this.baseURL = config.baseURL;
    this.timeoutMs = validatePositiveBudget(config.timeoutMs);
    if (!Number.isSafeInteger(config.maxResponseBytes) || config.maxResponseBytes < 1 || config.maxResponseBytes > 64 * 1024 * 1024) {
      throw new InvalidRequestError('maxResponseBytes must be an integer between 1 byte and 64 MiB');
    }
    this.maxResponseBytes = config.maxResponseBytes;
    this.#userAgent = config.userAgent;
    this.#fetcher = config.fetcher;
  }

  #authHeaders(): Record<string, string> {
    if (this.auth === 'direct') {
      return { Authorization: `Bearer ${this.#apiKey}` };
    }
    return {
      'X-RapidAPI-Key': this.#apiKey,
      'X-RapidAPI-Host': RAPIDAPI_HOST_HEADER,
    };
  }

  async withResponse<T>(
    method: string,
    endpoint: string,
    payload: { body?: string | Uint8Array; contentType?: string; accept?: string },
    options: RequestContext,
    use: (
      response: Response,
      signal: AbortSignal,
      makeAbortError: () => UnknownOutcomeError
    ) => Promise<T>
  ): Promise<T> {
    validateEndpoint(endpoint);
    validateIdempotencyKey(options.idempotencyKey, this.auth, method);
    const phase = options.phase ?? 'request';
    const ctx = {
      phase,
      knownJobId: options.knownJobId,
      knownSessionId: options.knownSessionId,
    };

    if (options.signal?.aborted) {
      throw new CancelledError('Cancelled; the request was not sent', { ...ctx, dispatched: false });
    }

    const budgetMs =
      options.timeoutMs === undefined ? this.timeoutMs : validatePositiveBudget(options.timeoutMs);

    const headers: Record<string, string> = {
      ...this.#authHeaders(),
      Accept: payload.accept ?? 'application/json',
      'User-Agent': this.#userAgent,
    };
    if (payload.contentType) {
      headers['Content-Type'] = payload.contentType;
    }
    if (options.idempotencyKey) {
      headers['Idempotency-Key'] = options.idempotencyKey;
    }
    try {
      new Headers(headers);
    } catch {
      throw new InvalidRequestError('userAgent or contentType is not a valid HTTP header value');
    }

    const controller = new AbortController();
    let timedOut = false;
    let userCancelled = false;

    const onUserAbort = (): void => {
      userCancelled = true;
      controller.abort();
    };
    const timer = setTimeout(() => {
      timedOut = true;
      controller.abort();
    }, budgetMs);
    options.signal?.addEventListener('abort', onUserAbort, { once: true });

    const makeAbortError = (): UnknownOutcomeError => {
      if (userCancelled) {
        return new CancelledError('Caller cancelled; dispatched completion is unknown', ctx);
      }
      if (timedOut) {
        return new RequestTimeoutError('Response exceeded the client deadline', ctx);
      }
      return new UnknownOutcomeError('Dispatched completion unknown; do not automatically replay', ctx);
    };

    let response: Response | undefined;
    let completed = false;
    try {
      // Called without a receiver: Workers and browsers refuse a global fetch whose `this` is another object.
      const fetcher = this.#fetcher;
      response = await interrupted(
        fetcher(this.baseURL + endpoint, {
          method,
          body: payload.body as BodyInit | undefined,
          headers,
          // Never followed: the credential stays with this origin, and a redirect is reported as an
          // APIError below. Not 'error', which rejects as if the outcome were unknown (and always
          // rejects on Workers with an older compatibility date).
          redirect: 'manual',
          signal: controller.signal,
        }),
        controller.signal,
        makeAbortError,
        (late) => {
          if (late.body) void late.body.cancel().catch(() => {});
        }
      );

      if (!response.ok) {
        let rawErr: Uint8Array = new Uint8Array();
        try {
          rawErr = await readBoundedBytes(
            response,
            // The 408 of a timed-out execution carries the whole result, not an error envelope.
            response.status === 408 && phase === 'execute'
              ? options.maxResponseBytes ?? this.maxResponseBytes
              : MAX_ERROR_RESPONSE_BYTES,
            controller.signal,
            makeAbortError,
            ctx
          );
        } catch {
          if (userCancelled) throw makeAbortError();
          // Stalled, cut off or too large: the status and headers already say enough.
          rawErr = new Uint8Array();
        }
        completed = true;
        throw this.decodeHTTPError(method, response, rawErr, ctx);
      }

      const result = await use(response, controller.signal, makeAbortError);
      completed = true;
      return result;
    } catch (err) {
      if (err instanceof UserCallbackError || err instanceof APIError) {
        throw err;
      }
      let failure: UnknownOutcomeError;
      const notSent = response ? null : notSentReason(err);
      if (err instanceof UnknownOutcomeError) {
        failure = err;
      } else if (controller.signal.aborted) {
        failure = makeAbortError();
      } else if (notSent) {
        failure = new UnknownOutcomeError(`Request not sent: ${notSent}`, { ...ctx, dispatched: false, cause: err });
      } else {
        const code = failureCode(err);
        failure = new UnknownOutcomeError(
          `Transport failure during ${phase}${code ? ` (${code})` : ''}; do not automatically replay`,
          { ...ctx, cause: err }
        );
      }
      if (response) {
        addResponseContext(failure, response.status, parseResponseMeta(response.headers), ctx);
      }
      throw failure;
    } finally {
      clearTimeout(timer);
      options.signal?.removeEventListener('abort', onUserAbort);
      if (response?.body && !response.body.locked) {
        void response.body.cancel().catch(() => {});
      }
      if (!completed) {
        controller.abort();
      }
    }
  }

  private decodeHTTPError(
    method: string,
    response: Response,
    rawBody: Uint8Array,
    ctx: { phase: string; knownJobId?: string; knownSessionId?: string }
  ): APIError | UnknownOutcomeError {
    const { status, headers } = response;
    let parsed: unknown;
    let enveloped = false;
    let result: ExecutionResult | undefined;
    let code = 'HTTP_ERROR';
    let message = '';
    let reason: string | null = null;
    let field: string | null = null;
    let bodyRetryAfter: string | null = null;

    if (rawBody.byteLength > 0) {
      try {
        parsed = parseStrictJSON(rawBody, 'error');
        if (isRecord(parsed) && isRecord(parsed.error)) {
          const e = parsed.error;
          code = sanitizeErrorCode(e.code);
          enveloped = code === e.code;
          if (isString(e.message)) message = e.message;
          if (isString(e.reason) && e.reason) reason = e.reason;
          if (isString(e.field) && e.field) field = e.field;
          if (isString(e.retry_after) && e.retry_after.trim()) {
            bodyRetryAfter = e.retry_after.trim();
          }
        } else if (isRecord(parsed) && isString(parsed.message)) {
          // RapidAPI's gateway answers {"message": "..."}.
          message = sanitizeServerText(parsed.message);
        }
      } catch {
        // Non-JSON or malformed error body keeps HTTP status + HTTP_ERROR.
      }
    }

    const meta = parseResponseMeta(headers, bodyRetryAfter);
    if (!enveloped && method !== 'GET' && isGatewayStatus(status)) {
      return new UnknownOutcomeError(`Gateway answered HTTP ${status}; completion unknown, do not automatically replay`, {
        ...ctx,
        status,
        serverMessage: message || undefined,
        requestId: meta.requestId,
        accountRequestId: meta.accountRequestId,
      });
    }
    if (status === 408 && ctx.phase === 'execute' && isRecord(parsed) && parsed.status === 'timeout') {
      try {
        result = parseExecutionResult(parsed, meta);
        code = 'EXECUTION_TIMEOUT';
      } catch {
        // Not a complete result: report the plain 408.
      }
    }
    return makeAPIError(status, code, {
      message,
      reason,
      field,
      retryAfter: meta.retryAfter,
      retryAfterRaw: meta.retryAfterRaw,
      requestId: meta.requestId,
      accountRequestId: meta.accountRequestId,
      knownJobId: ctx.knownJobId,
      knownSessionId: ctx.knownSessionId,
      result,
      meta,
    });
  }

  async requestJSON<T>(
    method: string,
    endpoint: string,
    body: unknown,
    options: RequestContext,
    parse: (value: unknown, meta: ResponseMeta) => T
  ): Promise<T> {
    let encoded: string | undefined;
    if (body !== undefined) {
      encoded = JSON.stringify(body, (_key, val) => {
        if (typeof val === 'number' && !Number.isFinite(val)) {
          throw new InvalidRequestError('Request body contains non-finite numbers');
        }
        return val as unknown;
      });
      if (encoder.encode(encoded).byteLength > MAX_REQUEST_BODY_BYTES) {
        throw new InvalidRequestError('Encoded request exceeds the shared 2 MiB HTTP envelope');
      }
    }

    const phase = options.phase ?? 'request';
    const limit = options.maxResponseBytes ?? this.maxResponseBytes;
    if (!Number.isSafeInteger(limit) || limit < 1 || limit > 64 * 1024 * 1024) {
      throw new InvalidRequestError('maxResponseBytes must be an integer between 1 byte and 64 MiB');
    }
    const ctx = {
      phase,
      knownJobId: options.knownJobId,
      knownSessionId: options.knownSessionId,
    };

    return this.withResponse(
      method,
      endpoint,
      {
        body: encoded,
        contentType: encoded === undefined ? undefined : 'application/json',
        accept: 'application/json',
      },
      options,
      async (response, signal, makeAbortError) => {
        const meta = parseResponseMeta(response.headers);
        if (method === 'DELETE' && response.status !== 204) {
          throw new ResponseError('Unconfirmed deletion: expected HTTP 204 No Content', ctx);
        }
        const raw = await readBoundedBytes(response, limit, signal, makeAbortError, ctx);
        return parse(response.status === 204 ? null : parseStrictJSON(raw, phase), meta);
      }
    );
  }
}

export { MAX_JSON_RESPONSE_BYTES };
