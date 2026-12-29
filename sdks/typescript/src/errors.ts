/** Structured exception hierarchy separating definite API rejections from unknown post-dispatch outcomes. */

import type { CleanupStatus, ExecutionResult, QuotaInfo, ResponseMeta } from './types.js';

function withRequestId(message: string, requestId?: string | null): string {
  return requestId ? `${message} (request_id: ${requestId})` : message;
}

export class SandboxError extends Error {
  /**
   * False only when the request certainly never left this machine, so sending it again is safe.
   * True whenever the server may have received it.
   */
  readonly dispatched: boolean;

  constructor(message: string, dispatched = true) {
    super(message);
    this.name = new.target.name;
    this.dispatched = dispatched;
  }
}

/** An option or argument was refused locally. Nothing was sent. */
export class InvalidRequestError extends SandboxError {
  constructor(message: string) {
    super(message, false);
  }
}

export interface APIErrorOptions {
  message?: string;
  reason?: string | null;
  field?: string | null;
  retryAfter?: number | null;
  retryAfterRaw?: string | null;
  requestId?: string | null;
  accountRequestId?: string | null;
  knownJobId?: string;
  knownSessionId?: string;
  result?: ExecutionResult;
  meta?: ResponseMeta;
}

/** The server, or the gateway in front of it, answered with an error. */
export class APIError extends SandboxError {
  readonly status: number;
  readonly code: string;
  readonly serverMessage: string;
  readonly reason: string | null;
  readonly field: string | null;
  readonly retryAfter: number | null;
  readonly retryAfterRaw: string | null;
  /** `X-Request-ID`: quote this when you report a problem. */
  readonly requestId: string | null;
  /** `X-Account-Request-ID`: the usage record of a metered Direct call. */
  readonly accountRequestId: string | null;
  readonly knownJobId?: string;
  readonly knownSessionId?: string;
  readonly meta?: ResponseMeta;

  constructor(status: number, code: string, options: APIErrorOptions = {}) {
    // Keep Error.message concise and free of arbitrary reflected server prose.
    // Browsers hide the status of a redirect that is not followed, so it is 0 there.
    const what = status === 0 ? 'redirect refused' : `HTTP ${status}`;
    super(withRequestId(`SandboxAPI ${what}: ${code}`, options.requestId));
    this.status = status;
    this.code = code;
    this.serverMessage = options.message ?? '';
    this.reason = options.reason ?? null;
    this.field = options.field ?? null;
    this.retryAfter = options.retryAfter ?? null;
    this.retryAfterRaw = options.retryAfterRaw ?? null;
    this.requestId = options.requestId ?? null;
    this.accountRequestId = options.accountRequestId ?? null;
    this.knownJobId = options.knownJobId;
    this.knownSessionId = options.knownSessionId;
    this.meta = options.meta;
  }

  get quota(): QuotaInfo | undefined {
    return this.meta?.quota;
  }
}

export class ValidationError extends APIError {}
export class AuthenticationError extends APIError {}
export class PermissionDeniedError extends APIError {}
/** Not found, or gone: 404, and 410 for an expired session. */
export class NotFoundError extends APIError {}
export class ExecutionTimeoutError extends APIError {
  /** Partial output, id and timing when `execute()` ran into its timeout. */
  readonly result?: ExecutionResult;

  constructor(status: number, code: string, options: APIErrorOptions = {}) {
    super(status, code, options);
    this.result = options.result;
  }
}
export class ConflictError extends APIError {}
export class PayloadTooLargeError extends APIError {}
export class RateLimitError extends APIError {}
export class ServiceUnavailableError extends APIError {}

export interface UnknownOutcomeOptions {
  phase?: string;
  knownJobId?: string;
  knownSessionId?: string;
  dispatched?: boolean;
  status?: number;
  serverMessage?: string;
  requestId?: string | null;
  accountRequestId?: string | null;
  cause?: unknown;
}

/**
 * No usable answer arrived. Check `dispatched`: when it is true the work may have run and may be
 * billed, so do not repeat it blindly. When it is false the request was never sent.
 */
export class UnknownOutcomeError extends SandboxError {
  readonly phase: string;
  readonly knownJobId?: string;
  readonly knownSessionId?: string;
  /** HTTP status, when response headers did arrive. */
  readonly status?: number;
  /** Text from the gateway that answered instead of SandboxAPI, if any. */
  readonly serverMessage?: string;
  readonly requestId: string | null;
  readonly accountRequestId: string | null;
  readonly cause?: unknown;

  constructor(message: string, options: UnknownOutcomeOptions = {}) {
    super(withRequestId(message, options.requestId), options.dispatched ?? true);
    this.phase = options.phase ?? 'request';
    this.knownJobId = options.knownJobId;
    this.knownSessionId = options.knownSessionId;
    this.status = options.status;
    this.serverMessage = options.serverMessage;
    this.requestId = options.requestId ?? null;
    this.accountRequestId = options.accountRequestId ?? null;
    this.cause = options.cause;
  }
}

/** Internal: complete an error raised while reading a response with what the transport knows. */
export function addResponseContext(
  err: UnknownOutcomeError,
  status: number,
  meta: ResponseMeta,
  known: { knownJobId?: string; knownSessionId?: string }
): void {
  if (err.status !== undefined) return;
  Object.assign(err, {
    message: withRequestId(err.message, meta.requestId),
    status,
    requestId: meta.requestId,
    accountRequestId: meta.accountRequestId,
    knownJobId: err.knownJobId ?? known.knownJobId,
    knownSessionId: err.knownSessionId ?? known.knownSessionId,
  });
}

export class ResponseError extends UnknownOutcomeError {}
export class CancelledError extends UnknownOutcomeError {}
export class RequestTimeoutError extends UnknownOutcomeError {}

export class UnsupportedFeatureError extends SandboxError {
  readonly feature: string;
  readonly sessionId?: string;
  readonly cleanup?: CleanupStatus;

  constructor(
    message: string,
    options: { feature: string; sessionId?: string; cleanup?: CleanupStatus }
  ) {
    super(message);
    this.feature = options.feature;
    this.sessionId = options.sessionId;
    this.cleanup = options.cleanup;
  }
}

const STATUS_CLASS_MAP: Record<number, typeof APIError> = {
  400: ValidationError,
  401: AuthenticationError,
  403: PermissionDeniedError,
  404: NotFoundError,
  408: ExecutionTimeoutError,
  409: ConflictError,
  410: NotFoundError, // SESSION_EXPIRED
  413: PayloadTooLargeError,
  429: RateLimitError,
  503: ServiceUnavailableError,
};

const CODE_CLASS_MAP: Record<string, typeof APIError> = {
  VALIDATION_ERROR: ValidationError,
  UNSUPPORTED_LANGUAGE: ValidationError,
  CODE_TOO_LARGE: ValidationError,
  STDIN_TOO_LARGE: ValidationError,
  TIMEOUT_EXCEEDED: ValidationError,
  INVALID_FILE_PATH: ValidationError,
  BATCH_NETWORK_UNSUPPORTED: ValidationError,
  MANAGER_NOT_SUPPORTED: ValidationError,
  MANAGER_BETA_DISABLED: ValidationError,
  PACKAGE_NOT_ALLOWED: ValidationError,
  PACKAGE_NOT_FOUND: ValidationError,
  TYPOSQUAT_SUSPECTED: ValidationError,
  OSV_VULNERABILITY: ValidationError,
  HASH_MISMATCH: ValidationError,
  UNAUTHORIZED: AuthenticationError,
  SESSIONS_FORBIDDEN: PermissionDeniedError,
  NETWORK_ACCESS_FORBIDDEN: PermissionDeniedError,
  KEY_SCOPE_FORBIDDEN: PermissionDeniedError,
  NOT_FOUND: NotFoundError,
  JOB_NOT_FOUND: NotFoundError,
  SESSION_NOT_FOUND: NotFoundError,
  FILE_NOT_FOUND: NotFoundError,
  EXECUTION_TIMEOUT: ExecutionTimeoutError,
  INSTALL_TIMEOUT: ExecutionTimeoutError,
  CANNOT_CANCEL: ConflictError,
  SESSION_NOT_QUIESCENT: ConflictError,
  ALREADY_CREATED: ConflictError,
  FILE_TOO_LARGE: PayloadTooLargeError,
  SESSION_STORAGE_EXCEEDED: PayloadTooLargeError,
  RATE_LIMITED: RateLimitError,
  QUOTA_EXCEEDED: RateLimitError,
  KEY_QUOTA_EXCEEDED: RateLimitError,
  SESSION_CAPACITY_REACHED: RateLimitError,
  SESSION_CREATE_RATE_LIMITED: RateLimitError,
  SESSION_NETWORK_CONCURRENCY_LIMIT: RateLimitError,
  INSTALL_RATE_LIMITED: RateLimitError,
  SERVICE_UNAVAILABLE: ServiceUnavailableError,
  NETWORK_UNAVAILABLE: ServiceUnavailableError,
  PACKAGE_INSTALL_DISABLED: ServiceUnavailableError,
  PACKAGE_CATALOG_UNAVAILABLE: ServiceUnavailableError,
  SESSION_TERMINATED_FOR_SAFETY: ServiceUnavailableError,
  ACCOUNT_UNAVAILABLE: ServiceUnavailableError,
};

export function makeAPIError(
  status: number,
  code: string,
  options: APIErrorOptions = {}
): APIError {
  const Ctor = CODE_CLASS_MAP[code] ?? STATUS_CLASS_MAP[status] ?? APIError;
  return new Ctor(status, code, options);
}
