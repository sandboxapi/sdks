/**
 * Typed wire contracts and response metadata for SandboxAPI v1 REST (4.3.0+ with v4.4 session fields).
 *
 * Naming: every field of a request or a result has the snake_case name style of the HTTP API.
 * What belongs to the SDK itself (client options, methods, response metadata, errors) is camelCase.
 */

import type { APIError, SandboxError, UnknownOutcomeError } from './errors.js';

/** A value this SDK knows, or any string a newer server may send. */
type Open<Known extends string> = Known | (string & {});

export type AuthChannel = 'direct' | 'rapidapi';
export type InterpreterMode = 'fresh' | 'persistent';
export type CleanupStatus = 'closed' | 'already_expired' | 'unconfirmed';
export type ExecutionStatus = Open<'completed' | 'error' | 'timeout' | 'memory_exceeded'>;
export type JobStatus = Open<'queued' | 'running' | 'succeeded' | 'failed' | 'timeout' | 'cancelled'>;
export type SessionStatus = Open<'active' | 'expired'>;
export type InstallStatus = Open<'completed' | 'partial' | 'failed' | 'timeout'>;
export type PackageSourceFilter = 'all' | 'preinstalled' | 'curated';

export interface QuotaInfo {
  readonly limit?: number;
  readonly remaining?: number;
  readonly resetAt?: number;
  readonly used?: number;
  readonly present: boolean;
}

export interface RateLimitInfo {
  readonly limit?: number;
  readonly remaining?: number;
  readonly resetAt?: number;
  readonly present: boolean;
}

export interface ResponseMeta {
  /** `X-Request-ID`: quote this when you report a problem. */
  readonly requestId: string | null;
  /** `X-Account-Request-ID`: the usage record of a metered Direct call. */
  readonly accountRequestId: string | null;
  readonly retryAfter: number | null;
  readonly retryAfterRaw: string | null;
  readonly quota: QuotaInfo;
  readonly rateLimit: RateLimitInfo;
}

export interface NetworkPolicy {
  enabled: boolean;
  allowed_domains?: string[];
}

export interface InstallHintRequest {
  manager: string;
  packages: string[];
}

export interface InstallHint {
  package: string;
  manager: string;
  curl_example: string;
  api_request: InstallHintRequest;
  note: string;
}

export interface ExecutionRequest {
  language: string;
  code: string;
  timeout?: number;
  stdin?: string;
  network?: NetworkPolicy;
}

export interface ExecutionResult {
  /**
   * Empty for a batch item that the server has no result for. Usually the item never started, but
   * with status 'error' it may still have run.
   */
  id: string;
  status: ExecutionStatus;
  language: string;
  stdout: string;
  stderr: string;
  exit_code: number;
  execution_time_ms: number;
  memory_used_kb?: number;
  timeout?: number;
  created_at?: string;
  truncated?: boolean;
  install_hint?: InstallHint;
  readonly ok: boolean;
  readonly meta: ResponseMeta;
}

export interface BatchResult {
  results: ExecutionResult[];
  total: number;
  completed: number;
  failed: number;
  readonly meta: ResponseMeta;
}

export interface LanguageInfo {
  id: string;
  name: string;
  version: string;
  aliases?: string[];
  file_extension?: string;
  example?: string;
}

export interface LanguageList {
  languages: LanguageInfo[];
  readonly meta: ResponseMeta;
}

export interface HealthStatus {
  status: string;
  version: string;
  docker: string;
  redis: string;
  managed_https_egress: string;
  uptime_seconds: number;
  readonly meta: ResponseMeta;
}

export interface CallerLimits {
  sync_timeout_max_seconds: number;
  async_timeout_max_seconds: number;
  max_batch_items: number;
  max_code_size_bytes: number;
  max_stdin_size_bytes: number;
  max_request_body_bytes: number;
  max_output_size_bytes: number;
  sessions_enabled: boolean;
  max_concurrent_sessions: number;
  session_idle_ttl_max_seconds: number;
  session_files_enabled: boolean;
  session_max_file_bytes: number;
  session_max_total_file_bytes: number;
  package_install_enabled: boolean;
  network_enabled: boolean;
  network_allowed_domains_enabled: boolean;
  network_max_domain_rules: number;
  async_enabled: boolean;
}

export interface CallerQuota {
  known: boolean;
  limit?: number;
  used?: number;
  remaining?: number;
  reset_at?: string;
}

export interface CallerCapabilities {
  channel: string;
  billing_channel: string;
  tier: string;
  languages: string[];
  limits: CallerLimits;
  quota: CallerQuota;
  billing_rules: Record<string, string>;
  readonly meta: ResponseMeta;
}

export interface CatalogPackage {
  name: string;
  version?: string;
  language: string;
  manager: string;
  source: string;
}

export interface CatalogCoverage {
  preinstalled_manifest: boolean;
  curated_allowlist: boolean;
  note?: string;
}

export interface PackageCatalog {
  packages: CatalogPackage[];
  total: number;
  returned: number;
  truncated: boolean;
  coverage: CatalogCoverage;
  readonly meta: ResponseMeta;
}

export interface PackagesQuery {
  language?: string;
  manager?: string;
  q?: string;
  source?: PackageSourceFilter;
  limit?: number;
}

export interface AsyncSubmission {
  job_id: string;
  status: JobStatus;
  poll_url: string;
  readonly meta: ResponseMeta;
}

export interface AsyncJob {
  job_id: string;
  status: JobStatus;
  language?: string;
  result?: ExecutionResult;
  error_code?: string;
  error?: string;
  submitted_at?: string;
  started_at?: string;
  finished_at?: string;
  request_id?: string;
  /** True for succeeded, failed, timeout and cancelled. A status this SDK does not know is not terminal. */
  readonly is_terminal: boolean;
  readonly meta: ResponseMeta;
}

export interface CreateSessionRequest {
  language?: string;
  idle_ttl?: number;
  memory_limit?: string;
  network?: NetworkPolicy;
  interpreter_mode?: InterpreterMode;
}

export interface SessionInfo {
  id: string;
  language: string;
  idle_ttl: number;
  created_at: string;
  expires_at: string;
  status?: SessionStatus;
  last_used_at?: string;
  remaining_ttl_seconds?: number;
  interpreter_mode?: Open<InterpreterMode>;
  /** `interpreter_mode`, or 'fresh' when a 4.3 server leaves it out. */
  readonly effective_interpreter_mode: Open<InterpreterMode>;
  readonly meta: ResponseMeta;
}

export interface SessionList {
  sessions: SessionInfo[];
  total: number;
  readonly meta: ResponseMeta;
}

export interface SessionExecuteRequest {
  code: string;
  stdin?: string;
  timeout?: number;
}

export interface SessionResult {
  session_id: string;
  status: ExecutionStatus;
  stdout: string;
  stderr: string;
  exit_code: number;
  execution_time_ms: number;
  memory_used_kb?: number;
  timeout?: number;
  expires_at: string;
  truncated?: boolean;
  install_hint?: InstallHint;
  kernel_restarted: boolean;
  readonly ok: boolean;
  readonly meta: ResponseMeta;
}

export interface SessionFileInfo {
  path: string;
  size_bytes: number;
  content_type: string;
  modified_at?: string;
}

export interface SessionFileList {
  session_id: string;
  files: SessionFileInfo[];
  total: number;
  total_bytes: number;
  truncated: boolean;
  readonly meta: ResponseMeta;
}

export interface SessionFileUpload {
  path: string;
  size_bytes: number;
  total_bytes: number;
  content_type: string;
  modified_at?: string;
  readonly meta: ResponseMeta;
}

export interface SessionFileDownload {
  path: string;
  data: Uint8Array;
  size_bytes: number;
  content_type: string;
  content_disposition: string | null;
  nosniff: boolean;
  readonly meta: ResponseMeta;
}

export interface InstallRequest {
  manager: string;
  packages: string[];
  hashes?: Record<string, string[]>;
  upgrade?: boolean;
}

export interface InstalledPackage {
  name: string;
  version: string;
  source: string;
}

export interface SkippedPackage {
  name: string;
  reason: string;
  spec?: string;
  detail?: string;
  suggested_name?: string;
}

export interface InstallResult {
  session_id: string;
  manager: string;
  status: InstallStatus;
  installed: InstalledPackage[];
  skipped: SkippedPackage[];
  execution_time_ms: number;
  cache_hit_rate: number;
  readonly meta: ResponseMeta;
}

export interface StreamResult {
  status: ExecutionStatus;
  exit_code: number;
  execution_time_ms?: number;
  timeout?: number;
  truncated?: boolean;
  readonly ok: boolean;
}

export interface StreamOutcome {
  /** 'not_dispatched': the request was not sent. After 'stream_completion_unknown' the code may have run. */
  kind:
    | 'stream_result'
    | 'stream_error'
    | 'api_error'
    | 'stream_incomplete'
    | 'stream_completion_unknown'
    | 'not_dispatched';
  stdout: string;
  stderr: string;
  result?: StreamResult;
  error_code?: string;
  error_message?: string;
  /** Set for every kind except 'stream_result'. */
  error?: SandboxError;
  meta?: ResponseMeta;
  /** True only when the program finished with status 'completed' and exit code 0. */
  readonly ok: boolean;
  /**
   * Throw `error` when there is one: the request was refused, or the stream ended without a result.
   * A program that failed or timed out does not throw; check `ok` or `result`.
   */
  throwIfError(): void;
}

export interface RequestOptions {
  signal?: AbortSignal;
  /** Time limit of this request. Replaces the client's `timeoutMs`, shorter or longer, up to 3,600,000. */
  timeoutMs?: number;
  /** For Direct API requests that run code or create something. An empty string is refused. */
  idempotencyKey?: string;
}

export interface StreamOptions extends RequestOptions {
  /** Limit for the decoded output of stdout and of stderr. Default 4 MiB each. */
  maxOutputBytes?: number;
  /** Limit for the bytes read from the network, including event framing. Default 48 MiB. */
  maxWireBytes?: number;
  /** A returned promise is awaited before the next chunk is read. */
  onStdout?: (chunk: string) => unknown;
  /** A returned promise is awaited before the next chunk is read. */
  onStderr?: (chunk: string) => unknown;
}

export interface WaitOptions extends RequestOptions {
  /** Maximum number of status requests. Unlimited by default; `maxSeconds` decides. */
  maxPolls?: number;
  /** Time budget. Default 60 for `waitForJob()`, and the requested timeout plus 60 for `runAsync()`. */
  maxSeconds?: number;
}

export interface UploadFileOptions extends RequestOptions {
  contentType?: string;
  multipart?: boolean;
}

export interface OpenSessionOptions extends CreateSessionRequest, RequestOptions {
  /** A returned promise is awaited. */
  onKernelRestart?: (result: SessionResult) => unknown;
  closeTimeoutMs?: number;
}

export interface ClientOptions {
  /** Without it, `directKey` or an `apiKey` that starts with `sbx_` means 'direct', and any other `apiKey` 'rapidapi'. */
  auth?: AuthChannel;
  /**
   * Without `apiKey` and `directKey` the key comes from the environment: SANDBOXAPI_DIRECT_KEY or
   * SANDBOXAPI_KEY (Direct), SANDBOXAPI_RAPIDAPI_KEY (RapidAPI), or SANDBOXAPI_API_KEY (either one,
   * recognised by its prefix). A Direct key is used if there is one, unless `auth` is 'rapidapi'.
   * With `auth: 'direct'` and no Direct key, SANDBOXAPI_API_KEY is used whatever its prefix.
   */
  apiKey?: string;
  directKey?: string;
  baseURL?: string;
  allowCustomOrigin?: boolean;
  /** Default time limit of one request, from connecting to the last byte. Default 170,000. */
  timeoutMs?: number;
  maxResponseBytes?: number;
  maxBatchResponseBytes?: number;
  userAgent?: string;
  fetch?: typeof fetch;
  env?: Record<string, string | undefined>;
}

export type ExecutionOutcome =
  | { kind: 'program_result'; succeeded: boolean; result: ExecutionResult }
  | {
      kind: 'api_error';
      http_status: number;
      code: string;
      request_id?: string;
      account_request_id?: string;
      reason?: string;
      field?: string;
      /** Partial output, id and timing when the program ran into its timeout. */
      result?: ExecutionResult;
      error: APIError;
    }
  /** 'completion_unknown': the request may have run. 'not_dispatched': it was not sent. */
  | { kind: 'completion_unknown' | 'not_dispatched'; error: UnknownOutcomeError };
