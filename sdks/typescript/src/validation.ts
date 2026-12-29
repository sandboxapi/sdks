/** Client-side input, auth-channel, path, strict-JSON, and wire-shape validation helpers. */

import { InvalidRequestError, ResponseError } from './errors.js';
import { MIN_API_VERSION } from './version.js';
import type {
  AsyncJob,
  AsyncSubmission,
  AuthChannel,
  BatchResult,
  CallerCapabilities,
  CallerLimits,
  CallerQuota,
  CatalogPackage,
  ClientOptions,
  ExecutionRequest,
  ExecutionResult,
  HealthStatus,
  InstallHint,
  InstallResult,
  InstalledPackage,
  InterpreterMode,
  LanguageInfo,
  LanguageList,
  NetworkPolicy,
  PackageCatalog,
  QuotaInfo,
  RateLimitInfo,
  ResponseMeta,
  SessionExecuteRequest,
  SessionFileInfo,
  SessionFileList,
  SessionFileUpload,
  SessionInfo,
  SessionList,
  SessionResult,
  SkippedPackage,
  StreamResult,
} from './types.js';

export const DEFAULT_DIRECT_BASE_URL = 'https://api.sandboxapi.dev';
export const DEFAULT_RAPIDAPI_BASE_URL = 'https://sandboxapi.p.rapidapi.com';
export const RAPIDAPI_HOST_HEADER = 'sandboxapi.p.rapidapi.com';

export const MAX_REQUEST_BODY_BYTES = 2 * 1024 * 1024;
export const MAX_JSON_RESPONSE_BYTES = 13 * 1024 * 1024;
export const MAX_BATCH_RESPONSE_BYTES = 40 * 1024 * 1024;
export const MAX_ERROR_RESPONSE_BYTES = 64 * 1024;
export const MAX_SESSION_FILE_BYTES = 5 * 1024 * 1024;
export const MAX_SESSION_FILE_PATH_BYTES = 256;
export const MAX_SESSION_FILE_SEGMENT_BYTES = 128;
export const MAX_SESSION_FILE_DEPTH = 5;

const RESERVED_SESSION_TOP_DIRS = new Set([
  '.exec',
  '.local',
  '.npm-global',
  '.cache',
  'node_modules',
]);
const PYTHON_PERSISTENT_ALIASES = new Set(['python3', 'python', 'py', 'py3']);

const IDENTIFIER_RE = /^[A-Za-z0-9_-]{1,128}$/;
const API_KEY_RE = /^[!-~]{1,4096}$/;
const IDEMPOTENCY_KEY_RE = /^[!-~]{1,128}$/;
const ERROR_CODE_RE = /^[A-Z0-9_]{1,80}$/;
const INT_SECONDS_RE = /^\d{1,10}$/;

const textEncoder = new TextEncoder();
const textDecoder = new TextDecoder('utf-8', { fatal: true });

export function isDirectKey(key: string): boolean {
  return typeof key === 'string' && key.startsWith('sbx_');
}

export function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

export function isString(value: unknown): value is string {
  return typeof value === 'string';
}

export function isSafeInt(value: unknown): value is number {
  return typeof value === 'number' && Number.isSafeInteger(value);
}

export function knownIdentifier(value: unknown): string | undefined {
  return isString(value) && IDENTIFIER_RE.test(value) ? value : undefined;
}

export function validateIdentifier(value: string, label = 'identifier'): string {
  if (!isString(value) || !IDENTIFIER_RE.test(value)) {
    throw new InvalidRequestError(`Expected a bounded ${label}`);
  }
  return value;
}

export function validatePositiveBudget(value: number, maxMs = 3_600_000): number {
  if (typeof value !== 'number' || !Number.isFinite(value) || value <= 0 || value > maxMs) {
    throw new InvalidRequestError('Use a finite positive client budget');
  }
  return value;
}

function readAmbientEnv(): Record<string, string | undefined> {
  const proc = (globalThis as { process?: { env?: Record<string, string | undefined> } }).process;
  return proc?.env ?? {};
}

export function resolveAuthAndKey(
  options: ClientOptions
): { auth: AuthChannel; apiKey: string } {
  const { auth, apiKey, directKey } = options;
  if (auth !== undefined && auth !== 'direct' && auth !== 'rapidapi') {
    throw new InvalidRequestError("Choose auth: 'direct' or 'rapidapi'");
  }
  if (apiKey !== undefined && directKey !== undefined) {
    throw new InvalidRequestError('Provide only one of apiKey or directKey');
  }
  if (auth === 'rapidapi' && directKey !== undefined) {
    throw new InvalidRequestError("directKey cannot be used with auth: 'rapidapi'");
  }

  let chosenAuth: AuthChannel | undefined = auth;
  let chosenKey: string | undefined;

  if (directKey !== undefined) {
    chosenAuth = 'direct';
    chosenKey = directKey;
  } else if (apiKey !== undefined) {
    chosenAuth = chosenAuth ?? (isDirectKey(apiKey) ? 'direct' : 'rapidapi');
    chosenKey = apiKey;
  } else {
    // An empty variable counts as unset.
    const env = options.env ?? readAmbientEnv();
    const envApi = env.SANDBOXAPI_API_KEY || undefined; // Its prefix shows the channel.
    const envApiIsDirect = envApi !== undefined && isDirectKey(envApi);
    const isSet = (key: string | undefined): key is string => Boolean(key);
    const directKeys = [env.SANDBOXAPI_DIRECT_KEY, env.SANDBOXAPI_KEY, envApiIsDirect ? envApi : undefined].filter(isSet);
    const rapidKeys = [env.SANDBOXAPI_RAPIDAPI_KEY, envApiIsDirect ? undefined : envApi].filter(isSet);
    chosenAuth ??= directKeys.length > 0 ? 'direct' : 'rapidapi';
    let candidates = chosenAuth === 'direct' ? directKeys : rapidKeys;
    // With auth: 'direct', SANDBOXAPI_API_KEY is the last resort whatever its prefix.
    if (chosenAuth === 'direct' && candidates.length === 0 && envApi !== undefined) candidates = [envApi];
    if (new Set(candidates).size > 1) {
      const names =
        chosenAuth === 'direct'
          ? 'SANDBOXAPI_DIRECT_KEY, SANDBOXAPI_API_KEY and SANDBOXAPI_KEY'
          : 'SANDBOXAPI_API_KEY and SANDBOXAPI_RAPIDAPI_KEY';
      throw new InvalidRequestError(`Conflicting ${names} environment variables; set only one`);
    }
    chosenKey = candidates[0];
    if (chosenKey === undefined) {
      throw new InvalidRequestError(
        'No credential found: set directKey/apiKey, or SANDBOXAPI_DIRECT_KEY / SANDBOXAPI_API_KEY / SANDBOXAPI_KEY for Direct, or SANDBOXAPI_RAPIDAPI_KEY for RapidAPI'
      );
    }
  }

  if (!chosenKey || !API_KEY_RE.test(chosenKey)) {
    throw new InvalidRequestError('Set a valid server-side credential without whitespace or control characters');
  }
  const resolvedAuth: AuthChannel = chosenAuth ?? 'rapidapi';
  if (resolvedAuth === 'rapidapi' && isDirectKey(chosenKey)) {
    throw new InvalidRequestError("Direct API keys (sbx_*) cannot be used with auth: 'rapidapi'");
  }
  return { auth: resolvedAuth, apiKey: chosenKey };
}

function matchesDomain(host: string, domain: string): boolean {
  return host === domain || host.endsWith('.' + domain);
}

export function validateBaseURL(
  rawUrl: string | undefined,
  auth: AuthChannel,
  allowCustomOrigin = false
): string {
  const base =
    rawUrl ?? (auth === 'direct' ? DEFAULT_DIRECT_BASE_URL : DEFAULT_RAPIDAPI_BASE_URL);
  if (!base || /[\x00-\x20\x7f]/.test(base)) {
    throw new InvalidRequestError('Expected an origin without whitespace or control characters');
  }
  let url: URL;
  try {
    url = new URL(base);
  } catch {
    throw new InvalidRequestError('Use an HTTPS origin, or loopback HTTP (localhost/127.0.0.1/::1) for local tests');
  }
  const rawHost = url.hostname.toLowerCase();
  const unbracketed = rawHost.startsWith('[') && rawHost.endsWith(']') ? rawHost.slice(1, -1) : rawHost;
  const normalizedHost = unbracketed.replace(/\.+$/, '');
  const isLoopback = normalizedHost === 'localhost' || normalizedHost === '127.0.0.1' || normalizedHost === '::1';
  if (
    (url.protocol !== 'https:' && !(url.protocol === 'http:' && isLoopback)) ||
    url.username ||
    url.password ||
    url.search ||
    url.hash ||
    url.pathname !== '/'
  ) {
    throw new InvalidRequestError('Use an HTTPS origin, or loopback HTTP (localhost/127.0.0.1/::1) for local tests');
  }
  if (auth === 'direct' && matchesDomain(normalizedHost, 'rapidapi.com')) {
    throw new InvalidRequestError('Direct credentials cannot target a RapidAPI origin');
  }
  if (auth === 'rapidapi' && matchesDomain(normalizedHost, 'sandboxapi.dev')) {
    throw new InvalidRequestError('RapidAPI credentials cannot target a Direct SandboxAPI origin');
  }
  const official = auth === 'direct' ? DEFAULT_DIRECT_BASE_URL : DEFAULT_RAPIDAPI_BASE_URL;
  if (url.origin !== official && !isLoopback && !allowCustomOrigin) {
    throw new InvalidRequestError('Custom HTTPS origins require allowCustomOrigin: true');
  }
  return url.origin;
}

export function validateEndpoint(endpoint: string): string {
  if (
    typeof endpoint !== 'string' ||
    !endpoint.startsWith('/v1/') ||
    endpoint.includes('#') ||
    endpoint.includes('\\') ||
    /[\x00-\x1f\x7f]/.test(endpoint)
  ) {
    throw new InvalidRequestError('Expected a safe /v1/ endpoint path');
  }
  const qIdx = endpoint.indexOf('?');
  const pathPart = qIdx >= 0 ? endpoint.slice(0, qIdx) : endpoint;
  const lowerPath = pathPart.toLowerCase();
  if (lowerPath.includes('%2f') || lowerPath.includes('%5c')) {
    throw new InvalidRequestError('Expected a safe /v1/ endpoint path');
  }
  const segments = pathPart.split('/').slice(1);
  for (const seg of segments) {
    let decoded: string;
    try {
      decoded = decodeURIComponent(seg);
    } catch {
      throw new InvalidRequestError('Expected a safe /v1/ endpoint path');
    }
    if (seg === '.' || seg === '..' || decoded === '.' || decoded === '..' || decoded.includes('/') || decoded.includes('\\')) {
      throw new InvalidRequestError('Expected a safe /v1/ endpoint path');
    }
  }
  return endpoint;
}

export function validateIdempotencyKey(
  key: string | undefined,
  auth: AuthChannel,
  method = 'POST'
): string | undefined {
  if (key === undefined) return undefined;
  if (method.toUpperCase() !== 'POST') {
    throw new InvalidRequestError('Idempotency-Key is only supported on POST requests');
  }
  if (auth !== 'direct' || !IDEMPOTENCY_KEY_RE.test(key)) {
    throw new InvalidRequestError('Idempotency-Key requires Direct REST auth and 1-128 printable ASCII characters');
  }
  return key;
}

export function serializeNetworkPolicy(network: NetworkPolicy): Record<string, unknown> {
  if (!isRecord(network) || typeof network.enabled !== 'boolean') {
    throw new InvalidRequestError('network.enabled must be a boolean');
  }
  const out: Record<string, unknown> = { enabled: network.enabled };
  if (network.allowed_domains !== undefined) {
    if (!Array.isArray(network.allowed_domains) || !network.allowed_domains.every(isString)) {
      throw new InvalidRequestError('network.allowed_domains must be an array of strings');
    }
    out.allowed_domains = [...network.allowed_domains];
  }
  return out;
}

export function serializeExecutionRequest(request: ExecutionRequest): Record<string, unknown> {
  if (!isRecord(request) || !isString(request.language) || !request.language.trim()) {
    throw new InvalidRequestError('language must be a non-empty string');
  }
  if (!isString(request.code)) {
    throw new InvalidRequestError('code must be a string');
  }
  const out: Record<string, unknown> = {
    language: request.language,
    code: request.code,
  };
  if (request.timeout !== undefined) {
    if (!isSafeInt(request.timeout) || request.timeout < 0) {
      throw new InvalidRequestError('timeout must be a non-negative integer');
    }
    out.timeout = request.timeout;
  }
  if (request.stdin !== undefined) {
    if (!isString(request.stdin)) {
      throw new InvalidRequestError('stdin must be a string');
    }
    out.stdin = request.stdin;
  }
  if (request.network !== undefined) {
    out.network = serializeNetworkPolicy(request.network);
  }
  return out;
}

export function serializeSessionExecuteRequest(request: SessionExecuteRequest): Record<string, unknown> {
  if (!isRecord(request) || !isString(request.code)) {
    throw new InvalidRequestError('code must be a string');
  }
  const out: Record<string, unknown> = { code: request.code };
  if (request.stdin !== undefined) {
    if (!isString(request.stdin)) {
      throw new InvalidRequestError('stdin must be a string');
    }
    out.stdin = request.stdin;
  }
  if (request.timeout !== undefined) {
    if (!isSafeInt(request.timeout) || request.timeout < 0) {
      throw new InvalidRequestError('timeout must be a non-negative integer');
    }
    out.timeout = request.timeout;
  }
  return out;
}

export function isCompatibleServerVersion(version: string, minVersion = MIN_API_VERSION): boolean {
  const parse = (raw: string): [number, number, number] | null => {
    if (!isString(raw)) return null;
    const match = /^v?(\d+)\.(\d+)\.(\d+)/.exec(raw.trim());
    if (!match) return null;
    return [Number(match[1]), Number(match[2]), Number(match[3])];
  };
  const actual = parse(version);
  const min = parse(minVersion);
  if (!actual || !min) return false;
  if (actual[0] !== min[0]) return actual[0] > min[0];
  if (actual[1] !== min[1]) return actual[1] > min[1];
  return actual[2] >= min[2];
}

export function cleanSessionFilePath(raw: string): string {
  if (typeof raw !== 'string') {
    throw new InvalidRequestError('Session file path must be a string');
  }
  const trimmed = raw.startsWith('/') ? raw.slice(1) : raw;
  const byteLen = textEncoder.encode(trimmed).length;
  if (!trimmed || byteLen > MAX_SESSION_FILE_PATH_BYTES) {
    throw new InvalidRequestError('Invalid session file path');
  }
  for (let i = 0; i < trimmed.length; i += 1) {
    const code = trimmed.charCodeAt(i);
    if (code < 0x20 || code === 0x7f || trimmed[i] === '\\') {
      throw new InvalidRequestError('Session file path contains disallowed characters');
    }
  }
  if (trimmed.endsWith('/')) {
    throw new InvalidRequestError("Session file path cannot end with '/'");
  }
  const segments = trimmed.split('/');
  if (segments.length > MAX_SESSION_FILE_DEPTH) {
    throw new InvalidRequestError(`Session file path exceeds ${MAX_SESSION_FILE_DEPTH} segments`);
  }
  for (const seg of segments) {
    if (!seg || seg === '.' || seg === '..' || textEncoder.encode(seg).length > MAX_SESSION_FILE_SEGMENT_BYTES) {
      throw new InvalidRequestError('Session file path contains an invalid segment');
    }
  }
  const first = segments[0];
  if (first && RESERVED_SESSION_TOP_DIRS.has(first)) {
    throw new InvalidRequestError(`Session file path cannot target reserved directory '${first}'`);
  }
  return segments.join('/');
}

export function encodeSessionFilePath(cleanPath: string): string {
  return cleanPath.split('/').map((seg) => encodeURIComponent(seg)).join('/');
}

export function validateInterpreterMode(
  mode: InterpreterMode | undefined,
  language: string,
  network?: NetworkPolicy
): InterpreterMode | undefined {
  if (mode === undefined) return undefined;
  if (mode === 'fresh') return 'fresh';
  if (mode !== 'persistent') {
    throw new InvalidRequestError('interpreter_mode must be "fresh" or "persistent"');
  }
  if (!PYTHON_PERSISTENT_ALIASES.has(language.trim().toLowerCase())) {
    throw new InvalidRequestError('interpreter_mode="persistent" is only supported for python3 sessions');
  }
  if (network?.enabled) {
    throw new InvalidRequestError('interpreter_mode="persistent" cannot be enabled with network.enabled=true');
  }
  return 'persistent';
}

/** Reject duplicate object keys in JSON text before JSON.parse accepts the last value. */
function assertNoDuplicateJSONKeys(source: string): void {
  let i = 0;
  const n = source.length;
  const skipWs = (): void => {
    while (i < n && (source[i] === ' ' || source[i] === '\t' || source[i] === '\r' || source[i] === '\n')) {
      i += 1;
    }
  };
  const readKeyString = (): string => {
    const start = i;
    i += 1; // opening quote
    let hasEscape = false;
    while (i < n) {
      const ch = source[i];
      if (ch === '\\') {
        hasEscape = true;
        i += 2;
      } else if (ch === '"') {
        const end = i;
        i += 1;
        return hasEscape ? (JSON.parse(source.slice(start, i)) as string) : source.slice(start + 1, end);
      } else {
        i += 1;
      }
    }
    throw new SyntaxError('Unterminated JSON string');
  };
  const skipString = (): void => {
    i += 1; // opening quote
    while (i < n) {
      const ch = source[i];
      if (ch === '\\') {
        i += 2;
      } else if (ch === '"') {
        i += 1;
        return;
      } else {
        i += 1;
      }
    }
    throw new SyntaxError('Unterminated JSON string');
  };
  const parseValue = (depth: number): void => {
    if (depth > 128) throw new SyntaxError('JSON nesting too deep');
    skipWs();
    if (i >= n) throw new SyntaxError('Unexpected end of JSON');
    const ch = source[i];
    if (ch === '{') {
      i += 1;
      skipWs();
      const keys = new Set<string>();
      if (source[i] === '}') {
        i += 1;
        return;
      }
      while (i < n) {
        skipWs();
        if (source[i] !== '"') throw new SyntaxError('Expected object key');
        const key = readKeyString();
        if (keys.has(key)) throw new SyntaxError('Duplicate JSON object key');
        keys.add(key);
        skipWs();
        if (source[i] !== ':') throw new SyntaxError('Expected colon');
        i += 1;
        parseValue(depth + 1);
        skipWs();
        if (source[i] === ',') {
          i += 1;
        } else if (source[i] === '}') {
          i += 1;
          return;
        } else {
          throw new SyntaxError('Expected comma or closing brace');
        }
      }
      throw new SyntaxError('Unterminated object');
    }
    if (ch === '[') {
      i += 1;
      skipWs();
      if (source[i] === ']') {
        i += 1;
        return;
      }
      while (i < n) {
        parseValue(depth + 1);
        skipWs();
        if (source[i] === ',') {
          i += 1;
        } else if (source[i] === ']') {
          i += 1;
          return;
        } else {
          throw new SyntaxError('Expected comma or closing bracket');
        }
      }
      throw new SyntaxError('Unterminated array');
    }
    if (ch === '"') {
      skipString();
      return;
    }
    // Literal (number, true, false, null)
    while (i < n && !' \t\r\n,}]'.includes(source[i]!)) {
      i += 1;
    }
  };
  parseValue(0);
}

function assertFiniteJSONNumbers(value: unknown): void {
  if (typeof value === 'number') {
    if (!Number.isFinite(value)) throw new SyntaxError('Non-finite JSON number');
    return;
  }
  if (Array.isArray(value)) {
    for (const item of value) assertFiniteJSONNumbers(item);
    return;
  }
  if (isRecord(value)) {
    for (const v of Object.values(value)) assertFiniteJSONNumbers(v);
  }
}

export function parseStrictJSON(raw: Uint8Array, phase = 'response'): unknown {
  let text: string;
  try {
    text = textDecoder.decode(raw);
    assertNoDuplicateJSONKeys(text);
    const parsed = JSON.parse(text) as unknown;
    assertFiniteJSONNumbers(parsed);
    return parsed;
  } catch (err) {
    throw new ResponseError('Malformed JSON response; completion unknown', { phase, cause: err });
  }
}

export function sanitizeErrorCode(raw: unknown): string {
  return isString(raw) && ERROR_CODE_RE.test(raw) ? raw : 'HTTP_ERROR';
}

/** Keep text from a gateway to one bounded line without control characters. */
export function sanitizeServerText(raw: string, maxLen = 500): string {
  return raw.replace(/[\x00-\x1f\x7f-\x9f]+/g, ' ').trim().slice(0, maxLen);
}

export function parseRetryAfter(
  headerValue: string | null,
  bodyRetryAfter?: string | null,
  nowMs = Date.now()
): { seconds: number | null; raw: string | null } {
  for (const candidate of [headerValue, bodyRetryAfter ?? null]) {
    if (!candidate) continue;
    const trimmed = candidate.trim();
    if (!trimmed) continue;
    if (INT_SECONDS_RE.test(trimmed)) {
      return { seconds: Number(trimmed), raw: trimmed };
    }
    if (/^[A-Za-z]{3,9}[, ]/.test(trimmed)) {
      const parsed = Date.parse(trimmed);
      if (Number.isFinite(parsed)) {
        return { seconds: Math.max(0, (parsed - nowMs) / 1000), raw: trimmed };
      }
    }
  }
  return { seconds: null, raw: headerValue?.trim() || null };
}

function nonNegativeIntHeader(headers: Headers, name: string): number | undefined {
  const raw = headers.get(name)?.trim();
  if (!raw || !/^\d+$/.test(raw)) return undefined;
  const num = Number(raw);
  return Number.isSafeInteger(num) ? num : undefined;
}

export function sanitizeRequestId(raw: string | null, maxLen = 200): string | null {
  if (!isString(raw)) return null;
  const trimmed = raw.trim();
  if (!trimmed || /[\x00-\x1f\x7f]/.test(trimmed)) return null;
  return trimmed.slice(0, maxLen);
}

export function parseResponseMeta(
  headers: Headers,
  bodyRetryAfter?: string | null
): ResponseMeta {
  const qLimit = nonNegativeIntHeader(headers, 'x-quota-limit');
  const qRemaining = nonNegativeIntHeader(headers, 'x-quota-remaining');
  const qReset = nonNegativeIntHeader(headers, 'x-quota-reset');
  const qUsed = nonNegativeIntHeader(headers, 'x-quota-used');
  const quota: QuotaInfo = {
    limit: qLimit,
    remaining: qRemaining,
    resetAt: qReset,
    used: qUsed,
    present:
      qLimit !== undefined ||
      qRemaining !== undefined ||
      qReset !== undefined ||
      qUsed !== undefined,
  };
  const rLimit = nonNegativeIntHeader(headers, 'x-ratelimit-limit');
  const rRemaining = nonNegativeIntHeader(headers, 'x-ratelimit-remaining');
  const rReset = nonNegativeIntHeader(headers, 'x-ratelimit-reset');
  const rateLimit: RateLimitInfo = {
    limit: rLimit,
    remaining: rRemaining,
    resetAt: rReset,
    present: rLimit !== undefined || rRemaining !== undefined || rReset !== undefined,
  };
  const retry = parseRetryAfter(headers.get('retry-after'), bodyRetryAfter);
  return {
    requestId: sanitizeRequestId(headers.get('x-request-id')),
    accountRequestId: sanitizeRequestId(headers.get('x-account-request-id')),
    retryAfter: retry.seconds,
    retryAfterRaw: retry.raw,
    quota,
    rateLimit,
  };
}

/** A status or mode from the server: any non-empty string, so that a newer server stays readable. */
function isOpenEnum(value: unknown): value is string {
  return isString(value) && value !== '';
}

function parseInstallHint(raw: unknown, phase: string): InstallHint | undefined {
  if (raw === undefined || raw === null) return undefined;
  if (!isRecord(raw) || !isRecord(raw.api_request) || !isString(raw.api_request.manager) || !Array.isArray(raw.api_request.packages)) {
    throw new ResponseError('Malformed install_hint', { phase });
  }
  if (!raw.api_request.packages.every(isString)) {
    throw new ResponseError('Malformed install_hint.api_request.packages', { phase });
  }
  return {
    package: isString(raw.package) ? raw.package : '',
    manager: isString(raw.manager) ? raw.manager : '',
    curl_example: isString(raw.curl_example) ? raw.curl_example : '',
    api_request: {
      manager: raw.api_request.manager,
      packages: raw.api_request.packages,
    },
    note: isString(raw.note) ? raw.note : '',
  };
}

export function parseExecutionResult(
  value: unknown,
  meta: ResponseMeta,
  phase = 'execute',
  required: ReadonlyArray<'id' | 'language'> = ['id', 'language']
): ExecutionResult {
  if (!isRecord(value)) throw new ResponseError('Malformed execution response', { phase });
  if (!isOpenEnum(value.status)) {
    throw new ResponseError('Malformed execution status', { phase });
  }
  if (!isSafeInt(value.exit_code)) {
    throw new ResponseError('Malformed execution exit_code', { phase });
  }
  const { stdout, stderr } = value;
  if (!isString(stdout) || !isString(stderr)) {
    throw new ResponseError('Malformed execution output', { phase });
  }
  if (value.truncated !== undefined && typeof value.truncated !== 'boolean') {
    throw new ResponseError('Malformed execution truncated flag', { phase });
  }
  for (const key of ['execution_time_ms', 'memory_used_kb', 'timeout'] as const) {
    if (value[key] !== undefined && (!isSafeInt(value[key]) || (value[key] as number) < 0)) {
      throw new ResponseError(`Malformed execution ${key}`, { phase });
    }
  }
  if ((value.id !== undefined && !isString(value.id)) || !required.every((key) => isString(value[key]) && value[key])) {
    throw new ResponseError('Malformed execution envelope fields', { phase });
  }
  const { status, exit_code: exitCode } = value;
  return {
    id: value.id ?? '',
    status,
    language: isString(value.language) ? value.language : '',
    stdout,
    stderr,
    exit_code: exitCode,
    execution_time_ms: isSafeInt(value.execution_time_ms) ? value.execution_time_ms : 0,
    memory_used_kb: isSafeInt(value.memory_used_kb) ? value.memory_used_kb : undefined,
    timeout: isSafeInt(value.timeout) ? value.timeout : undefined,
    created_at: isString(value.created_at) ? value.created_at : undefined,
    truncated: typeof value.truncated === 'boolean' ? value.truncated : undefined,
    install_hint: parseInstallHint(value.install_hint, phase),
    ok: status === 'completed' && exitCode === 0,
    meta,
  };
}

export function parseBatchResult(
  value: unknown,
  expectedCount: number,
  meta: ResponseMeta
): BatchResult {
  if (
    !isRecord(value) ||
    !Array.isArray(value.results) ||
    !isSafeInt(value.total) ||
    !isSafeInt(value.completed) ||
    !isSafeInt(value.failed) ||
    value.total < 0 ||
    value.completed < 0 ||
    value.failed < 0 ||
    value.total !== expectedCount ||
    value.total !== value.results.length ||
    value.completed + value.failed !== value.total
  ) {
    throw new ResponseError('Malformed batch response', { phase: 'batch' });
  }
  return {
    // An item that the server has no result for has an empty id.
    results: value.results.map((item) => parseExecutionResult(item, meta, 'batch', ['language'])),
    total: value.total,
    completed: value.completed,
    failed: value.failed,
    meta,
  };
}

export function parseLanguageList(value: unknown, meta: ResponseMeta): LanguageList {
  if (!isRecord(value) || !Array.isArray(value.languages)) {
    throw new ResponseError('Malformed languages response', { phase: 'languages' });
  }
  const languages: LanguageInfo[] = value.languages.map((item) => {
    if (!isRecord(item) || !isString(item.id) || !isString(item.name) || !isString(item.version)) {
      throw new ResponseError('Malformed language entry', { phase: 'languages' });
    }
    if (item.aliases !== undefined && (!Array.isArray(item.aliases) || !item.aliases.every(isString))) {
      throw new ResponseError('Malformed language aliases', { phase: 'languages' });
    }
    return {
      id: item.id,
      name: item.name,
      version: item.version,
      aliases: item.aliases as string[] | undefined,
      file_extension: isString(item.file_extension) ? item.file_extension : undefined,
      example: isString(item.example) ? item.example : undefined,
    };
  });
  return { languages, meta };
}

export function parseHealthStatus(value: unknown, meta: ResponseMeta): HealthStatus {
  if (!isRecord(value) || !isString(value.status) || !isString(value.version)) {
    throw new ResponseError('Malformed health response', { phase: 'health' });
  }
  const uptime = value.uptime_seconds ?? 0;
  if (!isSafeInt(uptime) || uptime < 0) {
    throw new ResponseError('Malformed health uptime_seconds', { phase: 'health' });
  }
  return {
    status: value.status,
    version: value.version,
    docker: isString(value.docker) ? value.docker : '',
    redis: isString(value.redis) ? value.redis : '',
    managed_https_egress: isString(value.managed_https_egress) ? value.managed_https_egress : '',
    uptime_seconds: uptime,
    meta,
  };
}

export function parseCallerCapabilities(value: unknown, meta: ResponseMeta): CallerCapabilities {
  if (
    !isRecord(value) ||
    !isString(value.channel) ||
    !isString(value.billing_channel) ||
    !isString(value.tier) ||
    !Array.isArray(value.languages) ||
    !value.languages.every(isString) ||
    !isRecord(value.limits) ||
    !isRecord(value.quota) ||
    typeof value.quota.known !== 'boolean' ||
    !isRecord(value.billing_rules)
  ) {
    throw new ResponseError('Malformed /v1/me response', { phase: 'me' });
  }
  const lim = value.limits;
  const limInt = (key: string): number => {
    const rawVal = lim[key];
    if (rawVal === undefined) return 0;
    if (!isSafeInt(rawVal) || rawVal < 0) {
      throw new ResponseError(`Malformed /v1/me limits.${key}`, { phase: 'me' });
    }
    return rawVal;
  };
  const limBool = (key: string): boolean => {
    const rawVal = lim[key];
    if (rawVal === undefined) return false;
    if (typeof rawVal !== 'boolean') {
      throw new ResponseError(`Malformed /v1/me limits.${key}`, { phase: 'me' });
    }
    return rawVal;
  };
  const limits: CallerLimits = {
    sync_timeout_max_seconds: limInt('sync_timeout_max_seconds'),
    async_timeout_max_seconds: limInt('async_timeout_max_seconds'),
    max_batch_items: limInt('max_batch_items'),
    max_code_size_bytes: limInt('max_code_size_bytes'),
    max_stdin_size_bytes: limInt('max_stdin_size_bytes'),
    max_request_body_bytes: limInt('max_request_body_bytes'),
    max_output_size_bytes: limInt('max_output_size_bytes'),
    sessions_enabled: limBool('sessions_enabled'),
    max_concurrent_sessions: limInt('max_concurrent_sessions'),
    session_idle_ttl_max_seconds: limInt('session_idle_ttl_max_seconds'),
    session_files_enabled: limBool('session_files_enabled'),
    session_max_file_bytes: limInt('session_max_file_bytes'),
    session_max_total_file_bytes: limInt('session_max_total_file_bytes'),
    package_install_enabled: limBool('package_install_enabled'),
    network_enabled: limBool('network_enabled'),
    network_allowed_domains_enabled: limBool('network_allowed_domains_enabled'),
    network_max_domain_rules: limInt('network_max_domain_rules'),
    async_enabled: limBool('async_enabled'),
  };
  const quota: CallerQuota = {
    known: value.quota.known,
    limit: isSafeInt(value.quota.limit) ? value.quota.limit : undefined,
    used: isSafeInt(value.quota.used) ? value.quota.used : undefined,
    remaining: isSafeInt(value.quota.remaining) ? value.quota.remaining : undefined,
    reset_at: isString(value.quota.reset_at) ? value.quota.reset_at : undefined,
  };
  const billingRules: Record<string, string> = {};
  for (const [k, v] of Object.entries(value.billing_rules)) {
    billingRules[k] = String(v);
  }
  return {
    channel: value.channel,
    billing_channel: value.billing_channel,
    tier: value.tier,
    languages: value.languages,
    limits,
    quota,
    billing_rules: billingRules,
    meta,
  };
}

export function parsePackageCatalog(value: unknown, meta: ResponseMeta): PackageCatalog {
  if (
    !isRecord(value) ||
    !Array.isArray(value.packages) ||
    !isSafeInt(value.total) ||
    !isSafeInt(value.returned) ||
    typeof value.truncated !== 'boolean' ||
    !isRecord(value.coverage) ||
    typeof value.coverage.preinstalled_manifest !== 'boolean' ||
    typeof value.coverage.curated_allowlist !== 'boolean'
  ) {
    throw new ResponseError('Malformed /v1/packages response', { phase: 'packages' });
  }
  const packages: CatalogPackage[] = value.packages.map((p) => {
    if (!isRecord(p) || !isString(p.name) || !isString(p.language) || !isString(p.manager) || !isString(p.source)) {
      throw new ResponseError('Malformed package catalog entry', { phase: 'packages' });
    }
    return {
      name: p.name,
      version: isString(p.version) ? p.version : undefined,
      language: p.language,
      manager: p.manager,
      source: p.source,
    };
  });
  return {
    packages,
    total: value.total,
    returned: value.returned,
    truncated: value.truncated,
    coverage: {
      preinstalled_manifest: value.coverage.preinstalled_manifest,
      curated_allowlist: value.coverage.curated_allowlist,
      note: isString(value.coverage.note) ? value.coverage.note : undefined,
    },
    meta,
  };
}

export function parseAsyncSubmission(
  value: unknown,
  meta: ResponseMeta,
  expectedOrigin?: string
): AsyncSubmission {
  if (!isRecord(value)) {
    throw new ResponseError('Malformed async submission; completion unknown', { phase: 'submit' });
  }
  const jobId = knownIdentifier(value.job_id);
  if (!jobId) {
    throw new ResponseError('Malformed async submission identifier; completion unknown', { phase: 'submit' });
  }
  if (!isOpenEnum(value.status)) {
    throw new ResponseError('Malformed async submission status; completion unknown', {
      phase: 'submit',
      knownJobId: jobId,
    });
  }
  const expectedPath = `/v1/executions/${jobId}`;
  const rawPoll = value.poll_url;
  if (!isString(rawPoll) || !rawPoll || /[\x00-\x1f\x7f]/.test(rawPoll)) {
    throw new ResponseError('Malformed async poll_url; completion unknown', {
      phase: 'submit',
      knownJobId: jobId,
    });
  }
  if (rawPoll !== expectedPath) {
    const baseOrigin = expectedOrigin ?? DEFAULT_DIRECT_BASE_URL;
    let valid = false;
    try {
      const hasSchemeOrNetloc = /^[A-Za-z][A-Za-z0-9+.-]*:/.test(rawPoll) || rawPoll.startsWith('//');
      if (!hasSchemeOrNetloc || expectedOrigin !== undefined) {
        const resolved = new URL(rawPoll, `${baseOrigin}/v1/execute`);
        const expected = new URL(baseOrigin);
        valid =
          !resolved.username &&
          !resolved.password &&
          !resolved.search &&
          !resolved.hash &&
          resolved.origin === expected.origin &&
          resolved.pathname === expectedPath;
      }
    } catch {
      valid = false;
    }
    if (!valid) {
      throw new ResponseError('Malformed async poll_url; completion unknown', {
        phase: 'submit',
        knownJobId: jobId,
      });
    }
  }
  return { job_id: jobId, status: value.status, poll_url: expectedPath, meta };
}

const TERMINAL_JOB_STATUSES = new Set<string>(['succeeded', 'failed', 'timeout', 'cancelled']);

export function parseAsyncJob(
  value: unknown,
  expectedJobId: string,
  meta: ResponseMeta
): AsyncJob {
  if (
    !isRecord(value) ||
    value.job_id !== expectedJobId ||
    !isOpenEnum(value.status)
  ) {
    throw new ResponseError('Malformed async job response', {
      phase: 'poll',
      knownJobId: expectedJobId,
    });
  }
  const result =
    value.result !== undefined && value.result !== null
      ? parseExecutionResult(value.result, meta, 'poll', [])
      : undefined;
  const errorCode = isString(value.error_code) ? value.error_code : undefined;
  const errorMsg = isString(value.error) ? value.error : undefined;
  if (value.status === 'succeeded' && result === undefined) {
    throw new ResponseError('Successful job lacks result', {
      phase: 'poll',
      knownJobId: expectedJobId,
    });
  }
  if ((value.status === 'failed' || value.status === 'timeout') && result === undefined && !(errorCode && errorMsg)) {
    throw new ResponseError('Failed job lacks diagnostics', {
      phase: 'poll',
      knownJobId: expectedJobId,
    });
  }
  return {
    job_id: expectedJobId,
    status: value.status,
    language: isString(value.language) ? value.language : undefined,
    result,
    error_code: errorCode,
    error: errorMsg,
    submitted_at: isString(value.submitted_at) ? value.submitted_at : undefined,
    started_at: isString(value.started_at) ? value.started_at : undefined,
    finished_at: isString(value.finished_at) ? value.finished_at : undefined,
    request_id: isString(value.request_id) ? value.request_id : undefined,
    is_terminal: TERMINAL_JOB_STATUSES.has(value.status),
    meta,
  };
}

export function parseSessionInfo(
  value: unknown,
  meta: ResponseMeta,
  phase = 'session',
  requireStatus = false
): SessionInfo {
  const knownId = isRecord(value) ? knownIdentifier(value.id) : undefined;
  if (
    !isRecord(value) ||
    !knownId ||
    !isString(value.language) ||
    !isString(value.created_at) ||
    !isString(value.expires_at) ||
    !isSafeInt(value.idle_ttl) ||
    value.idle_ttl <= 0
  ) {
    throw new ResponseError('Malformed session response; completion unknown', {
      phase,
      knownSessionId: knownId,
    });
  }
  const { status, interpreter_mode: mode } = value;
  if ((requireStatus || status !== undefined) && !isOpenEnum(status)) {
    throw new ResponseError('Malformed session status', { phase, knownSessionId: knownId });
  }
  if (mode !== undefined && !isOpenEnum(mode)) {
    throw new ResponseError('Malformed session interpreter_mode', { phase, knownSessionId: knownId });
  }
  if (
    value.remaining_ttl_seconds !== undefined &&
    (!isSafeInt(value.remaining_ttl_seconds) || value.remaining_ttl_seconds < 0)
  ) {
    throw new ResponseError('Malformed session remaining_ttl_seconds', {
      phase,
      knownSessionId: knownId,
    });
  }
  return {
    id: knownId,
    language: value.language,
    idle_ttl: value.idle_ttl,
    created_at: value.created_at,
    expires_at: value.expires_at,
    status: status as string | undefined,
    last_used_at: isString(value.last_used_at) ? value.last_used_at : undefined,
    remaining_ttl_seconds: isSafeInt(value.remaining_ttl_seconds)
      ? value.remaining_ttl_seconds
      : undefined,
    interpreter_mode: mode,
    effective_interpreter_mode: mode ?? 'fresh',
    meta,
  };
}

export function parseSessionList(value: unknown, meta: ResponseMeta): SessionList {
  if (!isRecord(value) || !Array.isArray(value.sessions) || !isSafeInt(value.total) || value.total < 0) {
    throw new ResponseError('Malformed session list response', { phase: 'session_list' });
  }
  return {
    sessions: value.sessions.map((item) => parseSessionInfo(item, meta, 'session_list', true)),
    total: value.total,
    meta,
  };
}

export function parseSessionResult(
  value: unknown,
  expectedSessionId: string,
  meta: ResponseMeta
): SessionResult {
  if (!isRecord(value) || value.session_id !== expectedSessionId) {
    throw new ResponseError('Mismatched or malformed session execution result', {
      phase: 'session_execute',
      knownSessionId: expectedSessionId,
    });
  }
  if (value.kernel_restarted !== undefined && typeof value.kernel_restarted !== 'boolean') {
    throw new ResponseError('Malformed kernel_restarted flag', {
      phase: 'session_execute',
      knownSessionId: expectedSessionId,
    });
  }
  const base = parseExecutionResult(value, meta, 'session_execute', []);
  const expiresAt = isString(value.expires_at) ? value.expires_at : '';
  return {
    session_id: expectedSessionId,
    status: base.status,
    stdout: base.stdout,
    stderr: base.stderr,
    exit_code: base.exit_code,
    execution_time_ms: base.execution_time_ms,
    memory_used_kb: base.memory_used_kb,
    timeout: base.timeout,
    expires_at: expiresAt,
    truncated: base.truncated,
    install_hint: base.install_hint,
    kernel_restarted: value.kernel_restarted === true,
    ok: base.ok,
    meta,
  };
}

export function parseSessionFileList(
  value: unknown,
  expectedSessionId: string,
  meta: ResponseMeta
): SessionFileList {
  if (
    !isRecord(value) ||
    value.session_id !== expectedSessionId ||
    !Array.isArray(value.files) ||
    !isSafeInt(value.total) ||
    !isSafeInt(value.total_bytes) ||
    typeof value.truncated !== 'boolean'
  ) {
    throw new ResponseError('Malformed session file list response', {
      phase: 'files_list',
      knownSessionId: expectedSessionId,
    });
  }
  const files: SessionFileInfo[] = value.files.map((item) => {
    if (
      !isRecord(item) ||
      !isString(item.path) ||
      !isSafeInt(item.size_bytes) ||
      item.size_bytes < 0 ||
      !isString(item.content_type)
    ) {
      throw new ResponseError('Malformed session file entry', {
        phase: 'files_list',
        knownSessionId: expectedSessionId,
      });
    }
    let safePath: string;
    try {
      safePath = cleanSessionFilePath(item.path);
    } catch (err) {
      throw new ResponseError('Malformed session file path', {
        phase: 'files_list',
        knownSessionId: expectedSessionId,
        cause: err,
      });
    }
    return {
      path: safePath,
      size_bytes: item.size_bytes,
      content_type: item.content_type,
      modified_at: isString(item.modified_at) ? item.modified_at : undefined,
    };
  });
  return {
    session_id: expectedSessionId,
    files,
    total: value.total,
    total_bytes: value.total_bytes,
    truncated: value.truncated,
    meta,
  };
}

export function parseSessionFileUpload(
  value: unknown,
  expectedSessionId: string,
  meta: ResponseMeta
): SessionFileUpload {
  if (
    !isRecord(value) ||
    !isString(value.path) ||
    !isSafeInt(value.size_bytes) ||
    value.size_bytes < 0 ||
    !isSafeInt(value.total_bytes) ||
    value.total_bytes < 0 ||
    !isString(value.content_type)
  ) {
    throw new ResponseError('Malformed file upload response', {
      phase: 'file_upload',
      knownSessionId: expectedSessionId,
    });
  }
  let safePath: string;
  try {
    safePath = cleanSessionFilePath(value.path);
  } catch (err) {
    throw new ResponseError('Malformed file upload path', {
      phase: 'file_upload',
      knownSessionId: expectedSessionId,
      cause: err,
    });
  }
  return {
    path: safePath,
    size_bytes: value.size_bytes,
    total_bytes: value.total_bytes,
    content_type: value.content_type,
    modified_at: isString(value.modified_at) ? value.modified_at : undefined,
    meta,
  };
}

export function parseInstallResult(
  value: unknown,
  expectedSessionId: string,
  expectedManager: string,
  meta: ResponseMeta
): InstallResult {
  if (
    !isRecord(value) ||
    value.session_id !== expectedSessionId ||
    value.manager !== expectedManager ||
    !isOpenEnum(value.status) ||
    !Array.isArray(value.installed) ||
    !Array.isArray(value.skipped)
  ) {
    throw new ResponseError('Malformed install response', {
      phase: 'install',
      knownSessionId: expectedSessionId,
    });
  }
  const installed: InstalledPackage[] = value.installed.map((p) => {
    if (!isRecord(p) || !isString(p.name) || !isString(p.version) || !isString(p.source)) {
      throw new ResponseError('Malformed installed package item', {
        phase: 'install',
        knownSessionId: expectedSessionId,
      });
    }
    return { name: p.name, version: p.version, source: p.source };
  });
  const skipped: SkippedPackage[] = value.skipped.map((p) => {
    if (!isRecord(p) || !isString(p.name) || !isString(p.reason)) {
      throw new ResponseError('Malformed skipped package item', {
        phase: 'install',
        knownSessionId: expectedSessionId,
      });
    }
    return {
      name: p.name,
      reason: p.reason,
      spec: isString(p.spec) ? p.spec : undefined,
      detail: isString(p.detail) ? p.detail : undefined,
      suggested_name: isString(p.suggested_name) ? p.suggested_name : undefined,
    };
  });
  return {
    session_id: expectedSessionId,
    manager: expectedManager,
    status: value.status,
    installed,
    skipped,
    execution_time_ms: isSafeInt(value.execution_time_ms) ? value.execution_time_ms : 0,
    cache_hit_rate: typeof value.cache_hit_rate === 'number' && Number.isFinite(value.cache_hit_rate)
      ? value.cache_hit_rate
      : 0,
    meta,
  };
}

export function parseStreamResult(value: unknown): StreamResult {
  if (
    !isRecord(value) ||
    !isOpenEnum(value.status) ||
    !isSafeInt(value.exit_code) ||
    (value.truncated !== undefined && typeof value.truncated !== 'boolean')
  ) {
    throw new ResponseError('Malformed SSE result event', { phase: 'stream' });
  }
  return {
    status: value.status,
    exit_code: value.exit_code,
    execution_time_ms: isSafeInt(value.execution_time_ms) ? value.execution_time_ms : undefined,
    timeout: isSafeInt(value.timeout) ? value.timeout : undefined,
    truncated: typeof value.truncated === 'boolean' ? value.truncated : undefined,
    ok: value.status === 'completed' && value.exit_code === 0,
  };
}
