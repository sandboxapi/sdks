/** Managed session handle supporting explicit close(), withSession(), and Symbol.asyncDispose. */

import { NotFoundError } from './errors.js';
import type {
  CleanupStatus,
  InstallRequest,
  InstallResult,
  RequestOptions,
  SessionExecuteRequest,
  SessionFileDownload,
  SessionFileList,
  SessionFileUpload,
  SessionInfo,
  SessionResult,
  UploadFileOptions,
} from './types.js';
import { validatePositiveBudget } from './validation.js';
import type { SandboxAPI } from './client.js';

/**
 * Adds `[Symbol.asyncDispose]` typing when the consumer's TypeScript `lib` includes
 * `ESNext.Disposable`, while staying strictly ES2022-compatible without `skipLibCheck`.
 */
export type AsyncDisposableProtocol = SymbolConstructor extends {
  readonly asyncDispose: infer S extends symbol;
}
  ? { [K in S]: () => Promise<void> }
  : Record<never, never>;

export type ManagedSessionHandle = SessionHandle & AsyncDisposableProtocol;

/** Send one unmetered DELETE and report how sure we are that the session is gone. Never throws. */
export async function tryCloseSession(
  client: SandboxAPI,
  sessionId: string,
  timeoutMs: number
): Promise<CleanupStatus> {
  try {
    await client.closeSession(sessionId, { timeoutMs });
    return 'closed';
  } catch (err) {
    const gone = err instanceof NotFoundError && (err.code === 'SESSION_NOT_FOUND' || err.status === 410);
    return gone ? 'already_expired' : 'unconfirmed';
  }
}

export class SessionHandle {
  static {
    const asyncDisposeSymbol = (Symbol as { readonly asyncDispose?: symbol }).asyncDispose;
    if (typeof asyncDisposeSymbol === 'symbol') {
      Object.defineProperty(SessionHandle.prototype, asyncDisposeSymbol, {
        value: async function asyncDispose(this: SessionHandle): Promise<void> {
          await this.close();
        },
        configurable: true,
        writable: true,
      });
    }
  }

  readonly id: string;
  info: SessionInfo;
  cleanupStatus: CleanupStatus | null = null;

  readonly #client: SandboxAPI;
  readonly #onKernelRestart?: (result: SessionResult) => unknown;
  readonly #closeTimeoutMs: number;
  #closePromise: Promise<CleanupStatus> | null = null;

  constructor(
    client: SandboxAPI,
    info: SessionInfo,
    options: { onKernelRestart?: (result: SessionResult) => unknown; closeTimeoutMs?: number } = {}
  ) {
    this.#client = client;
    this.info = info;
    this.id = info.id;
    this.#onKernelRestart = options.onKernelRestart;
    this.#closeTimeoutMs = validatePositiveBudget(options.closeTimeoutMs ?? 5000);
  }

  async execute(
    request: string | SessionExecuteRequest,
    options: RequestOptions & { onKernelRestart?: (result: SessionResult) => unknown } = {}
  ): Promise<SessionResult> {
    const body: SessionExecuteRequest = typeof request === 'string' ? { code: request } : request;
    return this.#client.sessionExecute(this.id, body, {
      signal: options.signal,
      timeoutMs: options.timeoutMs,
      idempotencyKey: options.idempotencyKey,
      onKernelRestart: options.onKernelRestart ?? this.#onKernelRestart,
    });
  }

  async status(options: RequestOptions = {}): Promise<SessionInfo> {
    const latest = await this.#client.getSession(this.id, options);
    this.info = latest;
    return latest;
  }

  async install(request: InstallRequest, options: RequestOptions = {}): Promise<InstallResult> {
    return this.#client.installPackages(this.id, request, options);
  }

  async listFiles(options: RequestOptions = {}): Promise<SessionFileList> {
    return this.#client.listSessionFiles(this.id, options);
  }

  async uploadFile(
    remotePath: string,
    data: Uint8Array | string,
    options: UploadFileOptions = {}
  ): Promise<SessionFileUpload> {
    return this.#client.uploadSessionFile(this.id, remotePath, data, options);
  }

  async downloadFile(
    remotePath: string,
    options: RequestOptions = {}
  ): Promise<SessionFileDownload> {
    return this.#client.downloadSessionFile(this.id, remotePath, options);
  }

  async deleteFile(remotePath: string, options: RequestOptions = {}): Promise<void> {
    return this.#client.deleteSessionFile(this.id, remotePath, options);
  }

  /**
   * Close the session. Calls after a confirmed close ('closed' or 'already_expired') return at once.
   * After 'unconfirmed' the session may still hold a slot until its idle TTL: call close() again to retry.
   */
  async close(): Promise<CleanupStatus> {
    if (this.cleanupStatus === 'closed' || this.cleanupStatus === 'already_expired') {
      return this.cleanupStatus;
    }
    this.#closePromise ??= tryCloseSession(this.#client, this.id, this.#closeTimeoutMs).then((status) => {
      this.#closePromise = null;
      this.cleanupStatus = status;
      return status;
    });
    return this.#closePromise;
  }
}
