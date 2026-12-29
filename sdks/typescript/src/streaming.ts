/** Bounded Server-Sent Events (SSE) parser and streaming execution helper. */

import { APIError, InvalidRequestError, ResponseError, UnknownOutcomeError, makeAPIError } from './errors.js';
import type { ResponseMeta, StreamOptions, StreamOutcome } from './types.js';
import { FetchTransport, UserCallbackError, interrupted, runUserCallback } from './transport.js';
import {
  MAX_REQUEST_BODY_BYTES,
  isRecord,
  isString,
  parseResponseMeta,
  parseStreamResult,
  parseStrictJSON,
  sanitizeErrorCode,
} from './validation.js';

// The server caps raw output at 1 MiB per stream. An invalid byte arrives as a 3-byte U+FFFD, and
// every output line can be an event of its own, so the limits leave room for both.
export const DEFAULT_MAX_STREAM_OUTPUT_BYTES = 4 * 1024 * 1024;
export const DEFAULT_MAX_STREAM_WIRE_BYTES = 48 * 1024 * 1024;

const encoder = new TextEncoder();

function streamOutcome(fields: Omit<StreamOutcome, 'ok' | 'throwIfError'>): StreamOutcome {
  return {
    ...fields,
    ok: fields.result?.ok ?? false,
    throwIfError(): void {
      if (fields.error) throw fields.error;
    },
  };
}

export async function streamExecute(
  transport: FetchTransport,
  body: Record<string, unknown>,
  options: StreamOptions = {}
): Promise<StreamOutcome> {
  const maxOutputBytes = options.maxOutputBytes ?? DEFAULT_MAX_STREAM_OUTPUT_BYTES;
  const maxWireBytes = options.maxWireBytes ?? DEFAULT_MAX_STREAM_WIRE_BYTES;
  if (!Number.isSafeInteger(maxOutputBytes) || maxOutputBytes < 1) {
    throw new InvalidRequestError('maxOutputBytes must be a positive integer');
  }
  if (!Number.isSafeInteger(maxWireBytes) || maxWireBytes < 1024) {
    throw new InvalidRequestError('maxWireBytes must be an integer >= 1024');
  }

  const encoded = JSON.stringify(body, (_k, v) => {
    if (typeof v === 'number' && !Number.isFinite(v)) {
      throw new InvalidRequestError('Request body contains non-finite numbers');
    }
    return v as unknown;
  });
  if (encoder.encode(encoded).byteLength > MAX_REQUEST_BODY_BYTES) {
    throw new InvalidRequestError('Encoded request exceeds the shared 2 MiB HTTP envelope');
  }

  const out: { stdout: string; stderr: string } = { stdout: '', stderr: '' };
  const outBytes: { stdout: number; stderr: number } = { stdout: 0, stderr: 0 };
  let meta: ResponseMeta | undefined;
  let incompleteCode = 'MALFORMED_EVENT';
  const incomplete = (code: string, cause?: unknown): ResponseError => {
    incompleteCode = code;
    return new ResponseError(`Stream incomplete: ${code}; completion unknown`, { phase: 'stream', cause });
  };

  try {
    return await transport.withResponse(
      'POST',
      '/v1/execute/stream',
      { body: encoded, contentType: 'application/json', accept: 'text/event-stream' },
      {
        signal: options.signal,
        timeoutMs: options.timeoutMs,
        idempotencyKey: options.idempotencyKey,
        phase: 'stream',
      },
      async (response, signal, makeAbortError) => {
        meta = parseResponseMeta(response.headers);
        const ct = response.headers.get('content-type')?.split(';')[0]?.trim().toLowerCase();
        if (ct !== 'text/event-stream' || !response.body) {
          throw incomplete('EXPECTED_EVENT_STREAM');
        }

        const reader = response.body.getReader();
        const decoder = new TextDecoder('utf-8', { fatal: true });
        let pending = '';
        let eventName = 'message';
        let dataLines: string[] = [];
        let wireUsed = 0;

        const processFrame = async (): Promise<StreamOutcome | null> => {
          if (!dataLines.length) {
            eventName = 'message';
            return null;
          }
          const name = eventName;
          const payloadText = dataLines.join('\n');
          eventName = 'message';
          dataLines = [];
          // Skip events of a newer server before looking at their data, which may not be JSON.
          if (name !== 'stdout' && name !== 'stderr' && name !== 'result' && name !== 'error') return null;
          const parsed = parseStrictJSON(encoder.encode(payloadText), 'stream');
          if (name === 'stdout' || name === 'stderr') {
            if (!isRecord(parsed) || !isString(parsed.data)) {
              throw incomplete('MALFORMED_OUTPUT');
            }
            const pieceBytes = encoder.encode(parsed.data);
            if (outBytes[name] + pieceBytes.byteLength > maxOutputBytes) {
              const keep = maxOutputBytes - outBytes[name];
              if (keep > 0) {
                out[name] += new TextDecoder('utf-8', { ignoreBOM: true }).decode(
                  pieceBytes.slice(0, keep),
                  { stream: true }
                );
                outBytes[name] = maxOutputBytes;
              }
              throw incomplete('OUTPUT_BYTE_BUDGET');
            }
            out[name] += parsed.data;
            outBytes[name] += pieceBytes.byteLength;
            const callback = name === 'stdout' ? options.onStdout : options.onStderr;
            if (callback) await interrupted(runUserCallback(callback, parsed.data), signal, makeAbortError);
            return null;
          }
          if (name === 'result') {
            return streamOutcome({ kind: 'stream_result', ...out, result: parseStreamResult(parsed), meta });
          }
          const code = isRecord(parsed) && isString(parsed.code) ? parsed.code : undefined;
          const message = isRecord(parsed) && isString(parsed.message) ? parsed.message : undefined;
          return streamOutcome({
            kind: 'stream_error',
            ...out,
            error_code: code,
            error_message: message,
            error: makeAPIError(response.status, sanitizeErrorCode(code), {
              message,
              requestId: meta?.requestId,
              accountRequestId: meta?.accountRequestId,
              meta,
            }),
            meta,
          });
        };

        try {
          while (true) {
            const { value, done } = await interrupted(reader.read(), signal, makeAbortError);
            if (done) {
              try {
                pending += decoder.decode();
              } catch (err) {
                throw incomplete('MALFORMED_STREAM_UTF8', err);
              }
            } else {
              wireUsed += value.byteLength;
              if (wireUsed > maxWireBytes) {
                throw incomplete('STREAM_BYTE_BUDGET');
              }
              try {
                pending += decoder.decode(value, { stream: true });
              } catch (err) {
                throw incomplete('MALFORMED_STREAM_UTF8', err);
              }
            }

            while (true) {
              const match = /[\r\n]/.exec(pending);
              if (!match) break;
              if (pending[match.index] === '\r' && match.index === pending.length - 1 && !done) break;
              const idx = match.index;
              const line = pending.slice(0, idx);
              pending = pending.slice(idx + (pending.slice(idx, idx + 2) === '\r\n' ? 2 : 1));
              if (line === '') {
                const outcome = await processFrame();
                if (outcome !== null) return outcome;
              } else if (!line.startsWith(':')) {
                const colon = line.indexOf(':');
                const field = colon < 0 ? line : line.slice(0, colon);
                const val = colon < 0 ? '' : line.slice(colon + 1).replace(/^ /, '');
                if (field === 'event') eventName = val;
                else if (field === 'data') dataLines.push(val);
              }
            }

            if (done) break;
          }
          throw incomplete('MISSING_FINAL_RESULT');
        } finally {
          void reader.cancel().catch(() => {});
          reader.releaseLock();
        }
      }
    );
  } catch (err) {
    if (err instanceof UserCallbackError) throw err.original;
    if (err instanceof APIError) {
      return streamOutcome({
        kind: 'api_error',
        ...out,
        error_code: err.code,
        error_message: err.serverMessage || undefined,
        error: err,
        meta: err.meta,
      });
    }
    if (err instanceof ResponseError) {
      return streamOutcome({ kind: 'stream_incomplete', ...out, error_code: incompleteCode, error: err, meta });
    }
    if (err instanceof UnknownOutcomeError) {
      return streamOutcome({ kind: err.dispatched ? 'stream_completion_unknown' : 'not_dispatched', ...out, error: err, meta });
    }
    throw err;
  }
}
