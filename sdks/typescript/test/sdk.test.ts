import { test, before, after, beforeEach } from 'node:test';
import assert from 'node:assert/strict';
import http from 'node:http';
import { createRequire } from 'node:module';

import {
  APIError,
  AuthenticationError,
  CancelledError,
  ConflictError,
  NotFoundError,
  PayloadTooLargeError,
  PermissionDeniedError,
  RateLimitError,
  ResponseError,
  SandboxAPI,
  ServiceUnavailableError,
  UnsupportedFeatureError,
  ValidationError,
  cleanSessionFilePath,
  isCompatibleServerVersion,
} from '../dist/esm/index.js';
import { parseAsyncSubmission, parseCallerCapabilities, parseResponseMeta } from '../dist/esm/validation.js';

const require = createRequire(import.meta.url);

interface Reply {
  status?: number;
  type?: string;
  headers?: Record<string, string>;
  body?: unknown;
  raw?: Buffer;
  chunks?: Buffer[];
  chunkDelayMs?: number;
  slowHeaders?: boolean;
}

interface RecordedRequest {
  method: string;
  url: string;
  headers: http.IncomingHttpHeaders;
  rawBody: Buffer;
  jsonBody: unknown;
}

const RESULT = {
  id: 'exec_fixture',
  language: 'python3',
  status: 'completed',
  stdout: '5050\n',
  stderr: '',
  exit_code: 0,
  execution_time_ms: 12,
  memory_used_kb: 8192,
  timeout: 10,
  created_at: '2026-12-06T12:00:00Z',
};

const SESSION_V43 = {
  id: 'sess_v43_1',
  language: 'python3',
  idle_ttl: 300,
  created_at: '2026-12-06T12:00:00Z',
  expires_at: '2026-12-06T12:05:00Z',
};

const SESSION_V44 = {
  ...SESSION_V43,
  id: 'sess_v44_1',
  interpreter_mode: 'persistent',
};

let server: http.Server;
let origin = '';
let requests: RecordedRequest[] = [];
let replies: Reply[] = [];

before(async () => {
  server = http.createServer((req, res) => {
    const chunks: Buffer[] = [];
    req.on('data', (c: Buffer) => chunks.push(c));
    req.on('end', () => {
      const rawBody = Buffer.concat(chunks);
      let jsonBody: unknown = undefined;
      if (rawBody.length > 0 && String(req.headers['content-type'] ?? '').startsWith('application/json')) {
        jsonBody = JSON.parse(rawBody.toString('utf8'));
      }
      requests.push({
        method: req.method ?? 'GET',
        url: req.url ?? '/',
        headers: req.headers,
        rawBody,
        jsonBody,
      });
      const reply = replies.shift() ?? {};
      if (reply.slowHeaders) {
        const timer = setTimeout(() => {
          if (!res.destroyed) {
            res.writeHead(200, { 'Content-Type': 'application/json' });
            res.end(JSON.stringify(RESULT));
          }
        }, 1500);
        res.on('close', () => clearTimeout(timer));
        return;
      }
      const status = reply.status ?? 200;
      const hdrs: Record<string, string> = { ...(reply.headers ?? {}) };
      if (reply.type) hdrs['Content-Type'] = reply.type;
      else if (status !== 204 && !hdrs['Content-Type']) hdrs['Content-Type'] = 'application/json';
      res.writeHead(status, hdrs);
      if (reply.chunks) {
        let idx = 0;
        const step = (): void => {
          if (res.destroyed || idx >= reply.chunks!.length) {
            if (!res.destroyed) res.end();
            return;
          }
          res.write(reply.chunks![idx++]);
          const delay = reply.chunkDelayMs ?? 20;
          if (delay <= 0) step();
          else setTimeout(step, delay);
        };
        step();
      } else if (status === 204) {
        res.end();
      } else {
        const out = reply.raw ?? Buffer.from(JSON.stringify(reply.body ?? RESULT), 'utf8');
        res.end(out);
      }
    });
  });
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
  const addr = server.address();
  assert.ok(addr && typeof addr === 'object');
  origin = `http://127.0.0.1:${addr.port}`;
});

after(async () => {
  await new Promise<void>((resolve) => server.close(() => resolve()));
});

beforeEach(() => {
  requests = [];
  replies = [];
});

function makeClient(auth: 'direct' | 'rapidapi' = 'direct', extra: Record<string, unknown> = {}): SandboxAPI {
  return auth === 'direct'
    ? new SandboxAPI({ directKey: 'sbx_test_direct_key', baseURL: origin, ...extra })
    : new SandboxAPI({ auth: 'rapidapi', apiKey: 'rapid_test_key', baseURL: origin, ...extra });
}

test('dual-channel auth, alias conflicts, origin guards, and CJS entry point', () => {
  assert.equal(new SandboxAPI({ apiKey: 'sbx_auto', baseURL: origin }).channel, 'direct');
  assert.equal(new SandboxAPI({ apiKey: 'rapid_plain', baseURL: origin }).channel, 'rapidapi');
  assert.equal(
    new SandboxAPI({ baseURL: origin, env: { SANDBOXAPI_API_KEY: 'sbx_same', SANDBOXAPI_KEY: 'sbx_same' } }).channel,
    'direct'
  );
  assert.throws(() =>
    new SandboxAPI({ baseURL: origin, env: { SANDBOXAPI_API_KEY: 'sbx_a', SANDBOXAPI_KEY: 'sbx_b' } })
  );
  assert.throws(() =>
    new SandboxAPI({ auth: 'direct', baseURL: origin, env: { SANDBOXAPI_RAPIDAPI_KEY: 'rapid_only' } })
  );
  assert.throws(() =>
    new SandboxAPI({ directKey: 'sbx_1', baseURL: 'https://sandboxapi.p.rapidapi.com.' })
  );
  assert.throws(() =>
    new SandboxAPI({ auth: 'rapidapi', apiKey: 'rapid_1', baseURL: 'https://api.sandboxapi.dev' })
  );
  assert.throws(() =>
    new SandboxAPI({ directKey: 'sbx_1', baseURL: 'http://api.sandboxapi.dev' })
  );
  assert.throws(() =>
    new SandboxAPI({ directKey: 'sbx_1', apiKey: 'rapid_1', baseURL: origin })
  );

  // Verify compiled CommonJS output loads identically.
  const cjs = require('../dist/cjs/index.js') as { SandboxAPI: typeof SandboxAPI; MIN_API_VERSION: string };
  assert.equal(cjs.MIN_API_VERSION, '4.3.0');
  assert.equal(new cjs.SandboxAPI({ apiKey: 'sbx_cjs', baseURL: origin }).channel, 'direct');
});

test('headers, X-Quota-*, Idempotency-Key, and no-redirect', async () => {
  replies = [
    {
      body: RESULT,
      headers: {
        'X-Quota-Limit': '10000',
        'X-Quota-Remaining': '0',
        'X-Quota-Reset': '1798761600',
        'X-RateLimit-Limit': '30',
        'X-RateLimit-Remaining': '29',
        'X-Request-ID': 'req_ts_1',
        'X-Account-Request-ID': 'acct_ts_1',
      },
    },
    { status: 302, headers: { Location: `${origin}/v1/leaked` } },
  ];
  const client = makeClient('direct');
  const run = await client.execute({ language: 'python3', code: 'print(5050)' }, { idempotencyKey: 'idem-ts-1' });
  assert.equal(run.ok, true);
  assert.equal(run.meta.quota.remaining, 0);
  assert.equal(run.meta.quota.resetAt, 1798761600);
  assert.equal(run.meta.requestId, 'req_ts_1');
  assert.equal(run.meta.accountRequestId, 'acct_ts_1');
  assert.equal(requests[0]?.headers.authorization, 'Bearer sbx_test_direct_key');
  assert.equal(requests[0]?.headers['idempotency-key'], 'idem-ts-1');

  await assert.rejects(
    client.execute({ language: 'python3', code: 'print(1)' }),
    (err: unknown) => err instanceof APIError && err.status === 302
  );
  assert.equal(requests.length, 2);

  await assert.rejects(
    makeClient('rapidapi').execute({ language: 'python3', code: 'print(1)' }, { idempotencyKey: 'bad' })
  );
});

test('typed APIError subclasses and safe Error.message without reflected prose', async () => {
  const cases: Array<[number, string, new (...args: never[]) => APIError]> = [
    [400, 'UNSUPPORTED_LANGUAGE', ValidationError],
    [401, 'UNAUTHORIZED', AuthenticationError],
    [403, 'SESSIONS_FORBIDDEN', PermissionDeniedError],
    [404, 'JOB_NOT_FOUND', NotFoundError],
    [409, 'SESSION_NOT_QUIESCENT', ConflictError],
    [413, 'SESSION_STORAGE_EXCEEDED', PayloadTooLargeError],
    [429, 'RATE_LIMITED', RateLimitError],
    [503, 'SERVICE_UNAVAILABLE', ServiceUnavailableError],
  ];
  for (const [status, code, Cls] of cases) {
    replies = [
      {
        status,
        headers: { 'X-Quota-Limit': '500', 'X-Quota-Remaining': '0', 'X-Quota-Reset': '1798761600' },
        body: {
          error: {
            code,
            message: 'private-reflected-prose',
            reason: status === 429 || status === 503 ? 'retryable' : 'invalid_field',
            field: status === 400 ? 'language' : '',
            retry_after: status === 429 || status === 503 ? '7' : '',
          },
        },
      },
    ];
    await assert.rejects(makeClient().execute({ language: 'python3', code: 'print(1)' }), (err: unknown) => {
      assert.ok(err instanceof Cls);
      assert.equal(err.status, status);
      assert.equal(err.code, code);
      assert.ok(!err.message.includes('private-reflected-prose'));
      assert.equal(err.serverMessage, 'private-reflected-prose');
      assert.equal(err.quota?.remaining, 0);
      if (status === 429 || status === 503) assert.equal(err.retryAfter, 7);
      return true;
    });
  }
});

test('v4.4 persistent session support and v4.3 silent-downgrade guard', async () => {
  const client = makeClient();
  await assert.rejects(client.createSession({ language: 'javascript', interpreter_mode: 'persistent' }));
  await assert.rejects(
    client.createSession({ language: 'python3', network: { enabled: true }, interpreter_mode: 'persistent' })
  );
  assert.equal(requests.length, 0);

  // Default omits interpreter_mode so v4.3 succeeds cleanly.
  replies = [{ status: 201, body: SESSION_V43 }];
  const s43 = await client.createSession({ language: 'python3' });
  assert.equal('interpreter_mode' in (requests[0]?.jsonBody as Record<string, unknown>), false);
  assert.equal(s43.effective_interpreter_mode, 'fresh');

  // Explicit persistent on v4.3 server omitting interpreter_mode -> auto DELETE + UnsupportedFeatureError.
  replies = [{ status: 201, body: SESSION_V43 }, { status: 204 }];
  await assert.rejects(
    client.createSession({ language: 'python3', interpreter_mode: 'persistent' }),
    (err: unknown) => {
      assert.ok(err instanceof UnsupportedFeatureError);
      assert.equal(err.sessionId, 'sess_v43_1');
      assert.equal(err.cleanup, 'closed');
      return true;
    }
  );
  assert.deepEqual(
    requests.slice(-2).map((r) => [r.method, r.url]),
    [
      ['POST', '/v1/sessions'],
      ['DELETE', '/v1/sessions/sess_v43_1'],
    ]
  );

  // Explicit persistent on v4.4 server -> succeeds + invokes onKernelRestart.
  let restartCount = 0;
  replies = [
    { status: 201, body: SESSION_V44 },
    {
      body: {
        session_id: 'sess_v44_1',
        status: 'completed',
        stdout: '42\n',
        stderr: '',
        exit_code: 0,
        execution_time_ms: 8,
        kernel_restarted: true,
        expires_at: '2026-12-06T12:05:00Z',
      },
    },
    { status: 204 },
  ];
  const { result, cleanup } = await client.withSession(
    {
      language: 'python3',
      interpreter_mode: 'persistent',
      onKernelRestart: () => {
        restartCount += 1;
      },
    },
    async (session) => {
      assert.equal(session.info.interpreter_mode, 'persistent');
      return session.execute('print(42)');
    }
  );
  assert.equal(result.ok, true);
  assert.equal(result.kernel_restarted, true);
  assert.equal(restartCount, 1);
  assert.equal(cleanup, 'closed');

  // Symbol.asyncDispose runtime protocol on openSession()
  replies = [{ status: 201, body: SESSION_V44 }, { status: 204 }];
  const handle = await client.openSession({ language: 'python3', interpreter_mode: 'persistent' });
  await handle[Symbol.asyncDispose]();
  assert.equal(handle.cleanupStatus, 'closed');
  assert.equal(requests.at(-1)?.method, 'DELETE');
});

test('session workspace file CRUD (raw, multipart, download, delete) and path validation', async () => {
  for (const bad of ['', '../x', 'a\\b', 'dir/', 'a/b/c/d/e/f', '.exec/x', '.local/y', 'node_modules/z']) {
    assert.throws(() => cleanSessionFilePath(bad));
  }
  assert.equal(cleanSessionFilePath('/data/my orders.csv'), 'data/my orders.csv');

  const client = makeClient();
  replies = [
    { body: { path: 'data/my orders.csv', size_bytes: 5, total_bytes: 5, content_type: 'text/csv; charset=utf-8' } },
    { body: { path: 'data/chart.png', size_bytes: 4, total_bytes: 9, content_type: 'image/png' } },
    { body: { session_id: 'sess_v43_1', files: [{ path: 'data/chart.png', size_bytes: 4, content_type: 'image/png' }], total: 1, total_bytes: 4, truncated: false } },
    {
      type: 'image/png',
      headers: { 'Content-Disposition': 'attachment; filename="chart.png"', 'X-Content-Type-Options': 'nosniff' },
      raw: Buffer.from([0x89, 0x50, 0x4e, 0x47]),
    },
    { status: 204 },
  ];

  const up1 = await client.uploadSessionFile('sess_v43_1', 'data/my orders.csv', 'a,b\n1', { contentType: 'text/csv' });
  assert.equal(up1.path, 'data/my orders.csv');
  assert.equal(requests[0]?.url, '/v1/sessions/sess_v43_1/files/data/my%20orders.csv');

  const up2 = await client.uploadSessionFile('sess_v43_1', 'data/chart.png', new Uint8Array([0x89, 0x50, 0x4e, 0x47]), {
    contentType: 'image/png',
    multipart: true,
  });
  assert.equal(up2.total_bytes, 9);
  assert.ok(String(requests[1]?.headers['content-type']).startsWith('multipart/form-data; boundary=sandboxapi-'));
  assert.ok(requests[1]?.rawBody.toString('latin1').includes('name="file"; filename="chart.png"'));

  const listed = await client.listSessionFiles('sess_v43_1');
  assert.equal(listed.total, 1);

  const dl = await client.downloadSessionFile('sess_v43_1', 'data/chart.png');
  assert.deepEqual(Array.from(dl.data), [0x89, 0x50, 0x4e, 0x47]);
  assert.equal(dl.nosniff, true);
  assert.equal(dl.content_disposition, 'attachment; filename="chart.png"');

  await client.deleteSessionFile('sess_v43_1', 'data/chart.png');
  assert.equal(requests.at(-1)?.method, 'DELETE');
});

test('SSE streaming, async polling, batch budget, slow-drip timeout, cancel, and duplicate-key rejection', async () => {
  const client = makeClient();
  const seen: string[] = [];
  replies = [
    {
      type: 'text/event-stream',
      chunkDelayMs: 0,
      chunks: [
        Buffer.from(': keepalive\r\nevent: stdout\r'),
        Buffer.from('\ndata: {"data":"hi"}\r\n\r\nevent: result\ndata: {"status":"completed","exit_code":0}\n\n'),
      ],
    },
    {
      type: 'text/event-stream',
      chunkDelayMs: 0,
      chunks: [Buffer.from('event: stdout\ndata: {"data":"partial"}\n\n')],
    },
    { status: 202, body: { job_id: 'job_1', status: 'queued', poll_url: '/v1/executions/job_1' } },
    { headers: { 'Retry-After': '0' }, body: { job_id: 'job_1', status: 'running' } },
    { body: { job_id: 'job_1', status: 'succeeded', result: RESULT } },
    { status: 204 },
    { raw: Buffer.from('{"id":"a","id":"b","language":"python3","status":"completed","stdout":"","stderr":"","exit_code":0}') },
    { slowHeaders: true },
    { slowHeaders: true },
  ];

  const streamed = await client.stream({ language: 'python3', code: 'print("hi")' }, { onStdout: (c) => seen.push(c) });
  assert.equal(streamed.kind, 'stream_result');
  assert.equal(streamed.stdout, 'hi');
  assert.deepEqual(seen, ['hi']);

  const eofStream = await client.stream({ language: 'python3', code: 'print("partial")' });
  assert.equal(eofStream.kind, 'stream_incomplete');
  assert.equal(eofStream.stdout, 'partial');

  const job = await client.runAsync({ language: 'python3', code: 'print(5050)' }, { maxPolls: 5, maxSeconds: 5 });
  assert.equal(job.is_terminal, true);
  await client.cancel('job_1');

  await assert.rejects(client.execute({ language: 'python3', code: 'print(1)' }), ResponseError);

  const started = performance.now();
  const outcome = await makeClient('direct', { timeoutMs: 120 }).executeWithOutcome({ language: 'python3', code: 'print(1)' });
  assert.equal(outcome.kind, 'completion_unknown');
  assert.ok(performance.now() - started < 800);

  const ac = new AbortController();
  setTimeout(() => ac.abort(), 60);
  await assert.rejects(client.execute({ language: 'python3', code: 'print(1)' }, { signal: ac.signal }), CancelledError);

  // Batch budget stays independent of single response cap.
  replies = [
    { body: RESULT },
    { body: { results: [RESULT], total: 1, completed: 1, failed: 0 } },
  ];
  const smallSingle = makeClient('direct', { maxResponseBytes: 50, maxBatchResponseBytes: 4096 });
  await assert.rejects(smallSingle.execute({ language: 'python3', code: 'print(1)' }), ResponseError);
  const batch = await smallSingle.batch([{ language: 'python3', code: 'print(1)' }]);
  assert.equal(batch.total, 1);
});

test('security rules, encapsulation and strict parsing', async () => {
  // Reject Direct sbx_ keys whenever resolved channel is rapidapi
  assert.throws(() => new SandboxAPI({ apiKey: 'sbx_live_direct_secret', auth: 'rapidapi' }));
  assert.throws(() => new SandboxAPI({ auth: 'rapidapi', env: { SANDBOXAPI_RAPIDAPI_KEY: 'sbx_live_direct_secret' } }));

  // Official origin allowed, non-default HTTPS requires allowCustomOrigin, cross-channel domains always blocked
  assert.equal(
    new SandboxAPI({ directKey: 'sbx_1', baseURL: 'https://API.SANDBOXAPI.DEV:443/' }).baseURL,
    'https://api.sandboxapi.dev'
  );
  for (const opts of [
    { directKey: 'sbx_1', baseURL: 'https://api.sandboxapi.dev:8443' },
    { directKey: 'sbx_1', baseURL: 'https://proxy.example.com' },
    { directKey: 'sbx_1', baseURL: 'https://other.p.rapidapi.com', allowCustomOrigin: true },
    { apiKey: 'rapid_1', auth: 'rapidapi' as const, baseURL: 'https://api-eu.sandboxapi.dev', allowCustomOrigin: true },
    { directKey: 'sbx_1', baseURL: 'not a url' },
  ]) {
    assert.throws(() => new SandboxAPI(opts));
  }
  const custom = new SandboxAPI({ directKey: 'sbx_1', baseURL: 'https://proxy.example.com:8443', allowCustomOrigin: true });
  assert.equal(custom.baseURL, 'https://proxy.example.com:8443');

  // JSON.stringify(client) never leaks apiKey or transport
  const client = makeClient('direct');
  assert.equal(JSON.stringify(client).includes('sbx_test_direct_key'), false);

  // runAsync sends Idempotency-Key ONLY on POST submit, never on GET poll
  replies = [
    { status: 202, body: { job_id: 'job_idem', status: 'queued', poll_url: `${origin}/v1/executions/job_idem` } },
    { body: { job_id: 'job_idem', status: 'succeeded', result: RESULT } },
  ];
  const job = await client.runAsync(
    { language: 'python3', code: 'print(1)' },
    { idempotencyKey: 'idem-async-1', maxPolls: 3, maxSeconds: 5 }
  );
  assert.equal(job.status, 'succeeded');
  assert.equal(requests[0]?.headers['idempotency-key'], 'idem-async-1');
  assert.equal(requests[1]?.headers['idempotency-key'], undefined);

  // Caller spread cannot override maxResponseBytes
  replies = [{ body: RESULT }];
  const capped = makeClient('direct', { maxResponseBytes: 40 });
  await assert.rejects(
    capped.execute(
      { language: 'python3', code: 'print(1)' },
      { maxResponseBytes: Number.POSITIVE_INFINITY } as Record<string, unknown>
    ),
    ResponseError
  );

  // Strict /v1/me limits parsing (no blind cast / string coercion)
  const emptyMeta = parseResponseMeta(new Headers());
  for (const badLimits of [{ sync_timeout_max_seconds: 'bad' }, { sessions_enabled: 'false' }, { max_batch_items: -2 }]) {
    assert.throws(
      () =>
        parseCallerCapabilities(
          {
            channel: 'direct_api',
            billing_channel: 'direct',
            tier: 'pro',
            languages: ['python3'],
            limits: badLimits,
            quota: { known: false },
            billing_rules: {},
          },
          emptyMeta
        ),
      ResponseError
    );
  }

  // Filenames & package queries with '..' succeed; unsafe server response paths fail
  replies = [
    { body: { path: 'data/report..final.csv', size_bytes: 3, total_bytes: 3, content_type: 'text/csv' } },
    { body: { packages: [], total: 0, returned: 0, truncated: false, coverage: { preinstalled_manifest: true, curated_allowlist: true } } },
    { body: { path: '../escape.csv', size_bytes: 3, total_bytes: 3, content_type: 'text/csv' } },
  ];
  const up = await client.uploadSessionFile('sess_1', 'data/report..final.csv', '1,2', { contentType: 'text/csv' });
  assert.equal(up.path, 'data/report..final.csv');
  const pkg = await client.packages({ q: 'foo..bar' });
  assert.equal(pkg.total, 0);
  await assert.rejects(client.uploadSessionFile('sess_1', 'safe.csv', '1,2'), ResponseError);

  // JSON numeric overflow (1e309 -> Infinity) rejected + user onStdout error propagates directly
  replies = [
    { raw: Buffer.from('{"id":"a","language":"python3","status":"completed","stdout":"","stderr":"","exit_code":0,"extra":1e309}') },
    {
      type: 'text/event-stream',
      chunkDelayMs: 0,
      chunks: [Buffer.from('event: stdout\ndata: {"data":"boom"}\n\n')],
    },
  ];
  await assert.rejects(client.execute({ language: 'python3', code: 'print(1)' }), ResponseError);
  class CustomUserError extends Error {}
  await assert.rejects(
    client.stream(
      { language: 'python3', code: 'print(1)' },
      {
        onStdout: () => {
          throw new CustomUserError('callback boom');
        },
      }
    ),
    CustomUserError
  );

  // Whitelist & omit extra caller fields across execute, batch, sessionExecute
  replies = [
    { body: RESULT },
    { body: { results: [RESULT], total: 1, completed: 1, failed: 0 } },
    { status: 201, body: SESSION_V43 },
    { body: { session_id: 'sess_v43_1', status: 'completed', stdout: 'ok\n', stderr: '', exit_code: 0 } },
    { status: 204 },
  ];
  await client.execute({ language: 'python3', code: 'print(1)', extra: 99 } as unknown as { language: string; code: string });
  assert.deepEqual(requests.at(-1)?.jsonBody, { language: 'python3', code: 'print(1)' });
  await client.batch([
    { language: 'python3', code: 'print(1)', extra: 1, network: { enabled: false, bogus: true } } as unknown as {
      language: string;
      code: string;
    },
  ]);
  assert.deepEqual(requests.at(-1)?.jsonBody, {
    executions: [{ language: 'python3', code: 'print(1)', network: { enabled: false } }],
  });

  // Pre-create closeTimeoutMs validation & concurrent close() coalescing
  const beforeCount = requests.length;
  await assert.rejects(client.openSession({ language: 'python3', closeTimeoutMs: -5 }));
  assert.equal(requests.length, beforeCount);

  const handle = await client.openSession({ language: 'python3' });
  await handle.execute({ code: 'x = 1', extra: 1 } as unknown as { code: string });
  assert.deepEqual(requests.at(-1)?.jsonBody, { code: 'x = 1' });
  const [c1, c2] = await Promise.all([handle.close(), handle.close()]);
  assert.deepEqual([c1, c2], ['closed', 'closed']);
  assert.equal(requests.filter((r) => r.method === 'DELETE' && r.url === '/v1/sessions/sess_v43_1').length, 1);

  // Same-origin poll_url + punctuated X-Account-Request-ID + version check
  const sub = parseAsyncSubmission(
    { job_id: 'job_abs', status: 'queued', poll_url: 'https://api.sandboxapi.dev/v1/executions/job_abs' },
    emptyMeta,
    'https://api.sandboxapi.dev'
  );
  assert.equal(sub.poll_url, '/v1/executions/job_abs');
  assert.throws(
    () =>
      parseAsyncSubmission(
        { job_id: 'job_abs', status: 'queued', poll_url: 'https://evil.example/v1/executions/job_abs' },
        emptyMeta,
        'https://api.sandboxapi.dev'
      ),
    ResponseError
  );
  const punctMeta = parseResponseMeta(new Headers({ 'X-Request-ID': 'edge.eu:req/42' }));
  assert.equal(punctMeta.requestId, 'edge.eu:req/42');
  assert.equal(isCompatibleServerVersion('4.3.0'), true);
  assert.equal(isCompatibleServerVersion('4.2.9'), false);
  assert.equal(isCompatibleServerVersion('not-semver'), false);
});

test('SessionHandle full methods, cleanup outcomes, discovery, and executeWithOutcome', async () => {
  const client = makeClient('direct');
  const statusBody = {
    ...SESSION_V43,
    status: 'active',
    last_used_at: '2026-12-06T12:00:02Z',
    remaining_ttl_seconds: 298,
  };
  const installBody = {
    session_id: 'sess_v43_1',
    manager: 'pip',
    status: 'completed',
    installed: [{ name: 'pandas', version: '2.2.3', source: 'curated' }],
    skipped: [],
    execution_time_ms: 35,
    cache_hit_rate: 1,
  };
  replies = [
    { body: { status: 'healthy', version: '4.3.0', docker: 'ok', redis: 'ok', managed_https_egress: 'ok', uptime_seconds: 99 } },
    { body: { languages: [{ id: 'python3', name: 'Python', version: '3.12', aliases: ['py'] }] } },
    {
      body: {
        channel: 'direct_api',
        billing_channel: 'direct',
        tier: 'pro',
        languages: ['python3'],
        limits: { sync_timeout_max_seconds: 60, sessions_enabled: true },
        quota: { known: true, limit: 10000, used: 1, remaining: 9999 },
        billing_rules: { execute: '1_per_call' },
      },
    },
    { body: { ...RESULT, status: 'error', exit_code: 7 } },
    { status: 429, headers: { 'X-Request-ID': 'req.1' }, body: { error: { code: 'RATE_LIMITED', message: 'wait', reason: 'retryable', field: 'code' } } },
    { status: 201, body: SESSION_V43 },
    { body: statusBody },
    { body: installBody },
    { body: { path: 'a.csv', size_bytes: 3, total_bytes: 3, content_type: 'text/csv' } },
    { body: { session_id: 'sess_v43_1', files: [{ path: 'a.csv', size_bytes: 3, content_type: 'text/csv' }], total: 1, total_bytes: 3, truncated: false } },
    { type: 'text/csv', headers: { 'X-Content-Type-Options': 'nosniff' }, raw: Buffer.from('1,2') },
    { status: 204 },
    { status: 404, body: { error: { code: 'SESSION_NOT_FOUND', message: 'gone' } } },
  ];

  assert.equal((await client.health()).status, 'healthy');
  assert.equal((await client.languages()).languages[0]?.id, 'python3');
  assert.equal((await client.me()).limits.sessions_enabled, true);

  const progFail = await client.executeWithOutcome({ language: 'python3', code: 'raise SystemExit(7)' });
  assert.equal(progFail.kind, 'program_result');
  if (progFail.kind === 'program_result') assert.equal(progFail.succeeded, false);

  const apiErrOut = await client.executeWithOutcome({ language: 'python3', code: 'print(1)' });
  assert.equal(apiErrOut.kind, 'api_error');
  if (apiErrOut.kind === 'api_error') {
    assert.equal(apiErrOut.request_id, 'req.1');
    assert.equal(apiErrOut.reason, 'retryable');
    assert.equal(apiErrOut.field, 'code');
  }

  const handle = await client.openSession({ language: 'python3' });
  assert.equal((await handle.status()).status, 'active');
  const inst = await handle.install({ manager: 'pip', packages: ['pandas'], hashes: { pandas: ['sha256:abc'] }, upgrade: true });
  assert.equal(inst.status, 'completed');
  assert.equal((await handle.uploadFile('a.csv', '1,2', { contentType: '' })).path, 'a.csv');
  assert.equal((await handle.listFiles()).total, 1);
  assert.equal(new TextDecoder().decode((await handle.downloadFile('a.csv')).data), '1,2');
  await handle.deleteFile('a.csv');
  assert.equal(await handle.close(), 'already_expired');

  // withSession preserves user exception even when DELETE returns 200 (unconfirmed)
  replies = [{ status: 201, body: SESSION_V43 }, { status: 200, body: { deleted: true } }];
  await assert.rejects(
    client.withSession({ language: 'python3' }, async () => {
      throw new Error('user-failure');
    }),
    /user-failure/
  );

  // Mismatched session id on getSession -> ResponseError
  replies = [{ body: { ...statusBody, id: 'sess_wrong' } }];
  await assert.rejects(client.getSession('sess_v43_1'), ResponseError);

  // v4.3 silent-downgrade cleanup outcomes: already_expired and unconfirmed
  replies = [
    { status: 201, body: SESSION_V43 },
    { status: 404, body: { error: { code: 'SESSION_NOT_FOUND', message: 'gone' } } },
    { status: 201, body: SESSION_V43 },
    { status: 500, body: { error: { code: 'INTERNAL_ERROR', message: 'boom' } } },
  ];
  await assert.rejects(
    client.createSession({ language: 'python3', interpreter_mode: 'persistent' }),
    (err: unknown) => err instanceof UnsupportedFeatureError && err.cleanup === 'already_expired'
  );
  await assert.rejects(
    client.createSession({ language: 'python3', interpreter_mode: 'persistent' }),
    (err: unknown) => err instanceof UnsupportedFeatureError && err.cleanup === 'unconfirmed'
  );
});

test('SSE edge cases, O(N) 5000-chunk stress, async backoff/exhaustion, and parser boundaries', async () => {
  const {
    parseAsyncJob,
    parseBatchResult,
    parseExecutionResult,
    parseHealthStatus,
    parseInstallResult,
    parseLanguageList,
    parsePackageCatalog,
    parseRetryAfter,
    parseSessionFileList,
    parseSessionInfo,
    parseSessionList,
    parseSessionResult,
    parseStreamResult,
    parseStrictJSON,
    validateEndpoint,
  } = await import('../dist/esm/validation.js');

  const client = makeClient('direct');
  const stderrSeen: string[] = [];
  const fiveThousand = Buffer.from('event: stdout\ndata: {"data":"abcdefghij"}\n\n'.repeat(5000));
  replies = [
    // 1. stderr + unknown event + error frame
    {
      type: 'text/event-stream',
      chunkDelayMs: 0,
      chunks: [
        Buffer.from('event: custom\ndata: {}\n\n'),
        Buffer.from('event: stderr\ndata: {"data":"warn"}\n\n'),
        Buffer.from('event: error\ndata: {"code":"RUNTIME_ERR","message":"bad"}\n\n'),
      ],
    },
    // 2. HTTP 429 on stream
    { status: 429, body: { error: { code: 'RATE_LIMITED', message: 'slow' } } },
    // 3. Wrong Content-Type
    { type: 'application/json', body: RESULT },
    // 4. Output byte cap with multi-byte UTF-8 boundary
    { type: 'text/event-stream', chunkDelayMs: 0, chunks: [Buffer.from('event: stdout\ndata: {"data":"12345é"}\n\n')] },
    // 5. Wire byte cap
    { type: 'text/event-stream', chunkDelayMs: 0, chunks: [Buffer.from(': ' + 'a'.repeat(1200) + '\n\n')] },
    // 6. Malformed UTF-8
    { type: 'text/event-stream', chunkDelayMs: 0, chunks: [Buffer.from([0xff, 0xfe, 0x0a, 0x0a])] },
    // 7. Malformed stdout payload
    { type: 'text/event-stream', chunkDelayMs: 0, chunks: [Buffer.from('event: stdout\ndata: {"data":123}\n\n')] },
    // 8. 5,000-chunk O(N) stress test (50 KiB output across 5,000 separate frames)
    {
      type: 'text/event-stream',
      chunkDelayMs: 0,
      chunks: [fiveThousand, Buffer.from('event: result\ndata: {"status":"completed","exit_code":0}\n\n')],
    },
    // 9. Aborted stream -> stream_completion_unknown
    { slowHeaders: true },
  ];

  const s1 = await client.stream({ language: 'python3', code: 'print(1)' }, { onStderr: (c) => stderrSeen.push(c) });
  assert.equal(s1.kind, 'stream_error');
  assert.equal(s1.stderr, 'warn');
  assert.equal(s1.error_code, 'RUNTIME_ERR');
  assert.deepEqual(stderrSeen, ['warn']);

  const s2 = await client.stream({ language: 'python3', code: 'print(1)' });
  assert.equal(s2.kind, 'api_error');
  assert.equal(s2.error_code, 'RATE_LIMITED');

  const s3 = await client.stream({ language: 'python3', code: 'print(1)' });
  assert.equal(s3.kind, 'stream_incomplete');
  assert.equal(s3.error_code, 'EXPECTED_EVENT_STREAM');

  const s4 = await client.stream({ language: 'python3', code: 'print(1)' }, { maxOutputBytes: 6 });
  assert.equal(s4.kind, 'stream_incomplete');
  assert.equal(s4.error_code, 'OUTPUT_BYTE_BUDGET');
  assert.equal(s4.stdout, '12345');

  const s5 = await client.stream({ language: 'python3', code: 'print(1)' }, { maxWireBytes: 1024 });
  assert.equal(s5.kind, 'stream_incomplete');
  assert.equal(s5.error_code, 'STREAM_BYTE_BUDGET');

  const s6 = await client.stream({ language: 'python3', code: 'print(1)' });
  assert.equal(s6.kind, 'stream_incomplete');
  assert.equal(s6.error_code, 'MALFORMED_STREAM_UTF8');

  const s7 = await client.stream({ language: 'python3', code: 'print(1)' });
  assert.equal(s7.kind, 'stream_incomplete');
  assert.equal(s7.error_code, 'MALFORMED_OUTPUT');

  const stressStart = performance.now();
  const s8 = await client.stream({ language: 'python3', code: 'print(1)' });
  assert.equal(s8.kind, 'stream_result');
  assert.equal(s8.stdout.length, 50_000);
  assert.ok(performance.now() - stressStart < 2000);

  const s9 = await makeClient('direct', { timeoutMs: 80 }).stream({ language: 'python3', code: 'print(1)' });
  assert.equal(s9.kind, 'stream_completion_unknown');

  // Stream & client input validation guards
  await assert.rejects(client.stream({ language: 'python3', code: 'print(1)' }, { maxOutputBytes: 0 }));
  await assert.rejects(client.stream({ language: 'python3', code: 'print(1)' }, { maxWireBytes: 100 }));
  await assert.rejects(client.stream({ language: 'python3', code: 'x'.repeat(2 * 1024 * 1024) }));
  await assert.rejects(client.batch([]));
  await assert.rejects(client.packages({ source: 'bogus' as 'all' }));
  await assert.rejects(client.packages({ limit: 501 }));
  await assert.rejects(client.installPackages('sess_1', { manager: 'pip', packages: [] }));
  await assert.rejects(client.uploadSessionFile('sess_1', 'big.bin', new Uint8Array(5 * 1024 * 1024 + 1)));
  await assert.rejects(client.uploadSessionFile('sess_1', 'bad.txt', 'hi', { contentType: 'text/plain\r\nX: 1' }));

  // Pre-aborted signal -> CancelledError before dispatch
  const preAborted = new AbortController();
  preAborted.abort();
  const countBefore = requests.length;
  await assert.rejects(client.execute({ language: 'python3', code: 'print(1)' }, { signal: preAborted.signal }), CancelledError);
  assert.equal(requests.length, countBefore);

  // waitForJob transient 429/503 backoff + exhaustion -> UnknownOutcomeError
  replies = [
    { status: 429, headers: { 'Retry-After': '0' }, body: { error: { code: 'RATE_LIMITED', message: 'wait' } } },
    { status: 503, headers: { 'Retry-After': 'Wed, 21 Oct 2015 07:28:00 GMT' }, body: { error: { code: 'SERVICE_UNAVAILABLE', message: 'busy' } } },
    { body: { job_id: 'job_ex', status: 'running' } },
  ];
  await assert.rejects(client.waitForJob('job_ex', { maxPolls: 3, maxSeconds: 5 }), (err: unknown) => {
    assert.ok(err instanceof Error && 'knownJobId' in err && (err as { knownJobId?: string }).knownJobId === 'job_ex');
    return true;
  });

  // Strict JSON edge cases (escaped duplicate key, deep nesting, large skipString)
  const enc = new TextEncoder();
  assert.throws(() => parseStrictJSON(enc.encode('{"a":1,"\\u0061":2}')), ResponseError);
  assert.throws(() => parseStrictJSON(enc.encode('['.repeat(140) + ']'.repeat(140))), ResponseError);
  const bigStr = JSON.stringify({ big: 'z'.repeat(1_000_000) });
  assert.equal((parseStrictJSON(enc.encode(bigStr)) as { big: string }).big.length, 1_000_000);

  // Retry-After HTTP-date & endpoint guards
  assert.equal(parseRetryAfter('Wed, 21 Oct 2015 07:28:00 GMT', null, 1445412470000).seconds, 10);
  for (const badEp of ['/v2/execute', '/v1/../etc', '/v1/%2e%2e/etc', '/v1/a%2fb', '/v1/a%5cb', '/v1/x#frag', '/v1/x\n']) {
    assert.throws(() => validateEndpoint(badEp));
  }

  // Malformed parser rejection matrix
  const emptyMeta = parseResponseMeta(new Headers());
  for (const fn of [
    () => parseExecutionResult('bad', emptyMeta),
    () => parseExecutionResult({ id: 'a', language: 'py', status: 7, exit_code: 0, stdout: '', stderr: '' }, emptyMeta),
    () => parseExecutionResult({ language: 'py', status: 'completed', exit_code: 0, stdout: '', stderr: '' }, emptyMeta),
    () => parseExecutionResult({ id: 'a', language: 'py', status: 'completed', exit_code: 0, stdout: '', stderr: '', truncated: 'yes' }, emptyMeta),
    () => parseBatchResult({ results: [], total: 1, completed: 0, failed: 0 }, 1, emptyMeta),
    () => parseBatchResult({ results: [{ id: 7, language: 'py', status: 'error', exit_code: -1, stdout: '', stderr: '' }], total: 1, completed: 0, failed: 1 }, 1, emptyMeta),
    () => parseLanguageList({ languages: [{ id: 'py' }] }, emptyMeta),
    () => parseHealthStatus({ status: 'ok', version: '4.3.0', uptime_seconds: -1 }, emptyMeta),
    () => parsePackageCatalog({ packages: [], total: 0, returned: 0, truncated: false, coverage: { preinstalled_manifest: 'yes' } }, emptyMeta),
    () => parseAsyncSubmission({ job_id: 'j1', status: '', poll_url: '/v1/executions/j1' }, emptyMeta),
    () => parseAsyncJob({ job_id: 'j1', status: 'succeeded' }, 'j1', emptyMeta),
    () => parseAsyncJob({ job_id: 'j1', status: 'failed' }, 'j1', emptyMeta),
    () => parseSessionInfo({ id: 's1', language: 'py', idle_ttl: 0, created_at: 'x', expires_at: 'y' }, emptyMeta),
    () => parseSessionInfo({ ...SESSION_V43, interpreter_mode: 1 }, emptyMeta),
    () => parseSessionList({ sessions: [], total: -1 }, emptyMeta),
    () => parseSessionResult({ session_id: 'wrong' }, 's1', emptyMeta),
    () => parseSessionFileList({ session_id: 's1', files: [{ path: '../bad', size_bytes: 1, content_type: 'text/plain' }], total: 1, total_bytes: 1, truncated: false }, 's1', emptyMeta),
    () => parseInstallResult({ session_id: 's1', manager: 'pip', status: null, installed: [], skipped: [] }, 's1', 'pip', emptyMeta),
    () => parseStreamResult({ status: 'completed', exit_code: '0' }),
  ]) {
    assert.throws(fn, ResponseError);
  }
});
