// Behaviour shared by all SandboxAPI SDKs, tested with an in-process fetch: no network, no TCP port.
import { test, type TestContext } from 'node:test';
import assert from 'node:assert/strict';

import {
  APIError,
  CancelledError,
  ConflictError,
  ExecutionTimeoutError,
  InvalidRequestError,
  NotFoundError,
  RateLimitError,
  ResponseError,
  SandboxAPI,
  SandboxError,
  ServiceUnavailableError,
  UnknownOutcomeError,
  type ClientOptions,
  type RequestOptions,
} from '../dist/esm/index.js';
import { loadFixture } from './fixtures.js';

const RUN = { language: 'python3', code: 'print(1)' };
const RESULT = { id: 'exec_1', language: 'python3', status: 'completed', stdout: '1\n', stderr: '', exit_code: 0 };
const SESSION = {
  id: 'sess_1',
  language: 'python3',
  idle_ttl: 300,
  created_at: '2026-12-06T12:00:00Z',
  expires_at: '2026-12-06T12:05:00Z',
};
const SUBMITTED = { job_id: 'job_1', status: 'queued', poll_url: '/v1/executions/job_1' };
const RUNNING = { job_id: 'job_1', status: 'running' };
const SUCCEEDED = { job_id: 'job_1', status: 'succeeded', result: RESULT };

type Step = Response | Error | ((url: string, init: RequestInit) => Response | Promise<Response>);

function json(body: unknown, status = 200, headers: Record<string, string> = {}): Response {
  return new Response(status === 204 ? null : JSON.stringify(body), {
    status,
    headers: { 'Content-Type': 'application/json', ...headers },
  });
}

function apiError(status: number, code: string, headers: Record<string, string> = {}): Response {
  return json({ error: { code, message: 'server text' } }, status, headers);
}

function sse(...chunks: string[]): Response {
  const encoder = new TextEncoder();
  const body = new ReadableStream<Uint8Array>({
    start(controller) {
      for (const chunk of chunks) controller.enqueue(encoder.encode(chunk));
      controller.close();
    },
  });
  return new Response(body, { headers: { 'Content-Type': 'text/event-stream', 'X-Request-ID': 'req_stream' } });
}

const event = (name: string, data: unknown): string => `event: ${name}\ndata: ${JSON.stringify(data)}\n\n`;
const FINISHED = event('result', { status: 'completed', exit_code: 0 });

/** An answer that sends `chunks` and then neither goes on nor ends, unless it breaks off with `failure`. */
function unfinished(init: ResponseInit, chunks: string[] = [], failure?: Error): Response {
  const encoder = new TextEncoder();
  const body = new ReadableStream<Uint8Array>({
    pull(controller) {
      const chunk = chunks.shift();
      if (chunk !== undefined) controller.enqueue(encoder.encode(chunk));
      else if (failure) controller.error(failure);
      else return new Promise(() => {});
    },
  });
  return new Response(body, init);
}

/** What Node's fetch throws: a TypeError with the socket error as its cause. */
function fetchFailed(cause: Record<string, unknown>): TypeError {
  return new TypeError('fetch failed', { cause: Object.assign(new Error('low-level text'), cause) });
}

function setup(steps: Step[], options: ClientOptions = {}) {
  const calls: Array<{ method: string; path: string; init: RequestInit; headers: Record<string, string> }> = [];
  const client = new SandboxAPI({
    directKey: 'sbx_test',
    ...options,
    fetch: async (input, init = {}) => {
      const url = String(input);
      calls.push({
        method: init.method ?? 'GET',
        path: url.slice(client.baseURL.length),
        init,
        headers: init.headers as Record<string, string>,
      });
      const step = steps.shift();
      if (step === undefined) throw new Error(`unexpected request ${url}`);
      if (step instanceof Error) throw step;
      return typeof step === 'function' ? step(url, init) : step;
    },
  });
  return { client, calls };
}

async function caught(promise: Promise<unknown>): Promise<unknown> {
  try {
    await promise;
  } catch (err) {
    return err;
  }
  throw new assert.AssertionError({ message: 'expected a rejection' });
}

/** Run `work` on a clock that jumps to the next timer whenever nothing else is left to do. */
async function inVirtualTime<T>(t: TestContext, work: () => Promise<T>): Promise<{ result: T; seconds: number }> {
  let now = 0;
  const timers = new Map<object, { at: number; fire: () => void }>();
  t.mock.method(performance, 'now', () => now);
  t.mock.method(globalThis, 'setTimeout', (fire: () => void, ms = 0) => {
    const id = {};
    timers.set(id, { at: now + ms, fire });
    return id;
  });
  t.mock.method(globalThis, 'clearTimeout', (id: object) => timers.delete(id));
  try {
    let settled = false;
    const promise = work().finally(() => {
      settled = true;
    });
    promise.catch(() => {});
    while (!settled) {
      for (let i = 0; i < 10 && !settled; i += 1) await new Promise((resolve) => setImmediate(resolve));
      const next = [...timers].sort((a, b) => a[1].at - b[1].at)[0];
      if (settled || !next) continue;
      timers.delete(next[0]);
      now = next[1].at;
      next[1].fire();
    }
    return { result: await promise, seconds: now / 1000 };
  } finally {
    t.mock.restoreAll();
  }
}

test('a timed-out execute() keeps the partial result on the error', async () => {
  const body = loadFixture('v4.4', 'execute_result_timeout.json');
  const { client } = setup([
    json(body, 408, { 'X-Request-ID': 'req_408' }),
    json(body, 408),
    json({ ...body, stdout: 'x'.repeat(1024 * 1024) }, 408),
    json({ message: 'gateway timeout' }, 408),
    json({ status: 'timeout' }, 408),
    apiError(408, 'INSTALL_TIMEOUT'),
  ]);

  const err = await caught(client.execute(RUN));
  assert.ok(err instanceof ExecutionTimeoutError);
  assert.equal(err.status, 408);
  assert.equal(err.code, 'EXECUTION_TIMEOUT');
  assert.equal(err.message, 'SandboxAPI HTTP 408: EXECUTION_TIMEOUT (request_id: req_408)');
  assert.equal(err.result?.id, 'exec_v44_timeout_001');
  assert.equal(err.result?.stdout, 'step 1\nstep 2\n');
  assert.equal(err.result?.stderr, 'still working\n');
  assert.equal(err.result?.execution_time_ms, 5012);
  assert.equal(err.result?.ok, false);

  const outcome = await client.executeWithOutcome(RUN);
  assert.ok(outcome.kind === 'api_error');
  assert.equal(outcome.code, 'EXECUTION_TIMEOUT');
  assert.equal(outcome.result?.stdout, 'step 1\nstep 2\n');

  // Larger than the 64 KiB budget for other error bodies.
  const large = await caught(client.execute(RUN));
  assert.ok(large instanceof ExecutionTimeoutError);
  assert.equal(large.result?.stdout.length, 1024 * 1024);

  for (let i = 0; i < 2; i += 1) {
    const plain = await caught(client.execute(RUN));
    assert.ok(plain instanceof ExecutionTimeoutError);
    assert.equal(plain.code, 'HTTP_ERROR');
    assert.equal(plain.result, undefined);
  }
  const install = await caught(client.installPackages('sess_1', { manager: 'pip', packages: ['pandas'] }));
  assert.ok(install instanceof ExecutionTimeoutError);
  assert.equal(install.code, 'INSTALL_TIMEOUT');
  assert.equal(install.result, undefined);
});

test('batch() returns every result when the server has none for one item', async () => {
  const { client } = setup([json(loadFixture('v4.4', 'batch_result_item_not_executed.json'))]);
  const batch = await client.batch([RUN, { language: 'javascript', code: '1' }]);
  assert.deepEqual(batch.results.map((item) => [item.id, item.ok]), [['exec_v44_batch_001', true], ['', false]]);
});

test('output over 1 MiB after decoding is accepted', async () => {
  // The server cuts raw output at 1 MiB; a cut character becomes one 3-byte U+FFFD per byte.
  const stdout = 'a' + '\u65e5'.repeat(349_525) + '\uFFFD\uFFFD';
  assert.ok(Buffer.byteLength(stdout) > 1024 * 1024);
  const { client } = setup([
    json({ ...RESULT, stdout, truncated: true }),
    sse(event('stdout', { data: stdout }), event('stdout', { data: '\uFFFD'.repeat(400_000) }), FINISHED),
  ]);
  assert.equal((await client.execute(RUN)).stdout, stdout);
  const outcome = await client.stream(RUN);
  assert.equal(outcome.kind, 'stream_result');
  assert.equal(outcome.stdout.length, stdout.length + 400_000);
});

test('stream limits leave room for one event per line, and callers can set them lower or higher', async () => {
  const line = event('stdout', { data: 'N\n' });
  const many = line.repeat(90_000);
  const lots = event('stdout', { data: 'x'.repeat(4 * 1024 * 1024 + 1) });
  const { client } = setup([sse(many, FINISHED), sse(many, FINISHED), sse(lots, FINISHED), sse(lots, FINISHED), sse(line, line)]);
  assert.ok(many.length > 3 * 1024 * 1024);

  const full = await client.stream(RUN);
  assert.equal(full.ok, true);
  assert.equal(full.stdout.length, 180_000);

  const lowWire = await client.stream(RUN, { maxWireBytes: 2048 });
  assert.equal(lowWire.kind, 'stream_incomplete');
  assert.equal(lowWire.error_code, 'STREAM_BYTE_BUDGET');

  const overDefault = await client.stream(RUN);
  assert.equal(overDefault.kind, 'stream_incomplete');
  assert.equal(overDefault.error_code, 'OUTPUT_BYTE_BUDGET');
  assert.equal(overDefault.stdout.length, 4 * 1024 * 1024);
  assert.equal((await client.stream(RUN, { maxOutputBytes: 6 * 1024 * 1024 })).ok, true);

  const cut = await client.stream(RUN);
  assert.equal(cut.stdout, 'N\nN\n');
  assert.equal(cut.error_code, 'MISSING_FINAL_RESULT');
});

test('stream() ignores unknown events, whatever their data', async () => {
  const { client } = setup([
    sse('event: ping\ndata: keepalive, not JSON\n\n', event('stdout', { data: 'hi' }), event('result', { status: 'future_status', exit_code: 0 })),
  ]);
  const outcome = await client.stream(RUN);
  assert.equal(outcome.kind, 'stream_result');
  assert.equal(outcome.stdout, 'hi');
  assert.equal(outcome.result?.status, 'future_status');
  assert.equal(outcome.ok, false);
});

test('stream outcomes: ok and throwIfError()', async () => {
  const { client } = setup([
    sse(event('stdout', { data: 'hi' }), FINISHED),
    sse(event('result', { status: 'timeout', exit_code: -1 })),
    apiError(401, 'UNAUTHORIZED', { 'X-Request-ID': 'req_401' }),
    sse(event('stdout', { data: 'partial' })),
    sse(event('error', { code: 'NETWORK_UNAVAILABLE', message: 'egress is down' })),
    fetchFailed({ code: 'ECONNRESET', syscall: 'read' }),
  ]);
  const ok = await client.stream(RUN);
  assert.equal(ok.ok, true);
  ok.throwIfError();

  // The program ran, so this is a result and not an SDK error.
  const timedOut = await client.stream(RUN);
  assert.equal(timedOut.ok, false);
  timedOut.throwIfError();

  const refused = await client.stream(RUN);
  assert.equal(refused.ok, false);
  assert.equal(refused.kind, 'api_error');
  assert.throws(() => refused.throwIfError(), /HTTP 401: UNAUTHORIZED \(request_id: req_401\)/);

  const incomplete = await client.stream(RUN);
  assert.equal(incomplete.error_code, 'MISSING_FINAL_RESULT');
  assert.throws(() => incomplete.throwIfError(), (err: unknown) => {
    assert.ok(err instanceof ResponseError);
    assert.equal(err.requestId, 'req_stream');
    assert.equal(err.dispatched, true);
    return true;
  });

  const serverError = await client.stream(RUN);
  assert.equal(serverError.kind, 'stream_error');
  assert.equal(serverError.error_message, 'egress is down');
  assert.throws(() => serverError.throwIfError(), ServiceUnavailableError);

  const lost = await client.stream(RUN);
  assert.equal(lost.kind, 'stream_completion_unknown');
  assert.throws(() => lost.throwIfError(), UnknownOutcomeError);
});

test('async stream and kernel-restart callbacks are awaited in order, and their errors reach the caller', async () => {
  const restarted = { session_id: 'sess_1', status: 'completed', stdout: '', stderr: '', exit_code: 0, kernel_restarted: true };
  const chunks = [event('stdout', { data: 'a' }), event('stderr', { data: 'b' }), event('stdout', { data: 'c' }), FINISHED];
  const { client } = setup([sse(...chunks), sse(...chunks), sse(...chunks), sse(...chunks), json(restarted), json(restarted)]);
  const seen: string[] = [];
  const slow = async (chunk: string): Promise<void> => {
    seen.push(`<${chunk}`);
    await new Promise((resolve) => setTimeout(resolve, chunk === 'a' ? 20 : 1));
    seen.push(`${chunk}>`);
  };
  await client.stream(RUN, { onStdout: slow, onStderr: slow });
  assert.deepEqual(seen, ['<a', 'a>', '<b', 'b>', '<c', 'c>']);

  const boom = new Error('socket closed');
  assert.equal(await caught(client.stream(RUN, { onStdout: async () => { throw boom; } })), boom);
  // Not even an SDK error of another call is taken for an error of this stream.
  const other = new ConflictError(409, 'CANNOT_CANCEL');
  assert.equal(await caught(client.stream(RUN, { onStdout: () => { throw other; } })), other);
  // A callback that never settles does not outlive the deadline.
  const stuck = await client.stream(RUN, { onStdout: () => new Promise(() => {}), timeoutMs: 30 });
  assert.equal(stuck.kind, 'stream_completion_unknown');

  let done = false;
  await client.sessionExecute('sess_1', { code: 'x' }, {
    onKernelRestart: async () => {
      await new Promise((resolve) => setTimeout(resolve, 5));
      done = true;
    },
  });
  assert.equal(done, true);
  assert.equal(await caught(client.sessionExecute('sess_1', { code: 'x' }, { onKernelRestart: async () => { throw boom; } })), boom);
});

test('waitForJob(): the time budget decides, and polls are spaced 1 to 5 seconds', async (t) => {
  const pollTimes: number[] = [];
  const running = (body: unknown, retryAfter = '1') => (): Response => {
    pollTimes.push(performance.now() / 1000);
    return json(body, 200, { 'Retry-After': retryAfter });
  };
  const budget = setup(Array.from({ length: 99 }, () => running(RUNNING)));
  const spent = await inVirtualTime(t, () => caught(budget.client.waitForJob('job_1')));
  assert.ok(spent.result instanceof UnknownOutcomeError);
  assert.equal(spent.result.knownJobId, 'job_1');
  assert.deepEqual(pollTimes.slice(0, 7), [0, 1, 2.5, 4.75, 8.125, 13.125, 18.125]);
  assert.ok(spent.seconds > 50 && spent.seconds <= 60, `stopped after ${spent.seconds} s`);

  // A longer Retry-After wins, and a status of a newer server is not terminal.
  pollTimes.length = 0;
  const future = { ...loadFixture('v4.4', 'forward_compat_async_job.json'), job_id: 'job_1' };
  const patient = setup([running(future, '7'), running(RUNNING), json(SUCCEEDED)]);
  const waited = await inVirtualTime(t, () => patient.client.waitForJob('job_1'));
  assert.equal(waited.result.status, 'succeeded');
  assert.equal(waited.seconds, 8.5);

  const capped = setup([json(RUNNING), json(RUNNING), json(RUNNING)]);
  await inVirtualTime(t, () => caught(capped.client.waitForJob('job_1', { maxPolls: 2 })));
  assert.equal(capped.calls.length, 2);
});

test('runAsync() waits for the requested timeout plus 60 seconds', async (t) => {
  for (const [timeout, atLeast, atMost] of [[300, 350, 360], [undefined, 50, 60]] as const) {
    const { client, calls } = setup([json(SUBMITTED, 202), ...Array.from({ length: 99 }, () => () => json(RUNNING))]);
    const { result, seconds } = await inVirtualTime(t, () => caught(client.runAsync({ ...RUN, timeout })));
    assert.ok(result instanceof UnknownOutcomeError);
    assert.equal(result.knownJobId, 'job_1');
    assert.ok(seconds > atLeast && seconds <= atMost, `stopped after ${seconds} s`);
    assert.equal(calls.filter((call) => call.method === 'POST').length, 1);
  }
});

test('waitForJob() waits out a 429 when the server says how long and there is time', async (t) => {
  // Eight in a row: they do not count as failures.
  const limited = setup([...Array.from({ length: 8 }, () => apiError(429, 'RATE_LIMITED', { 'Retry-After': '6' })), json(SUCCEEDED)]);
  const waited = await inVirtualTime(t, () => limited.client.waitForJob('job_1'));
  assert.equal(waited.result.status, 'succeeded');
  assert.equal(waited.seconds, 48);

  // The server does not say how long, or longer than the time left.
  for (const refusal of [apiError(429, 'RATE_LIMITED'), apiError(429, 'RATE_LIMITED', { 'Retry-After': '60' })]) {
    const { client, calls } = setup([refusal]);
    const { result, seconds } = await inVirtualTime(t, () => caught(client.waitForJob('job_1')));
    assert.ok(result instanceof RateLimitError);
    assert.equal(result.knownJobId, 'job_1');
    assert.equal(calls.length, 1);
    assert.equal(seconds, 0);
  }
});

test('waitForJob() retries failed polls, at most 5 in a row, and always names the job', async (t) => {
  const reset = (): Error => fetchFailed({ code: 'ECONNRESET', syscall: 'read' });
  const refused = (): Error => fetchFailed({ code: 'ECONNREFUSED', syscall: 'connect' });
  const bumpy = setup([
    reset(), refused(), new Response('bad gateway', { status: 502 }), apiError(503, 'SERVICE_UNAVAILABLE'), apiError(500, 'INTERNAL_ERROR'),
    json(RUNNING), // resets the count
    new Response('', { status: 504 }), reset(), reset(), reset(), reset(),
    apiError(429, 'RATE_LIMITED', { 'Retry-After': '2' }), // the server's rate limit is waited out
    json(SUCCEEDED),
  ]);
  const { result } = await inVirtualTime(t, () => bumpy.client.waitForJob('job_1', { maxSeconds: 600 }));
  assert.equal(result.status, 'succeeded');

  const down = setup(Array.from({ length: 7 }, () => apiError(503, 'SERVICE_UNAVAILABLE')));
  const gaveUp = (await inVirtualTime(t, () => caught(down.client.waitForJob('job_1', { maxSeconds: 600 })))).result;
  assert.ok(gaveUp instanceof ServiceUnavailableError);
  assert.equal(gaveUp.knownJobId, 'job_1');
  assert.equal(down.calls.length, 6);

  // The last poll was not sent, but the job was: the error must not invite a second submission.
  const offline = setup([json(SUBMITTED, 202), ...Array.from({ length: 7 }, refused)]);
  const unsent = (await inVirtualTime(t, () => caught(offline.client.runAsync(RUN)))).result;
  assert.ok(unsent instanceof UnknownOutcomeError);
  assert.equal(unsent.dispatched, true);
  assert.equal(unsent.knownJobId, 'job_1');

  for (const [step, type] of [
    [apiError(404, 'JOB_NOT_FOUND'), NotFoundError],
    [apiError(401, 'UNAUTHORIZED'), APIError],
    [new Response('{"job_id":', { status: 200 }), ResponseError],
    [json({ job_id: 'other', status: 'running' }), ResponseError],
  ] as const) {
    const { client, calls } = setup([step]);
    const err = await caught(client.waitForJob('job_1'));
    assert.ok(err instanceof type);
    assert.equal((err as APIError | ResponseError).knownJobId, 'job_1');
    assert.equal(calls.length, 1);
  }

  const cancelled = await caught(setup([]).client.waitForJob('job_1', { signal: AbortSignal.abort() }));
  assert.ok(cancelled instanceof CancelledError);
  assert.equal(cancelled.knownJobId, 'job_1');
});

test('an outcome says not_dispatched when the request was not sent', async () => {
  const refused = (): Error => fetchFailed({ code: 'ECONNREFUSED', syscall: 'connect' });
  const cases: Array<[Error[], RequestOptions, boolean]> = [
    [[refused()], {}, false],
    [[], { signal: AbortSignal.abort() }, false],
    [[fetchFailed({ code: 'ECONNRESET', syscall: 'read' })], {}, true],
  ];
  for (const [steps, options, dispatched] of cases) {
    const outcome = await setup([...steps]).client.executeWithOutcome(RUN, options);
    assert.equal(outcome.kind, dispatched ? 'completion_unknown' : 'not_dispatched');
    assert.equal((outcome as { error: SandboxError }).error.dispatched, dispatched);

    const streamed = await setup([...steps]).client.stream(RUN, options);
    assert.equal(streamed.kind, dispatched ? 'stream_completion_unknown' : 'not_dispatched');
    assert.equal(streamed.ok, false);
    assert.throws(() => streamed.throwIfError(), (err: unknown) => {
      assert.ok(err instanceof UnknownOutcomeError);
      assert.equal(err.dispatched, dispatched);
      return true;
    });
  }
});

test('an error answer whose body stalls or breaks off is still an APIError', async (t) => {
  const headers = { 'X-Request-ID': 'req_1', 'X-Account-Request-ID': 'acct_1', 'Retry-After': '3' };
  const partial = '{"error":{"code":"RATE_LI';
  const broken = (): Error => fetchFailed({ code: 'ECONNRESET', syscall: 'read' });
  for (const failure of [undefined, broken()]) {
    const { client } = setup([
      unfinished({ status: 429, headers }, [partial], failure),
      unfinished({ status: 429, headers }, [partial], failure),
      unfinished({ status: 502, headers }, [partial], failure),
      unfinished({ status: 502, headers }, [partial], failure),
    ]);
    const { result, seconds } = await inVirtualTime(t, async () => ({
      outcome: await client.executeWithOutcome(RUN, { timeoutMs: 5000 }),
      streamed: await client.stream(RUN, { timeoutMs: 5000 }),
      write: await caught(client.execute(RUN, { timeoutMs: 5000 })),
      read: await caught(client.health({ timeoutMs: 5000 })),
    }));
    assert.equal(seconds, failure ? 0 : 20);
    assert.equal(result.outcome.kind, 'api_error');
    assert.equal(result.streamed.kind, 'api_error');
    for (const err of [(result.outcome as { error: unknown }).error, result.streamed.error]) {
      assert.ok(err instanceof RateLimitError);
      assert.deepEqual([err.status, err.code, err.serverMessage, err.retryAfter], [429, 'HTTP_ERROR', '', 3]);
      assert.deepEqual([err.requestId, err.accountRequestId], ['req_1', 'acct_1']);
    }
    // A gateway failure on a write still leaves the outcome unknown.
    assert.ok(result.write instanceof UnknownOutcomeError);
    assert.deepEqual([result.write.status, result.write.dispatched, result.write.requestId], [502, true, 'req_1']);
    assert.ok(result.read instanceof APIError);
  }

  for (const method of ['execute', 'stream'] as const) {
    const abort = new AbortController();
    const { client } = setup([
      () => {
        setTimeout(() => abort.abort(), 20);
        return unfinished({ status: 429, headers }, [partial]);
      },
    ]);
    const err =
      method === 'execute'
        ? await caught(client.execute(RUN, { signal: abort.signal }))
        : (await client.stream(RUN, { signal: abort.signal })).error;
    assert.ok(err instanceof CancelledError);
    assert.deepEqual([err.status, err.requestId, err.accountRequestId], [429, 'req_1', 'acct_1']);
  }
});

test('the timeoutMs of a call replaces the one of the client, longer or shorter', async (t) => {
  const never = (): Promise<Response> => new Promise(() => {});
  const { client, calls } = setup([never, never, never, never], { timeoutMs: 10_000 });
  const { seconds } = await inVirtualTime(t, async () => {
    for (const call of [
      () => client.execute(RUN, { timeoutMs: 3_600_000 }),
      () => client.batch([RUN], { timeoutMs: 1000 }),
      () => client.health(),
    ]) {
      assert.ok((await caught(call())) instanceof UnknownOutcomeError);
    }
    assert.equal((await client.stream(RUN, { timeoutMs: 20_000 })).kind, 'stream_completion_unknown');
  });
  assert.equal(seconds, 3600 + 1 + 10 + 20);
  assert.ok((await caught(client.execute(RUN, { timeoutMs: 3_600_001 }))) instanceof InvalidRequestError);
  assert.equal(calls.length, 4);

  // A poll keeps the client's own limit, also when more time is left to wait.
  const waiting = setup([never, json(SUCCEEDED)], { timeoutMs: 10_000 });
  const { result, seconds: waited } = await inVirtualTime(t, () => waiting.client.waitForJob('job_1', { maxSeconds: 60 }));
  assert.equal(result.status, 'succeeded');
  assert.ok(waited < 20, `${waited}`);
});

test('stream errors after the headers have the status and both request ids', async (t) => {
  const headers = { 'Content-Type': 'text/event-stream', 'X-Request-ID': 'req_1', 'X-Account-Request-ID': 'acct_1' };
  const output = event('stdout', { data: 'a' });
  const cases: Array<[Response, string, string | undefined]> = [
    [new Response(output, { headers }), 'stream_incomplete', 'MISSING_FINAL_RESULT'],
    [new Response(`${output}event: result\ndata: {\n\n`, { headers }), 'stream_incomplete', 'MALFORMED_EVENT'],
    [new Response('{}', { headers: { ...headers, 'Content-Type': 'application/json' } }), 'stream_incomplete', 'EXPECTED_EVENT_STREAM'],
    [new Response(output + event('error', { code: 'SERVICE_UNAVAILABLE' }), { headers }), 'stream_error', 'SERVICE_UNAVAILABLE'],
    [unfinished({ headers }, [output]), 'stream_completion_unknown', undefined],
    [unfinished({ headers }, [output], fetchFailed({ code: 'ECONNRESET' })), 'stream_completion_unknown', undefined],
  ];
  for (const [answer, kind, code] of cases) {
    const { result } = await inVirtualTime(t, () => setup([answer]).client.stream(RUN, { timeoutMs: 1000 }));
    assert.equal(result.kind, kind);
    assert.equal(result.error_code, code);
    assert.equal(result.stdout, code === 'EXPECTED_EVENT_STREAM' ? '' : 'a');
    const err = result.error;
    assert.ok(err instanceof APIError || err instanceof UnknownOutcomeError);
    assert.deepEqual([err.status, err.requestId, err.accountRequestId], [200, 'req_1', 'acct_1']);
  }
});

test('request ids are on metadata, errors and error text', async () => {
  const ids = { 'X-Request-ID': 'req_1', 'X-Account-Request-ID': 'acct_1' };
  const { client } = setup([
    json(RESULT, 200, ids),
    apiError(500, 'INTERNAL_ERROR', ids),
    new Response('not json', { headers: ids }),
    json({ ...RESULT, exit_code: 'zero', session_id: 'sess_1' }, 200, ids),
    apiError(404, 'SESSION_NOT_FOUND', { 'X-Request-ID': 'bad\tid' }),
  ]);
  const { meta } = await client.execute(RUN);
  assert.equal(meta.requestId, 'req_1');
  assert.equal(meta.accountRequestId, 'acct_1');

  const outcome = await client.executeWithOutcome(RUN);
  assert.ok(outcome.kind === 'api_error');
  assert.equal(outcome.request_id, 'req_1');
  assert.equal(outcome.account_request_id, 'acct_1');
  assert.equal(outcome.error.message, 'SandboxAPI HTTP 500: INTERNAL_ERROR (request_id: req_1)');

  const malformed = await caught(client.execute(RUN));
  assert.ok(malformed instanceof ResponseError);
  assert.equal(malformed.requestId, 'req_1');
  assert.equal(malformed.accountRequestId, 'acct_1');
  assert.equal(malformed.status, 200);
  assert.match(malformed.message, /\(request_id: req_1\)$/);

  const badResult = await caught(client.sessionExecute('sess_1', { code: 'x' }));
  assert.ok(badResult instanceof ResponseError);
  assert.equal(badResult.requestId, 'req_1');
  assert.equal(badResult.knownSessionId, 'sess_1');

  const missing = await caught(client.getSession('sess_1'));
  assert.ok(missing instanceof NotFoundError);
  assert.equal(missing.requestId, null);
  assert.equal(missing.knownSessionId, 'sess_1');
  assert.equal(missing.message, 'SandboxAPI HTTP 404: SESSION_NOT_FOUND');
});

test('dispatched is false only when nothing can have been sent', async () => {
  const connect = (code: string): Error => Object.assign(new Error(code), { code, syscall: 'connect' });
  const notSent: Array<[Error, RegExp]> = [
    [fetchFailed({ code: 'ENOTFOUND', syscall: 'getaddrinfo' }), /^Request not sent: DNS lookup failed \(ENOTFOUND\)$/],
    [fetchFailed({ code: 'ECONNREFUSED', syscall: 'connect' }), /^Request not sent: connection failed \(ECONNREFUSED\)$/],
    [new TypeError('fetch failed', { cause: new AggregateError([connect('ECONNREFUSED'), connect('ETIMEDOUT')]) }), /connection failed/],
    [fetchFailed({ code: 'UND_ERR_CONNECT_TIMEOUT' }), /connection failed/],
    [fetchFailed({ code: 'CERT_HAS_EXPIRED' }), /TLS certificate rejected \(CERT_HAS_EXPIRED\)/],
    [fetchFailed({ code: 'UNABLE_TO_GET_ISSUER_CERT_LOCALLY' }), /TLS certificate rejected/],
    [fetchFailed({ code: 'UND_ERR_ABORTED', message: 'Proxy response (407) !== 200 when HTTP Tunneling' }), /proxy connection failed/],
  ];
  for (const [failure, message] of notSent) {
    const err = await caught(setup([failure]).client.execute(RUN));
    assert.ok(err instanceof UnknownOutcomeError);
    assert.equal(err.dispatched, false, err.message);
    assert.match(err.message, message);
    assert.equal(err.cause, failure);
  }

  const maybeSent = [
    fetchFailed({ code: 'ECONNRESET', syscall: 'read' }),
    fetchFailed({ code: 'UND_ERR_SOCKET' }),
    new TypeError('fetch failed', { cause: new AggregateError([connect('ECONNREFUSED'), new Error('?')]) }),
    new TypeError('Failed to fetch'),
  ];
  for (const failure of maybeSent) {
    const err = await caught(setup([failure]).client.execute(RUN));
    assert.ok(err instanceof UnknownOutcomeError);
    assert.equal(err.dispatched, true);
    assert.match(err.message, /do not automatically replay/);
    assert.equal(err.message.includes('low-level text'), false);
  }
  const reset = await caught(setup([maybeSent[0]!]).client.execute(RUN));
  assert.match((reset as Error).message, /Transport failure during execute \(ECONNRESET\)/);

  const { client, calls } = setup([]);
  for (const local of [
    client.execute({ language: '', code: '' }),
    client.stream(RUN, { maxOutputBytes: 0 }),
    client.waitForJob('job_1', { maxPolls: 0 }),
    client.uploadSessionFile('sess_1', 'a.txt', 'x', { contentType: 'text/\u20ac' }),
  ]) {
    const err = await caught(local);
    assert.ok(err instanceof InvalidRequestError && err instanceof SandboxError);
    assert.equal(err.dispatched, false);
  }
  const cancelled = await caught(client.execute(RUN, { signal: AbortSignal.abort() }));
  assert.ok(cancelled instanceof CancelledError);
  assert.equal(cancelled.dispatched, false);
  assert.equal(calls.length, 0);
});

test('a gateway 502, 504 or 52x without an API error leaves a write unknown', async () => {
  for (const status of [502, 504, 520, 530]) {
    const { client } = setup([new Response('<html>', { status, headers: { 'X-Request-ID': 'req_gw' } }), json({ message: 'upstream\r\ntimed out' }, status)]);
    const err = await caught(client.execute(RUN));
    assert.ok(err instanceof UnknownOutcomeError);
    assert.equal(err.status, status);
    assert.equal(err.dispatched, true);
    assert.equal(err.message, `Gateway answered HTTP ${status}; completion unknown, do not automatically replay (request_id: req_gw)`);
    const withText = await client.executeWithOutcome(RUN);
    assert.ok(withText.kind === 'completion_unknown');
    assert.equal(withText.error.serverMessage, 'upstream timed out');
  }

  const { client } = setup([
    apiError(502, 'EXECUTION_ERROR'),
    new Response('', { status: 503 }),
    new Response('', { status: 502 }),
    json({ message: 'You are not\u0000subscribed to this API.' + '!'.repeat(1000) }, 403),
  ]);
  const enveloped = await caught(client.execute(RUN));
  assert.ok(enveloped instanceof APIError);
  assert.equal(enveloped.code, 'EXECUTION_ERROR');
  assert.ok((await caught(client.execute(RUN))) instanceof ServiceUnavailableError);
  assert.ok((await caught(client.health())) instanceof APIError);
  const gateway = await caught(client.execute(RUN));
  assert.ok(gateway instanceof APIError);
  assert.ok(gateway.serverMessage.startsWith('You are not subscribed to this API.!'));
  assert.equal(gateway.serverMessage.length, 500);
  assert.equal(gateway.message, 'SandboxAPI HTTP 403: HTTP_ERROR');
});

test('fetch runs without a receiver, and redirects are refused without being followed', async () => {
  const { client, calls } = setup([
    new Response(null, { status: 307, headers: { Location: 'https://elsewhere.example/v1/execute' } }),
    // What a browser returns for redirect: 'manual'.
    () => Object.defineProperties(new Response(null), { type: { value: 'opaqueredirect' }, status: { value: 0 }, ok: { value: false } }),
  ]);
  const visible = await caught(client.execute(RUN));
  assert.ok(visible instanceof APIError);
  assert.equal(visible.status, 307);
  const opaque = await caught(client.execute(RUN));
  assert.ok(opaque instanceof APIError);
  assert.equal(opaque.status, 0);
  assert.equal(opaque.message, 'SandboxAPI redirect refused: HTTP_ERROR');
  assert.equal(calls.length, 2);
  assert.ok(calls.every((call) => call.init.redirect === 'manual'));

  const picky = function (this: unknown): Promise<Response> {
    if (this !== undefined && this !== globalThis) throw new TypeError('Illegal invocation');
    return Promise.resolve(json(RESULT));
  };
  assert.equal((await new SandboxAPI({ directKey: 'sbx_test', fetch: picky }).execute(RUN)).ok, true);
});

test('credentials from the environment', async () => {
  const channel = (env: Record<string, string>, auth?: 'direct' | 'rapidapi'): string => new SandboxAPI({ env, auth }).channel;
  const keyUsed = async (env: Record<string, string>, auth?: 'direct' | 'rapidapi'): Promise<string | undefined> => {
    const { client, calls } = setup([json(RESULT)], { directKey: undefined, env, auth });
    await client.execute(RUN);
    const { headers } = calls[0]!;
    return headers['X-RapidAPI-Key'] ?? headers.Authorization;
  };
  const D = 'SANDBOXAPI_DIRECT_KEY', A = 'SANDBOXAPI_API_KEY', K = 'SANDBOXAPI_KEY', R = 'SANDBOXAPI_RAPIDAPI_KEY';
  assert.equal(channel({ [D]: 'sbx_1' }), 'direct');
  assert.equal(channel({ [K]: 'sbx_1' }), 'direct');
  assert.equal(channel({ [A]: 'sbx_1' }), 'direct');
  assert.equal(channel({ [A]: 'plain' }), 'rapidapi');
  assert.equal(channel({ [R]: 'plain' }), 'rapidapi');
  assert.equal(channel({ [D]: 'sbx_1', [A]: 'sbx_1', [K]: 'sbx_1', [R]: 'plain' }), 'direct');
  assert.equal(channel({ [D]: '', [R]: 'plain' }), 'rapidapi');
  assert.equal(channel({ [D]: 'sbx_1', [A]: 'sbx_2', [R]: 'plain' }, 'rapidapi'), 'rapidapi');
  assert.equal(channel({ [A]: 'plain' }, 'rapidapi'), 'rapidapi');
  assert.equal(channel({ [D]: 'sbx_1', [R]: 'plain' }, 'direct'), 'direct');
  const used: Array<[Record<string, string>, 'direct' | 'rapidapi' | undefined, string]> = [
    // The prefix of SANDBOXAPI_API_KEY shows its channel; a key of the other channel never conflicts.
    [{ [D]: 'sbx_1', [A]: 'rapid_1' }, undefined, 'Bearer sbx_1'],
    [{ [D]: 'sbx_1', [A]: 'rapid_1' }, 'direct', 'Bearer sbx_1'],
    [{ [D]: 'sbx_1', [A]: 'rapid_1' }, 'rapidapi', 'rapid_1'],
    [{ [K]: 'sbx_1', [A]: 'rapid_1', [R]: 'rapid_2' }, undefined, 'Bearer sbx_1'],
    [{ [K]: 'sbx_1', [A]: 'rapid_1', [R]: 'rapid_2' }, 'direct', 'Bearer sbx_1'],
    [{ [A]: 'sbx_1', [R]: 'rapid_1' }, undefined, 'Bearer sbx_1'],
    [{ [A]: 'sbx_1', [R]: 'rapid_1' }, 'rapidapi', 'rapid_1'],
    // With auth: 'direct', SANDBOXAPI_API_KEY is the last resort whatever its prefix.
    [{ [A]: 'plain_1', [R]: 'rapid_1' }, 'direct', 'Bearer plain_1'],
  ];
  for (const [env, auth, key] of used) assert.equal(await keyUsed(env, auth), key, JSON.stringify([env, auth]));
  const conflicts: Array<[Record<string, string>, ('direct' | 'rapidapi')?]> = [
    [{ [D]: 'sbx_1', [K]: 'sbx_2' }],
    [{ [D]: 'sbx_1', [A]: 'sbx_2' }],
    [{ [D]: 'sbx_1', [A]: 'sbx_2' }, 'direct'],
    [{ [A]: 'sbx_1', [K]: 'sbx_2' }, 'direct'],
    [{ [K]: 'sbx_1', [A]: 'plain', [R]: 'other' }, 'rapidapi'],
    [{ [A]: 'plain', [R]: 'other' }],
    [{ [A]: 'plain', [R]: 'other' }, 'rapidapi'],
  ];
  for (const [env, auth] of conflicts) {
    assert.throws(() => channel(env, auth), (err: unknown) => {
      assert.ok(err instanceof InvalidRequestError);
      assert.match(err.message, /^Conflicting SANDBOXAPI_/);
      assert.doesNotMatch(err.message, /sbx_|plain|other/); // Never a key in an error.
      return true;
    });
  }
  for (const [env, auth] of [[{}], [{ [A]: 'sbx_1' }, 'rapidapi'], [{ [R]: 'plain' }, 'direct']] as typeof conflicts) {
    assert.throws(() => channel(env, auth), /No credential found/);
  }
});

test('request JSON is not escaped more than needed, and idempotency keys go where the server reads them', async () => {
  const install = { session_id: 'sess_1', manager: 'pip', status: 'future_status', installed: [], skipped: [] };
  const { client, calls } = setup([json(RESULT), json(install), json({ results: [RESULT], total: 1, completed: 1, failed: 0 })]);
  await client.execute({ language: 'python3', code: '"<\u00e9 & \u65e5>"' });
  assert.equal(calls[0]?.init.body, '{"language":"python3","code":"\\"<\u00e9 & \u65e5>\\""}');

  const result = await client.installPackages('sess_1', { manager: 'pip', packages: ['pandas'] }, { idempotencyKey: 'install-1' });
  assert.equal(result.status, 'future_status');
  assert.equal(calls[1]?.headers['Idempotency-Key'], 'install-1');
  assert.ok((await caught(client.installPackages('sess_1', { manager: 'pip', packages: ['x'] }, { idempotencyKey: 'a b' }))) instanceof InvalidRequestError);

  await client.batch([RUN], { idempotencyKey: 'batch-1' });
  assert.equal(calls[2]?.headers['Idempotency-Key'], 'batch-1');
  for (const key of ['idempotencyKey', 'idempotency_key']) {
    assert.ok((await caught(client.batch([{ ...RUN, [key]: 'item-1' }]))) instanceof InvalidRequestError);
  }
  const empty = { idempotencyKey: '' };
  for (const refused of [
    client.execute(RUN, empty),
    client.executeWithOutcome(RUN, empty),
    client.stream(RUN, empty),
    client.submit(RUN, empty),
    client.batch([RUN], empty),
    client.createSession({ language: 'python3' }, empty),
    client.sessionExecute('sess_1', { code: 'x' }, empty),
  ]) {
    assert.ok((await caught(refused)) instanceof InvalidRequestError);
  }
  assert.equal(calls.length, 3);
});

test('conflict and expiry codes map to typed errors', async () => {
  const { client } = setup([apiError(409, 'ALREADY_CREATED'), apiError(410, 'SESSION_EXPIRED')]);
  assert.ok((await caught(client.execute(RUN))) instanceof ConflictError);
  assert.ok((await caught(client.getSession('sess_1'))) instanceof NotFoundError);
});

test('SessionHandle.close() retries until the close is confirmed', async () => {
  const { client, calls } = setup([
    json(SESSION, 201), apiError(503, 'SERVICE_UNAVAILABLE'), new Response('', { status: 502 }), json(null, 204),
    json(SESSION, 201), apiError(410, 'SESSION_EXPIRED'),
  ]);
  const handle = await client.openSession();
  assert.equal(await handle.close(), 'unconfirmed');
  assert.deepEqual(await Promise.all([handle.close(), handle.close()]), ['unconfirmed', 'unconfirmed']);
  assert.equal(calls.length, 3);
  assert.equal(await handle.close(), 'closed');
  assert.equal(await handle.close(), 'closed');
  assert.equal(handle.cleanupStatus, 'closed');
  assert.equal(calls.length, 4);

  const expired = await client.openSession();
  assert.equal(await expired.close(), 'already_expired');
  assert.equal(await expired.close(), 'already_expired');
  assert.equal(calls.length, 6);
});
