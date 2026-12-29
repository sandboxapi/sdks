import { test } from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';

import {
  RateLimitError,
  VERSION,
  ValidationError,
  makeAPIError,
} from '../dist/esm/index.js';
import {
  parseAsyncJob,
  parseAsyncSubmission,
  parseBatchResult,
  parseCallerCapabilities,
  parseExecutionResult,
  parseInstallResult,
  parseLanguageList,
  parsePackageCatalog,
  parseResponseMeta,
  parseSessionFileList,
  parseSessionFileUpload,
  parseSessionInfo,
  parseSessionList,
  parseSessionResult,
} from '../dist/esm/validation.js';
import { contractsRoot, loadFixture, loadedFixtures, packageJSON } from './fixtures.js';

const emptyMeta = parseResponseMeta(new Headers());

test('v4.3 golden fixtures parse cleanly', () => {
  const execRes = parseExecutionResult(loadFixture('v4.3', 'execute_result.json'), emptyMeta);
  assert.equal(execRes.ok, true);
  assert.equal(execRes.id, 'exec_fixture_001');
  assert.equal(execRes.install_hint?.package, 'pandas');
  assert.deepEqual(execRes.install_hint?.api_request.packages, ['pandas']);

  const batch = parseBatchResult(loadFixture('v4.3', 'batch_result.json'), 2, emptyMeta);
  assert.equal(batch.total, 2);
  assert.equal(batch.completed, 1);
  assert.equal(batch.failed, 1);
  assert.equal(batch.results[0]?.ok, true);
  assert.equal(batch.results[1]?.ok, false);
  assert.equal(batch.results[1]?.truncated, true);

  const langs = parseLanguageList(loadFixture('v4.3', 'languages.json'), emptyMeta);
  assert.equal(langs.languages[0]?.id, 'python3');

  const sub = parseAsyncSubmission(loadFixture('v4.3', 'async_enqueue.json'), emptyMeta);
  assert.equal(sub.job_id, 'job_fixture_001');

  const jobOk = parseAsyncJob(loadFixture('v4.3', 'async_job_succeeded.json'), 'job_fixture_001', emptyMeta);
  assert.equal(jobOk.is_terminal, true);
  assert.equal(jobOk.request_id, 'req_fixture_001');
  assert.equal(jobOk.result?.ok, true);

  const jobFail = parseAsyncJob(loadFixture('v4.3', 'async_job_failed.json'), 'job_fixture_002', emptyMeta);
  assert.equal(jobFail.is_terminal, true);
  assert.equal(jobFail.error_code, 'SERVICE_UNAVAILABLE');

  const sess = parseSessionInfo(loadFixture('v4.3', 'session_create.json'), emptyMeta);
  assert.equal(sess.interpreter_mode, undefined);
  assert.equal(sess.effective_interpreter_mode, 'fresh');

  const status = parseSessionInfo(loadFixture('v4.3', 'session_status.json'), emptyMeta, 'session_get', true);
  assert.equal(status.status, 'active');
  assert.equal(status.remaining_ttl_seconds, 298);

  const list = parseSessionList(loadFixture('v4.3', 'session_list.json'), emptyMeta);
  assert.equal(list.total, 1);

  const sessExec = parseSessionResult(loadFixture('v4.3', 'session_execute.json'), 'sess_fixture_001', emptyMeta);
  assert.equal(sessExec.ok, true);
  assert.equal(sessExec.kernel_restarted, false);

  const upload = parseSessionFileUpload(loadFixture('v4.3', 'session_file_upload.json'), 'sess_fixture_001', emptyMeta);
  assert.equal(upload.path, 'data/orders.csv');
  assert.equal(upload.total_bytes, 128);

  const flist = parseSessionFileList(loadFixture('v4.3', 'session_file_list.json'), 'sess_fixture_001', emptyMeta);
  assert.equal(flist.total, 1);

  const installFixture = loadFixture('v4.3', 'session_install.json');
  const install = parseInstallResult(installFixture, 'sess_fixture_001', 'pip', emptyMeta);
  // Every documented field, and no field that the server never sends.
  assert.deepEqual(Object.keys(install).filter((key) => key !== 'meta').sort(), Object.keys(installFixture).sort());
  assert.equal(install.status, 'partial');
  assert.equal(install.skipped[0]?.suggested_name, 'pandas');

  const catalog = parsePackageCatalog(loadFixture('v4.3', 'packages_catalog.json'), emptyMeta);
  assert.equal(catalog.packages[0]?.name, 'pandas');
  assert.equal(catalog.coverage.preinstalled_manifest, true);

  const me = parseCallerCapabilities(loadFixture('v4.3', 'me_direct_pro.json'), emptyMeta);
  assert.equal(me.billing_channel, 'direct');
  assert.equal(me.tier, 'pro');
  assert.equal(me.limits.network_allowed_domains_enabled, true);
  assert.equal(me.quota.known, true);
  assert.equal(me.quota.remaining, 9950);

  const errVal = loadFixture('v4.3', 'error_validation.json').error as Record<string, string>;
  const valErr = makeAPIError(400, errVal.code!, {
    message: errVal.message,
    reason: errVal.reason,
    field: errVal.field,
  });
  assert.ok(valErr instanceof ValidationError);
  assert.equal(valErr.field, 'language');

  const errRl = loadFixture('v4.3', 'error_retryable.json').error as Record<string, string>;
  const rlMeta = parseResponseMeta(
    new Headers({ 'X-Quota-Limit': '500', 'X-Quota-Remaining': '0', 'X-Quota-Reset': '1798761600' }),
    errRl.retry_after
  );
  const rlErr = makeAPIError(429, errRl.code!, {
    message: errRl.message,
    reason: errRl.reason,
    retryAfter: rlMeta.retryAfter,
    retryAfterRaw: rlMeta.retryAfterRaw,
    meta: rlMeta,
  });
  assert.ok(rlErr instanceof RateLimitError);
  assert.equal(rlErr.retryAfter, 7);
  assert.equal(rlErr.quota?.remaining, 0);
  assert.equal(rlErr.quota?.resetAt, 1798761600);
});

test('v4.4 additive session fixtures parse cleanly', () => {
  const created = parseSessionInfo(loadFixture('v4.4', 'session_create_persistent.json'), emptyMeta);
  assert.equal(created.interpreter_mode, 'persistent');
  assert.equal(created.effective_interpreter_mode, 'persistent');

  const status = parseSessionInfo(loadFixture('v4.4', 'session_status_persistent.json'), emptyMeta, 'session_get', true);
  assert.equal(status.interpreter_mode, 'persistent');

  const execRes = parseSessionResult(loadFixture('v4.4', 'session_execute_restarted.json'), 'sess_v44_persistent_001', emptyMeta);
  assert.equal(execRes.ok, true);
  assert.equal(execRes.kernel_restarted, true);

  const sessList = parseSessionList(loadFixture('v4.4', 'session_list_persistent.json'), emptyMeta);
  assert.equal(sessList.total, 1);
  assert.equal(sessList.sessions[0]?.interpreter_mode, 'persistent');
  assert.equal(sessList.sessions[0]?.status, 'active');

  const normalRes = parseSessionResult(
    loadFixture('v4.4', 'session_execute_persistent_normal.json'),
    'sess_v44_persistent_001',
    emptyMeta
  );
  assert.equal(normalRes.ok, true);
  assert.equal(normalRes.kernel_restarted, false);
});

test('v4.4 results the server really sends: timeout, batch item without a result, output cut inside a character', () => {
  const timedOut = parseExecutionResult(loadFixture('v4.4', 'execute_result_timeout.json'), emptyMeta);
  assert.equal(timedOut.status, 'timeout');
  assert.equal(timedOut.stdout, 'step 1\nstep 2\n');
  assert.equal(timedOut.ok, false);

  const batch = parseBatchResult(loadFixture('v4.4', 'batch_result_item_not_executed.json'), 2, emptyMeta);
  assert.equal(batch.results[0]?.ok, true);
  assert.equal(batch.results[1]?.id, '');
  assert.equal(batch.results[1]?.created_at, '0001-01-01T00:00:00Z');
  assert.equal(batch.results[1]?.ok, false);

  const cut = parseExecutionResult(loadFixture('v4.4', 'execute_result_truncated_multibyte.json'), emptyMeta);
  assert.equal(cut.truncated, true);
  assert.ok(cut.stdout.endsWith('\uFFFD\uFFFD'));
});

test('values and fields of a newer server are passed through', () => {
  const run = parseExecutionResult(loadFixture('v4.4', 'forward_compat_execute_result.json'), emptyMeta);
  assert.equal(run.status, 'future_status');
  assert.equal(run.exit_code, 0);
  assert.equal(run.ok, false);

  const job = parseAsyncJob(loadFixture('v4.4', 'forward_compat_async_job.json'), 'job_future_001', emptyMeta);
  assert.equal(job.status, 'future_status');
  assert.equal(job.is_terminal, false);

  const session = loadFixture('v4.4', 'forward_compat_session_status.json');
  const list = parseSessionList({ sessions: [session], total: 1 }, emptyMeta);
  assert.equal(list.sessions[0]?.status, 'future_status');
  assert.equal(list.sessions[0]?.interpreter_mode, 'future_mode');
  assert.equal(list.sessions[0]?.effective_interpreter_mode, 'future_mode');
});

test('VERSION matches package.json', () => {
  assert.equal(VERSION, packageJSON.version);
});

test('the tests above cover every golden fixture', () => {
  for (const version of ['v4.3', 'v4.4']) {
    for (const name of fs.readdirSync(path.join(contractsRoot, version))) {
      assert.ok(loadedFixtures.has(`${version}/${name}`), `${version}/${name} has no test`);
    }
  }
});
