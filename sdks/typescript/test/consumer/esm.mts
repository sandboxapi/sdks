// Type-checked only (`npm run check`): a Node project without the DOM library must accept the built types.
import {
  ExecutionTimeoutError,
  SandboxAPI,
  UnknownOutcomeError,
  type AsyncJob,
  type ExecutionResult,
  type SessionInfo,
} from '../../dist/esm/index.js';

export async function use(client: SandboxAPI, chunks: string[]): Promise<ExecutionResult | undefined> {
  const outcome = await client.stream(
    { language: 'python3', code: 'print(1)' },
    { onStdout: (chunk) => chunks.push(chunk), onStderr: async (chunk) => void chunks.push(chunk) }
  );
  outcome.throwIfError();

  const session = await client.openSession({ language: 'python3', onKernelRestart: (run) => run.session_id });
  await session.close();

  try {
    return await client.execute({ language: 'python3', code: 'print(1)' });
  } catch (err) {
    if (err instanceof ExecutionTimeoutError) return err.result;
    if (err instanceof UnknownOutcomeError && !err.dispatched) return undefined;
    throw err;
  }
}

// Known values stay completable and comparable, and a value of a newer server is a plain string.
export function read(job: AsyncJob, info: SessionInfo): string {
  if (job.status === 'succeeded') return job.request_id ?? '';
  const status: string = job.status;
  return `${status} ${info.interpreter_mode ?? ''}`;
}
