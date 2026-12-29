// The CommonJS build, type-checked under the same settings as esm.mts.
import sdk = require('../../dist/cjs/index.js');

export const client: sdk.SandboxAPI = new sdk.SandboxAPI({ directKey: 'sbx_example' });
export const health: Promise<sdk.HealthStatus> = client.health();
