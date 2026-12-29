import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const sdkRoot = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');

/** $SANDBOXAPI_CONTRACTS_DIR, then the contracts folder next to this SDK, then the one inside it. */
export const contractsRoot =
  process.env.SANDBOXAPI_CONTRACTS_DIR ??
  [path.join(sdkRoot, '../contracts'), path.join(sdkRoot, 'contracts')].find((dir) => fs.existsSync(dir)) ??
  path.join(sdkRoot, '../contracts');

export function readJSON(file: string): Record<string, unknown> {
  return JSON.parse(fs.readFileSync(file, 'utf8')) as Record<string, unknown>;
}

export const loadedFixtures = new Set<string>();

export function loadFixture(version: string, name: string): Record<string, unknown> {
  loadedFixtures.add(`${version}/${name}`);
  return readJSON(path.join(contractsRoot, version, name));
}

export const packageJSON = readJSON(path.join(sdkRoot, 'package.json'));
