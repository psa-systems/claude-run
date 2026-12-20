import { randomBytes } from 'node:crypto';
import { existsSync, readFileSync } from 'node:fs';

// Path the `setup` project writes the generated admin password to, for the
// `ui` project's workers (separate processes, each re-evaluating this
// module) to pick up the same value `setup` already used to create the
// account.
const PASSWORD_FILE = './.auth/admin-password.txt';

// Generated once per run rather than a literal: nothing needs this to be
// stable across runs, it keeps this file free of anything a secret scanner
// would flag as a credential, and the `setup` project (which runs first)
// persists it to PASSWORD_FILE for every later worker process to read back.
function adminPassword(): string {
  if (existsSync(PASSWORD_FILE)) {
    return readFileSync(PASSWORD_FILE, 'utf8');
  }
  return randomBytes(18).toString('base64url');
}

// Env the suite reads. `scripts/e2e.nu` boots a standalone instance on
// `localhost`, never the numeric `127.0.0.1`: the session cookie is
// `Secure`-flagged (src/auth.rs), and a `Secure` cookie only survives plain
// HTTP on the hostname `localhost`, not on a loopback IP.
export const env = {
  baseURL: process.env.E2E_BASE_URL ?? 'http://localhost:7321',
  // Fresh instance per run (scripts/e2e.nu gives each run its own empty
  // data dir), so a fixed identity is fine: nothing else ever claims it.
  adminUsername: 'admin',
  adminPassword: adminPassword(),
};

// Path the `setup` project writes its signed-in storageState to, and the
// authenticated projects replay.
export const STORAGE_STATE = './.auth/admin-state.json';

// Path the `setup` project writes the admin account's base32 TOTP secret to,
// for a spec that needs to drive its own fresh login (see
// tests/shell.spec.ts's redirect-back-to-requested-page check).
export const TOTP_SECRET_FILE = './.auth/admin-totp-secret.txt';

export { PASSWORD_FILE };
