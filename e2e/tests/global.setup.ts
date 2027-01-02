import { mkdir, writeFile } from 'node:fs/promises';
import { dirname } from 'node:path';
import { test as setup } from '@playwright/test';
import { bootstrapAdmin } from '../lib/bootstrap';
import { env, PASSWORD_FILE, STORAGE_STATE, TOTP_SECRET_FILE } from '../lib/env';

// Runs once, before every other project: complete first-run `/setup` and
// mandatory TOTP enrollment (see lib/bootstrap.ts), then persist the signed-in
// session (for the `ui` project to replay without logging in again), the
// generated password (for a `ui` worker's own, separately-evaluated copy of
// lib/env.ts to read back), and the TOTP secret (for a spec that needs a
// fresh login of its own).
setup('bootstrap the first admin account', async ({ request }) => {
  const secret = await bootstrapAdmin(request, env.adminUsername, env.adminPassword);
  await mkdir(dirname(STORAGE_STATE), { recursive: true });
  await request.storageState({ path: STORAGE_STATE });
  await writeFile(PASSWORD_FILE, env.adminPassword);
  await writeFile(TOTP_SECRET_FILE, secret);
});
