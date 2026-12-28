import { readFile } from 'node:fs/promises';
import type { Page } from '@playwright/test';
import { expect } from '@playwright/test';
import { env, TOTP_SECRET_FILE } from './env';
import { currentTotpCode, msUntilNextTotpStep } from './totp';

// Drives a fresh username/password + TOTP login from a signed-out page.
// Retries the TOTP step once if the server refuses it as a replay (see
// `msUntilNextTotpStep`'s comment): the second attempt waits out the current
// 30s step first, so it always presents a code the server has not seen yet.
export async function signIn(page: Page, next?: string) {
  await page.goto(next ? `/login?next=${encodeURIComponent(next)}` : '/login');
  await page.locator('#username').fill(env.adminUsername);
  await page.locator('#password').fill(env.adminPassword);
  await page.locator('form.auth button[type="submit"]').click();
  await expect(page).toHaveURL(/\/login\/2fa/);

  const secret = await readFile(TOTP_SECRET_FILE, 'utf8');
  for (let attempt = 0; ; attempt++) {
    await page.locator('#code').fill(currentTotpCode(secret));
    await page.locator('form button[type="submit"]').click();
    if (!/\/login\/2fa/.test(page.url()) || attempt >= 2) {
      return;
    }
    await page.waitForTimeout(msUntilNextTotpStep());
  }
}
