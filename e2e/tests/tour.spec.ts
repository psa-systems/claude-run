import { readFile } from 'node:fs/promises';
import { expect, test, type Page } from '@playwright/test';
import { env, TOTP_SECRET_FILE } from '../lib/env';
import { currentTotpCode } from '../lib/totp';

// claude-run#351: dismissing the "what is new" tour with "Do not show this
// again" ticked hides the side-nav link immediately, with no page reload, and
// the /settings card reopens it.
//
// Starts signed out and drives its own login rather than replaying the `ui`
// project's storageState: this is the only spec that dismisses the tour, and
// it needs the shared admin account's tour-dismissal state (per-account
// server state, src/web/shell.rs whats_new_*) to still be pending when it
// runs, which a borrowed, already-navigated session cannot guarantee as
// cleanly as a fresh login does.
test.use({ storageState: { cookies: [], origins: [] } });

async function signIn(page: Page) {
  await page.goto('/login');
  await page.locator('#username').fill(env.adminUsername);
  await page.locator('#password').fill(env.adminPassword);
  await page.locator('form.auth button[type="submit"]').click();
  await expect(page).toHaveURL(/\/login\/2fa/);
  const secret = await readFile(TOTP_SECRET_FILE, 'utf8');
  await page.locator('#code').fill(currentTotpCode(secret));
  await page.locator('form button[type="submit"]').click();
}

test('dismissing the tour hides the side-nav link with no reload, and /settings reopens it', async ({
  page,
}) => {
  await signIn(page);
  await expect(page).toHaveURL(/\/$/);

  // A fresh, never-dismissed account sees the tour on its first Overview
  // visit (src/web/shell.rs: shell.whats_new = current == "Overview" &&
  // (forced || !dismissed)).
  await expect(page.locator('#tour')).toBeVisible();
  await expect(page.locator('#whats-new-link')).toBeVisible();

  let navigated = false;
  page.on('framenavigated', () => {
    navigated = true;
  });

  await expect(page.locator('#tour-dismiss')).toBeChecked();
  for (let i = 0; i < 4; i++) {
    const done = page.locator('[data-tour="done"]');
    if (await done.isVisible()) {
      await done.click();
      break;
    }
    await page.locator('[data-tour="next"]').click();
  }

  await expect(page.locator('#tour')).toBeHidden();
  await expect(page.locator('#whats-new-link')).toBeHidden();
  expect(navigated).toBe(false);

  // Still hidden after a real reload: dismissal is persisted server-side, not
  // just a DOM mutation (POST /ui/prefs, src/web/shell.rs prefs_save).
  await page.reload();
  await expect(page.locator('#whats-new-link')).toBeHidden();
  await expect(page.locator('#tour')).toBeHidden();

  await page.goto('/settings');
  const replayLink = page.locator('#section-whats-new a[href="/?whats-new=1"]');
  await expect(replayLink).toHaveText('Show the What is new tour again');
  await replayLink.click();

  await expect(page).toHaveURL(/\/\?whats-new=1$/);
  await expect(page.locator('#tour')).toBeVisible();
});
