import { expect, test } from '@playwright/test';
import { signIn } from '../lib/signIn';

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
  // The tour has a fixed, small number of steps (tour.html's `S` array); loop
  // generously past that so a step added later doesn't strand this test.
  for (let i = 0; i < 10; i++) {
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
