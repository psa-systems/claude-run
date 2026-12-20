import { readFile } from 'node:fs/promises';
import { expect, test } from '@playwright/test';
import { TOTP_SECRET_FILE } from '../lib/env';
import { currentTotpCode } from '../lib/totp';

// claude-run#344: the shell nav (/admin, /runs, /actions), six palettes in
// light and dark, and the HTML error pages.

test.describe('shell navigation', () => {
  test('the side nav reaches /runs, /actions and /admin', async ({ page }) => {
    await page.goto('/');

    await page.locator('nav.side a.nl[href="/runs"]').click();
    await expect(page).toHaveURL(/\/runs$/);
    await expect(page.locator('nav.side a.nl[href="/runs"]')).toHaveAttribute(
      'aria-current',
      'page',
    );

    await page.locator('nav.side a.nl[href="/actions"]').click();
    await expect(page).toHaveURL(/\/actions$/);
    await expect(page.locator('nav.side a.nl[href="/actions"]')).toHaveAttribute(
      'aria-current',
      'page',
    );

    await page.locator('nav.side a.nl[href="/admin"]').click();
    await expect(page).toHaveURL(/\/admin$/);
    await expect(page.locator('nav.side a.nl[href="/admin"]')).toHaveAttribute(
      'aria-current',
      'page',
    );
  });

  test('an authenticated unknown page renders the shell-wrapped error page', async ({ page }) => {
    const resp = await page.goto('/this-page-does-not-exist');
    expect(resp?.status()).toBe(404);
    await expect(page.locator('h1')).toHaveText('Page not found');
    await expect(page.locator('.banner.bad')).toContainText('Error 404');
    await expect(page.getByRole('link', { name: 'Go to the Overview' })).toBeVisible();
  });
});

test.describe('appearance: six palettes in light and dark', () => {
  const palettes = ['clarence', 'graphite', 'phosphor', 'dusk', 'gruvbox', 'hc'];

  for (const palette of palettes) {
    for (const mode of ['light', 'dark'] as const) {
      test(`${palette} renders in ${mode} mode`, async ({ page }) => {
        await page.goto('/');
        await page.locator('#palette-pick').selectOption(palette);
        await page.locator(`.seg button[data-mode="${mode}"]`).click();

        const html = page.locator('html');
        await expect(html).toHaveAttribute('data-palette', palette);
        await expect(html).toHaveAttribute('data-mode', mode);
        await expect(page.locator(`.seg button[data-mode="${mode}"]`)).toHaveAttribute(
          'aria-pressed',
          'true',
        );

        // The choice is a `document.cookie`, applied with no reload, and
        // survives one (src/web/shell.rs APPEARANCE_COOKIE).
        await page.reload();
        await expect(html).toHaveAttribute('data-palette', palette);
        await expect(html).toHaveAttribute('data-mode', mode);
      });
    }
  }
});

test.describe('signed out', () => {
  test.use({ storageState: { cookies: [], origins: [] } });

  test('/login returns to the page that was originally requested', async ({ page }) => {
    await page.goto('/actions');
    await expect(page).toHaveURL(/\/login\?next=%2Factions/);

    await page.locator('#username').fill('admin');
    await page.locator('#password').fill('correct-horse-battery-staple-9');
    await page.locator('form.auth button[type="submit"]').click();

    // The account is already TOTP-enrolled (lib/bootstrap.ts), so the
    // password step hands off to the second factor; the original `next`
    // carries through as a hidden field (src/auth.rs login_submit).
    await expect(page).toHaveURL(/\/login\/2fa/);
    const secret = await readFile(TOTP_SECRET_FILE, 'utf8');
    await page.locator('#code').fill(currentTotpCode(secret));
    await page.locator('form button[type="submit"]').click();

    await expect(page).toHaveURL(/\/actions$/);
  });

  test('an anonymous unknown page renders the bare error page', async ({ page }) => {
    const resp = await page.goto('/this-page-does-not-exist');
    expect(resp?.status()).toBe(404);
    await expect(page.locator('h1')).toHaveText('Page not found');
    await expect(page.getByRole('link', { name: 'Go to sign in' })).toBeVisible();
  });
});
