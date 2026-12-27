import { expect, test } from '@playwright/test';
import { signIn } from '../lib/signIn';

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
    // base.html also carries a hidden `#op-error` toast with the same
    // `.banner.bad` classes, so scope to the one actually shown.
    await expect(page.locator('.banner.bad:visible')).toContainText('Error 404');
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

    // The account is already TOTP-enrolled (lib/bootstrap.ts), so the
    // password step hands off to the second factor; the original `next`
    // carries through as a hidden field (src/auth.rs login_submit).
    await signIn(page, '/actions');

    await expect(page).toHaveURL(/\/actions$/);
  });

  test('an anonymous unknown page renders the bare error page', async ({ page }) => {
    // A signed-out GET to an unknown path under the site proper is sent to
    // `/login` instead of 404ing (src/auth.rs require_token, SPEC-4.3.71: the
    // target carries through the sign-in), so the only way to reach the
    // fallback 404 handler while signed out is a path under a prefix that
    // bypasses the auth gate entirely; `/webhooks/` is one (src/auth.rs
    // require_token's exemption list).
    const resp = await page.goto('/webhooks/this-page-does-not-exist');
    expect(resp?.status()).toBe(404);
    await expect(page.locator('h1')).toHaveText('Page not found');
    await expect(page.getByRole('link', { name: 'Go to sign in' })).toBeVisible();
  });
});
