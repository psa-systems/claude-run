import { expect, test } from '@playwright/test';

// claude-run#364: the action editor's CSS grid (templates/form_macros.html
// form_styles(), `grid-template-columns: repeat(auto-fit, minmax(min(420px,
// 100%), 1fr))`) renders two columns once the form is wide enough for both
// at >= 420px, one column below that. There is no media query, so the
// assertion compares the two `.form-col` bounding boxes rather than a
// breakpoint value.
test.describe('new-action editor grid', () => {
  test('two columns at a 1440px viewport', async ({ page }) => {
    await page.setViewportSize({ width: 1440, height: 900 });
    await page.goto('/actions/new/youtrack');

    const columns = page.locator('form.form-grid > .form-col');
    await expect(columns).toHaveCount(2);

    const first = await columns.nth(0).boundingBox();
    const second = await columns.nth(1).boundingBox();
    if (!first || !second) {
      throw new Error('could not measure the editor grid columns');
    }
    // Side by side: same row, different horizontal position.
    expect(second.x).toBeGreaterThan(first.x + first.width - 1);
    expect(Math.abs(second.y - first.y)).toBeLessThan(5);
  });

  test('one column at a 390px viewport', async ({ page }) => {
    await page.setViewportSize({ width: 390, height: 844 });
    await page.goto('/actions/new/youtrack');

    const columns = page.locator('form.form-grid > .form-col');
    await expect(columns).toHaveCount(2);

    const first = await columns.nth(0).boundingBox();
    const second = await columns.nth(1).boundingBox();
    if (!first || !second) {
      throw new Error('could not measure the editor grid columns');
    }
    // Stacked: same horizontal position, second column below the first.
    expect(Math.abs(second.x - first.x)).toBeLessThan(5);
    expect(second.y).toBeGreaterThanOrEqual(first.y + first.height - 1);
  });
});
