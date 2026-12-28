import { defineConfig, devices } from '@playwright/test';
import { env, STORAGE_STATE } from './lib/env';

// Minimal local E2E harness. `scripts/e2e.nu` boots a standalone claude-run
// (SQLite, no claude/yt/fj login needed for these UI checks) on `baseURL`
// before this config's tests run, and tears it down after.
export default defineConfig({
  testDir: './tests',
  fullyParallel: true,
  forbidOnly: !!process.env.CI,
  retries: process.env.CI ? 1 : 0,
  timeout: 30_000,
  expect: { timeout: 5_000 },
  reporter: [['list'], ['html', { open: 'never' }]],
  use: {
    baseURL: env.baseURL,
    trace: 'on-first-retry',
    screenshot: 'only-on-failure',
  },
  projects: [
    // One-time account bootstrap (first-run `/setup` + mandatory TOTP
    // enrollment); every other project depends on it and replays its
    // storageState instead of logging in again.
    {
      name: 'setup',
      testMatch: /global\.setup\.ts$/,
    },
    {
      name: 'ui',
      testMatch: /tests\/.*\.spec\.ts$/,
      dependencies: ['setup'],
      use: { ...devices['Desktop Chrome'], storageState: STORAGE_STATE },
    },
  ],
});
