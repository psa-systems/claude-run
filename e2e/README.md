# claude-run E2E suite

A small Playwright suite that drives a standalone claude-run instance in a real
browser. It exercises what a browser actually renders (CSS layout, client-side
tour dismissal, the palette cookie) rather than what the router's own
`oneshot` tests in `src/web/mod.rs` can observe from an HTTP response alone.

## Running it

From the repo root:

```nu
just e2e
```

That boots a throwaway claude-run (SQLite, an empty `/config`/`/data`/`/state`,
no `claude`/`yt`/`fj` login) on `http://localhost:7321` (`scripts/e2e.nu`),
runs the suite against it, and tears the instance down afterward whether the
suite passed or not.

To run the suite by hand against an instance you are already booting
yourself (`cargo run -- serve --no-socket` with the `CLAUDE_RUN_*_DIR`
variables pointed at empty directories), set `require_auth_on_loopback = true`
under `[web]` in that instance's `config.toml` first: a loopback bind skips
the auth gate by default (src/auth.rs `auth_required`), so `/setup` and
`/login` are never even mounted without it, and the suite's bootstrap has
nothing to post to.

```nu
cd e2e
npm ci
npx playwright install chromium
npx playwright test          # add --headed to watch it, or --ui for the UI mode
npx playwright show-report   # after a run
```

Set `E2E_BASE_URL` to point at a different host/port than the default
`http://localhost:7321`.

## Why `localhost`, never `127.0.0.1`

The session cookie claude-run sets (`claude_run_session`, `src/auth.rs`) is
`Secure`-flagged. A `Secure` cookie only survives plain HTTP on the hostname
`localhost`; a bare loopback IP does not get the same carve-out in Chromium.
`lib/env.ts` defaults `E2E_BASE_URL` accordingly - keep any override on
`localhost` too, or sign-in will silently not stick.

## Structure

```
e2e/
  playwright.config.ts   two projects: `setup` (bootstrap), `ui` (the specs)
  lib/
    env.ts                baseURL, the fixed E2E admin identity, storageState/secret file paths
    totp.ts                parse the otpauth URL, compute a current 6-digit code
    bootstrap.ts           first-run /setup + the mandatory TOTP enrollment (no bypass exists)
    signIn.ts               drives a fresh username/password + TOTP login from a signed-out page
  tests/
    global.setup.ts        project `setup`: bootstrap the one admin account, save storageState + TOTP secret
    shell.spec.ts           claude-run#344: nav to /runs, /actions, /admin; six palettes x light/dark; the redirect-back-to-requested-page login; the HTML error pages (authenticated and anonymous)
    tour.spec.ts            claude-run#351: dismissing the "what is new" tour hides the side-nav link with no reload; /settings reopens it
    action-editor.spec.ts   claude-run#364: the action editor's two-column grid at a wide viewport, one column at a 390px mobile viewport
```

There is exactly one account for the whole run, created once by the `setup`
project; `ui` specs replay its signed-in `storageState` (`.auth/admin-state.json`,
gitignored, regenerated every run). `tour.spec.ts` is the one exception: it
needs the account's tour-dismissal state still pending when it runs, so it
drives its own fresh login with the TOTP secret `setup` also saved
(`.auth/admin-totp-secret.txt`) instead of replaying the shared session.

## CI

Not wired into `.forgejo/workflows/` yet: the triggering issue's own proposed
approach defers this to "a workflow on PRs into develop once stable". Run
`just e2e` locally until then.
