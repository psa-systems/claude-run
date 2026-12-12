# Notifications

Full text of the `CLAUDE.md` convention on this topic. The index in `CLAUDE.md` links this page.

## Data model

Two tables hold notification state, created by migrations `0044_notifications.sql` (SQLite) and `0025_notifications.sql` (PostgreSQL).

- `notification_events` holds one row per event: `kind`, `dedup_key`, `message`, `created_at` and `cleared_at`. An event is open while `cleared_at` is NULL.
- `web_account_notification_prefs` holds one row per web account: `desktop_enabled` (default on), `email_enabled` (default off) and `email_address`.

Every code path that inserts a `web_accounts` row also inserts the account's default preferences row in the same transaction (`create_account` and `accept_invite` in `src/web_admin.rs`). Removing an account deletes its preferences row. The migration backfilled a row for every account that existed when it ran.

## Raising and clearing events

`src/notifications.rs` raises two kinds of event: `login_required` when the readiness gate trips, and `login_expiring` when the Claude login's refresh token is within 24 hours of expiry.

- `raise` inserts an event unless an open one with the same `(kind, dedup_key)` exists, so a repeated trip inserts nothing until the first event is cleared.
- For `login_required` the dedup key is the credential source (`login` or `api_key`). `clear_login_required` sets `cleared_at` for that source, and the next trip raises a new event.
- A message holds the instance name, a short detail and, when `public_url` is set, a link to Settings. It never holds a credential value.

## Desktop channel

A browser shows each open event once, while a signed-in tab is open.

- `GET /notifications/current` returns the signed-in account's open events as a JSON list of `{id, kind, message}`, oldest first (`desktop_feed`). It is behind the normal auth gate and answers `Cache-Control: no-store`.
- The list is empty when the account's `desktop_enabled` is off. An account with no preferences row is a `500` that names the account id and is logged at `error`, never an empty list. A request with no account session (a legacy token session or a bearer client) is `403`.
- `assets/notifications.js` is served at `/static/notifications.js` and loaded by `templates/base.html` only for a signed-in account session. It polls every 30 seconds.
- The script shows a browser notification for each event id it has not shown before, only when `Notification.permission` is `granted`. Shown ids are kept in `localStorage` under `claude-run.notified-events` and pruned to the ids still open.
- Every failure (a non-2xx response, an unexpected payload shape, a storage or notification error) is written to the console with `console.error` and shown in a `role="alert"` banner at the bottom of the page. The next good poll removes the banner.

The page that asks the browser for notification permission is not part of this channel. Until permission is granted, the script shows nothing and keeps no record of the events it skipped, so they appear once permission is granted.
