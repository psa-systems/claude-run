-- SPEC-3.18.2: each web account's notification preferences, desktop on and
-- email off by default. One row per `web_accounts` row, backfilled below for
-- every account that already exists; a later account-creation path inserts
-- its own default row the same way, no migration needed.
CREATE TABLE web_account_notification_prefs (
    account_id      INTEGER PRIMARY KEY REFERENCES web_accounts(id),
    desktop_enabled INTEGER NOT NULL DEFAULT 1,
    email_enabled   INTEGER NOT NULL DEFAULT 0,
    email_address   TEXT
);

INSERT INTO web_account_notification_prefs (account_id, desktop_enabled, email_enabled, email_address)
SELECT id, 1, 0, NULL FROM web_accounts;

-- SPEC-3.18.5, SPEC-3.18.6: a durable record of one raised login event,
-- surviving a daemon restart without re-firing. `kind` is `login_required` or
-- `login_expiring`. `dedup_key` is what a kind dedups on: the credential
-- source (`api_key` / `login`) for `login_required`, so at most one row stays
-- open per source at a time, or the refresh token's expiry timestamp for
-- `login_expiring`, so a later sign-in with a new expiry is eligible again.
-- `cleared_at` is NULL while the event is open; a `login_required` row is
-- cleared when its trip clears, and a `login_expiring` row is never cleared,
-- since it records a point in time rather than an active state.
CREATE TABLE notification_events (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    kind       TEXT NOT NULL,
    dedup_key  TEXT NOT NULL,
    message    TEXT NOT NULL,
    created_at TEXT NOT NULL,
    cleared_at TEXT
);
CREATE INDEX idx_notification_events_open ON notification_events(kind, dedup_key, cleared_at);
