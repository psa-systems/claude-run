-- SPEC-4.3.64 and SPEC-4.3.72: per-account web UI choices (nav groups, disclosures, seen "what is new").
-- Account 0 is a browser with no account row (loopback without a login, the legacy token login).
CREATE TABLE web_ui_prefs (
    account_id INTEGER NOT NULL,
    key TEXT NOT NULL,
    value TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (account_id, key)
);

-- SPEC-4.3.64: page views per navigation group per day, kept for 30 days.
CREATE TABLE web_page_visits (
    account_id INTEGER NOT NULL,
    day TEXT NOT NULL,
    nav_group TEXT NOT NULL,
    visits INTEGER NOT NULL,
    PRIMARY KEY (account_id, day, nav_group)
);
