-- SPEC-3.12.11: the finalize failure (path, redacted cause, tip commit) of one
-- attempt, so the next attempt can tell an exact repeat from a new failure.
CREATE TABLE attempt_failures (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    action_name TEXT NOT NULL,
    job_key TEXT NOT NULL,
    attempt INTEGER NOT NULL,
    path TEXT NOT NULL,
    cause TEXT NOT NULL,
    tip_sha TEXT,
    recorded_at TEXT NOT NULL,
    UNIQUE (action_name, job_key, attempt)
);
