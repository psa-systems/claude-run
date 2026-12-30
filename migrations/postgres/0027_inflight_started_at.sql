-- SPEC-4.3.57: see migrations/sqlite/0046_inflight_started_at.sql for the rationale.

ALTER TABLE run_inflight_jobs ADD COLUMN started_at TEXT;
