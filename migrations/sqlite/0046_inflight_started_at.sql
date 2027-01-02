-- SPEC-4.3.57: when a job got its concurrency permit and started in its run, so the dashboard's elapsed
-- time is the job's own, not the run's. NULL on a row written before this column existed; the reader
-- falls back to the run's `started_at` for it.
ALTER TABLE run_inflight_jobs ADD COLUMN started_at TEXT;
