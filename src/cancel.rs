//! In-flight run cancellation registry.
//!
//! The daemon dispatches each run on a detached task with no stored handle.
//! To cancel a run on demand we keep a per-`run_id` [`CancellationToken`] in a
//! process-wide registry. `run_action_inner` registers its token at
//! `run_begin` and drops it when the run ends; the `POST /runs/:id/cancel`
//! handler (and the `claude-run cancel` CLI that delegates to it) trips the
//! token.
//!
//! Tripping the token does three things downstream, in this order:
//! 1. the per-job pipeline terminates the in-flight claude child (SIGTERM,
//!    grace, then SIGKILL on its process group) - see [`crate::claude`],
//! 2. the in-flight job still runs its `post` phase with a synthesized
//!    cancelled `$claude_result` - see [`crate::job`],
//! 3. the run loop stops launching further jobs and finalizes with
//!    [`crate::exit::CANCELLED`].
//!
//! A `std::sync::Mutex` (not the tokio one) guards the map: every operation is
//! a trivial, non-blocking map lookup, so no lock is ever held across an
//! `.await`, and [`RegistryGuard`] can unregister from a `Drop` impl.
//!
//! SPEC-3.7.1 through SPEC-3.7.3: process-wide cancellation tokens, no cross-process cancellation;
//! SIGTERM then grace then SIGKILL on the whole process group; a synthesized
//! cancelled `post` result; exit 130.
//!
//! SPEC-3.7.6: a run registered with [`RunRegistry::register_per_job`] also
//! holds one child token per job in its batch ([`RunRegistry::register_job`]).
//! Tripping a child stops only that job; tripping the run's token trips every
//! child, because a child token is cancelled with its parent.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

pub use tokio_util::sync::CancellationToken;

/// SPEC-3.7.1 through SPEC-3.7.3: process-wide, in-memory cancellation registry; no cross-process
/// cancellation.
///
/// Process-wide map of in-flight `run_id` -> its cancellation token. Cheap to
/// clone (the map lives behind an `Arc`); the daemon hands the same handle to
/// both the dispatcher (registers) and the API state (cancels).
#[derive(Clone, Default)]
pub struct RunRegistry {
    inner: Arc<Mutex<HashMap<i64, RunEntry>>>,
}

/// One in-flight run: its token, its action kind (named when a per-job cancel
/// is refused), and, for a kind that supports per-job cancel, the child token
/// of every job still in its batch.
struct RunEntry {
    token: CancellationToken,
    kind: &'static str,
    jobs: Option<HashMap<String, CancellationToken>>,
}

/// SPEC-3.7.6: the result of a per-job cancel request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum JobCancel {
    /// The job's token was tripped.
    Cancelled,
    /// No such run is in flight in this process.
    RunNotInFlight,
    /// The run is in flight but the job is not in its batch (it finished, or
    /// it was never in the run).
    NotInBatch,
    /// The run's action kind does not support per-job cancel.
    Unsupported { kind: &'static str },
}

impl RunRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    /// Register a fresh token for `run_id` and return it. The run holds the
    /// returned clone for the duration of the run. `kind` is the action kind
    /// (`ActionKind::as_str`); a run registered here refuses a per-job cancel.
    pub fn register(&self, run_id: i64, kind: &'static str) -> CancellationToken {
        self.insert(run_id, kind, None)
    }

    /// SPEC-3.7.6: as [`Self::register`], for a run whose jobs can each be
    /// cancelled alone; every job then registers its own child token through
    /// [`Self::register_job`].
    pub fn register_per_job(&self, run_id: i64, kind: &'static str) -> CancellationToken {
        self.insert(run_id, kind, Some(HashMap::new()))
    }

    fn insert(
        &self,
        run_id: i64,
        kind: &'static str,
        jobs: Option<HashMap<String, CancellationToken>>,
    ) -> CancellationToken {
        let token = CancellationToken::new();
        self.inner.lock().unwrap().insert(
            run_id,
            RunEntry {
                token: token.clone(),
                kind,
                jobs,
            },
        );
        token
    }

    /// SPEC-3.7.6: the child token for job `key` of run `run_id`, registered
    /// so [`Self::cancel_job`] can trip it. `parent` is the run's own token;
    /// when the run is not registered here (the standalone `claude-run run`
    /// path) the child is still derived from it but nothing can cancel it
    /// alone.
    pub fn register_job(
        &self,
        run_id: i64,
        key: &str,
        parent: &CancellationToken,
    ) -> CancellationToken {
        let child = parent.child_token();
        if let Some(RunEntry {
            jobs: Some(jobs), ..
        }) = self.inner.lock().unwrap().get_mut(&run_id)
        {
            jobs.insert(key.to_string(), child.clone());
        }
        child
    }

    /// SPEC-3.7.6: drop job `key`'s token once it leaves the batch.
    pub fn unregister_job(&self, run_id: i64, key: &str) {
        if let Some(RunEntry {
            jobs: Some(jobs), ..
        }) = self.inner.lock().unwrap().get_mut(&run_id)
        {
            jobs.remove(key);
        }
    }

    /// SPEC-3.7.6: whether run `run_id` is in flight in this process and takes
    /// a per-job cancel, so the run page shows a per-job Cancel button.
    pub fn supports_job_cancel(&self, run_id: i64) -> bool {
        matches!(
            self.inner.lock().unwrap().get(&run_id),
            Some(RunEntry { jobs: Some(_), .. })
        )
    }

    /// SPEC-3.7.6: trip job `key`'s token in run `run_id`, leaving the run's
    /// own token and every sibling untouched.
    pub fn cancel_job(&self, run_id: i64, key: &str) -> JobCancel {
        let map = self.inner.lock().unwrap();
        let Some(entry) = map.get(&run_id) else {
            return JobCancel::RunNotInFlight;
        };
        let Some(jobs) = &entry.jobs else {
            return JobCancel::Unsupported { kind: entry.kind };
        };
        match jobs.get(key) {
            Some(token) => {
                token.cancel();
                JobCancel::Cancelled
            }
            None => JobCancel::NotInBatch,
        }
    }

    /// Drop the token for `run_id`. Called when the run finishes (any path).
    pub fn unregister(&self, run_id: i64) {
        self.inner.lock().unwrap().remove(&run_id);
    }

    /// Trip the token for `run_id` if it is currently in flight. Returns
    /// `true` if a run was found and signalled, `false` if no such run is
    /// registered (already finished, never existed, or running in another
    /// process) - the caller treats `false` as an idempotent no-op.
    pub fn cancel(&self, run_id: i64) -> bool {
        match self.inner.lock().unwrap().get(&run_id) {
            Some(entry) => {
                entry.token.cancel();
                true
            }
            None => false,
        }
    }

    /// SPEC-2.2.1 through SPEC-2.2.2: the shutdown path trips every in-flight run's token before
    /// waiting for the run registry to drain.
    ///
    /// Trip every in-flight run's token at once, for graceful
    /// shutdown. Returns the run ids that were signalled (arbitrary order).
    /// Each tripped run tears down through the same path as a single cancel:
    /// the claude child is terminated, `post` runs with a synthesized cancelled
    /// result, and the run finalizes with `exit::CANCELLED`, unregistering
    /// itself here on the way out.
    pub fn cancel_all(&self) -> Vec<i64> {
        let map = self.inner.lock().unwrap();
        for entry in map.values() {
            entry.token.cancel();
        }
        map.keys().copied().collect()
    }

    /// SPEC-2.2.1 through SPEC-2.2.2: the drain check the shutdown path polls after
    /// [`Self::cancel_all`].
    ///
    /// True when no run is registered, i.e. every in-flight run has finalized
    /// and unregistered. The shutdown path polls this to know the cancel
    /// requests it issued have drained.
    pub fn is_empty(&self) -> bool {
        self.inner.lock().unwrap().is_empty()
    }
}

/// RAII guard that unregisters a run's token on drop, so the registry is
/// cleaned up even when the run loop returns early via `?`. A `None` registry
/// (the standalone `claude-run run` path, which has no daemon to cancel
/// through) makes the guard a no-op.
pub struct RegistryGuard<'a> {
    pub registry: Option<&'a RunRegistry>,
    pub run_id: i64,
}

impl Drop for RegistryGuard<'_> {
    fn drop(&mut self) {
        if let Some(r) = self.registry {
            r.unregister(self.run_id);
        }
    }
}

/// SPEC-3.7.6: unregisters one job's token on drop, so a job that finishes,
/// errors, or is dropped unpolled leaves the batch.
pub struct JobRegistryGuard {
    pub registry: Option<RunRegistry>,
    pub run_id: i64,
    pub key: String,
}

impl Drop for JobRegistryGuard {
    fn drop(&mut self) {
        if let Some(r) = &self.registry {
            r.unregister_job(self.run_id, &self.key);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cancel_unknown_run_is_noop() {
        let reg = RunRegistry::new();
        assert!(!reg.cancel(42));
    }

    #[test]
    fn register_then_cancel_trips_token() {
        let reg = RunRegistry::new();
        let token = reg.register(7, "scripted");
        assert!(!token.is_cancelled());
        assert!(reg.cancel(7));
        assert!(token.is_cancelled());
    }

    #[test]
    fn unregister_drops_the_token() {
        let reg = RunRegistry::new();
        let _ = reg.register(9, "scripted");
        reg.unregister(9);
        // No longer in flight, so cancel is a no-op.
        assert!(!reg.cancel(9));
    }

    #[test]
    fn cancel_all_trips_every_token_and_returns_ids() {
        let reg = RunRegistry::new();
        let a = reg.register(1, "scripted");
        let b = reg.register(2, "scripted");
        assert!(!reg.is_empty());
        let mut ids = reg.cancel_all();
        ids.sort_unstable();
        assert_eq!(ids, vec![1, 2]);
        assert!(a.is_cancelled());
        assert!(b.is_cancelled());
        // cancel_all signals but does not unregister; the runs unregister
        // themselves as they finalize.
        assert!(!reg.is_empty());
    }

    #[test]
    fn empty_registry_reports_empty() {
        let reg = RunRegistry::new();
        assert!(reg.is_empty());
        assert!(reg.cancel_all().is_empty());
        let _ = reg.register(5, "scripted");
        assert!(!reg.is_empty());
        reg.unregister(5);
        assert!(reg.is_empty());
    }

    #[test]
    fn guard_unregisters_on_drop() {
        let reg = RunRegistry::new();
        let _token = reg.register(3, "scripted");
        {
            let _guard = RegistryGuard {
                registry: Some(&reg),
                run_id: 3,
            };
        }
        assert!(!reg.cancel(3));
    }

    #[test]
    fn cancel_job_trips_only_that_job() {
        let reg = RunRegistry::new();
        let run = reg.register_per_job(11, "youtrack");
        let a = reg.register_job(11, "PROJ-1", &run);
        let b = reg.register_job(11, "PROJ-2", &run);
        assert_eq!(reg.cancel_job(11, "PROJ-1"), JobCancel::Cancelled);
        assert!(a.is_cancelled());
        assert!(!b.is_cancelled());
        assert!(!run.is_cancelled());
    }

    #[test]
    fn run_cancel_still_trips_every_job() {
        let reg = RunRegistry::new();
        let run = reg.register_per_job(12, "youtrack");
        let a = reg.register_job(12, "PROJ-1", &run);
        let b = reg.register_job(12, "PROJ-2", &run);
        assert!(reg.cancel(12));
        assert!(a.is_cancelled());
        assert!(b.is_cancelled());
    }

    #[test]
    fn cancel_job_names_why_nothing_was_cancelled() {
        let reg = RunRegistry::new();
        assert_eq!(reg.cancel_job(13, "PROJ-1"), JobCancel::RunNotInFlight);
        let run = reg.register_per_job(13, "youtrack");
        assert!(reg.supports_job_cancel(13));
        assert_eq!(reg.cancel_job(13, "PROJ-9"), JobCancel::NotInBatch);
        let _job = reg.register_job(13, "PROJ-1", &run);
        {
            let _guard = JobRegistryGuard {
                registry: Some(reg.clone()),
                run_id: 13,
                key: "PROJ-1".to_string(),
            };
        }
        assert_eq!(reg.cancel_job(13, "PROJ-1"), JobCancel::NotInBatch);
        let _ = reg.register(14, "scripted");
        assert!(!reg.supports_job_cancel(14));
        assert_eq!(
            reg.cancel_job(14, "PROJ-1"),
            JobCancel::Unsupported { kind: "scripted" }
        );
    }
}
