//! Whether the daemon has what it needs to run an agent at all.
//!
//! Setup is not finished when the web administrator exists: the runner's whole
//! job is spawning `claude`, and an instance with no Claude credential cannot do
//! it. Before this gate, a fresh container polled YouTrack every tick, logged an
//! error per action per tick, and would have dispatched a run that could only
//! fail at the `claude` invocation. That is noise that hides real failures, and
//! it burns attempts against `max_attempts_per_key`.
//!
//! So the scheduler, the dispatcher and the trigger endpoint all ask here first,
//! exactly as they ask [`crate::pause`]. The two states are deliberately
//! distinct: a pause is an operator decision to stop, and unready is an instance
//! that was never finished. They read differently in the log and on the page.
//!
//! A credential counts when any of these hold, so a host install with an
//! existing login is unaffected:
//!
//! - `<agent config dir>/.credentials.json` exists (on a host that is the
//!   symlink [`crate::agent_home`] points at the operator's login; in a
//!   container it is the file the `/setup` sign-in wrote).
//! - An Anthropic API key is stored (Settings -> Auth).
//! - `ANTHROPIC_API_KEY` is set in the daemon's environment.
//!
//! There is a second, independent not-ready axis: a login that WAS
//! present but has expired or been revoked. `.credentials.json` stays on disk in
//! that case, so the credential check above keeps answering ready; nothing here
//! reads the file's own expiry. Instead, [`ReadinessGate::trip_login_required`] is called from every
//! place that actually talks to the CLI and can observe the CLI say so:
//! [`crate::claude::ClaudeInvoker::invoke`] (structured `authentication_failed`
//! on the stream) and the `claude auth status --json` probe. The two axes are
//! logged independently, each exactly once per transition: the credential axis
//! keeps its existing once-per-direction log, and the login-required axis is
//! logged solely by [`ReadinessGate::trip_login_required`] /
//! [`ReadinessGate::clear_login_required_for`], guarded so a repeated trip (or a
//! probe re-confirming an already-tripped state) writes nothing further.
//!
//! SPEC-3.7.1 through SPEC-3.7.3: the three credential sources, checked in priority order
//! (`.credentials.json` file, then a stored API key, then `ANTHROPIC_API_KEY`),
//! and the rule that a login-required trip overrides a present-but-expired
//! credential.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use chrono::{DateTime, Utc};

use crate::db::DbPool;
use crate::service_auth::ApiKeyHandle;

/// Why the daemon is not ready, phrased for a log line and a page banner.
pub const NOT_READY_REASON: &str =
    "no Claude credential: sign in at Settings -> Auth (or store an API key) to start running actions";

/// SPEC-3.7.1 through SPEC-3.7.3: which of the two not-ready axes is active.
///
/// Which of the two not-ready axes is active. `no_credential` and
/// `login_required` are also the exact `/api/status` `not_ready_kind` strings
/// ([`NotReadyKind::as_str`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NotReadyKind {
    NoCredential,
    LoginRequired,
}

impl NotReadyKind {
    pub fn as_str(&self) -> &'static str {
        match self {
            NotReadyKind::NoCredential => "no_credential",
            NotReadyKind::LoginRequired => "login_required",
        }
    }
}

/// SPEC-3.7.5: which credential a login-required trip blames. `ApiKey` when the
/// failing invocation or probe was given an API key (SPEC-3.7.4), `Login` otherwise.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CredentialSource {
    ApiKey,
    Login,
}

impl CredentialSource {
    pub fn as_str(&self) -> &'static str {
        match self {
            CredentialSource::ApiKey => "api_key",
            CredentialSource::Login => "login",
        }
    }

    /// SPEC-3.7.4: a stored key, else a non-empty `ANTHROPIC_API_KEY` in the daemon's
    /// environment, is what a child and the probe are handed; with neither, the login is.
    pub fn in_use(stored_key_present: bool) -> Self {
        if stored_key_present
            || std::env::var_os("ANTHROPIC_API_KEY").is_some_and(|v| !v.is_empty())
        {
            CredentialSource::ApiKey
        } else {
            CredentialSource::Login
        }
    }
}

/// The login-required state: the CLI's own message, when it was first observed,
/// and which credential it blames. Cloned out of the gate's mutex rather
/// than held under lock, so a reader never blocks a concurrent trip.
#[derive(Debug, Clone)]
struct LoginRequiredState {
    message: String,
    detected_at: DateTime<Utc>,
    credential: CredentialSource,
}

/// The readiness answer plus how the credential was found, for the UI.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Readiness {
    /// Whether an agent can be spawned at all.
    pub ready: bool,
    /// Where the credential came from: `login`, `api_key`, `env`, or `none`.
    pub source: &'static str,
    /// Which not-ready axis this is, or `None` when ready.
    pub kind: Option<NotReadyKind>,
    /// The CLI's own message, set only when `kind` is `LoginRequired`.
    pub login_message: Option<String>,
    /// When the login-required state was first observed, set only when `kind`
    /// is `LoginRequired`.
    pub login_required_since: Option<DateTime<Utc>>,
    /// SPEC-3.7.5: the credential the trip blames, set only when `kind` is
    /// `LoginRequired`.
    pub login_credential: Option<CredentialSource>,
}

impl Readiness {
    /// The operator-facing reason, or `None` when ready.
    pub fn reason(&self) -> Option<String> {
        match self.kind? {
            NotReadyKind::NoCredential => Some(NOT_READY_REASON.to_string()),
            NotReadyKind::LoginRequired => {
                let message = self
                    .login_message
                    .as_deref()
                    .unwrap_or("authentication failed");
                let since = self
                    .login_required_since
                    .map(|t| t.to_rfc3339())
                    .unwrap_or_default();
                Some(match self.login_credential {
                    // SPEC-3.7.5: signing in again cannot fix a bad key.
                    Some(CredentialSource::ApiKey) => format!(
                        "Claude API key rejected ({message}, detected {since}): the stored or environment API key is the failing credential; replace or remove it at Settings -> Auth"
                    ),
                    Some(CredentialSource::Login) | None => format!(
                        "Claude login required ({message}, detected {since}): sign in again at Settings -> Auth"
                    ),
                })
            }
        }
    }
}

/// SPEC-3.7.1 through SPEC-3.7.3: the gate the scheduler, dispatcher, and trigger endpoint consult
/// before running an agent.
///
/// Shared readiness check. Cheap enough (one `stat` plus a lock read) to call
/// per tick and per dispatch, so there is no cache to go stale: a sign-in
/// completed in the web UI takes effect on the next tick.
#[derive(Clone)]
pub struct ReadinessGate {
    agent_config_dir: PathBuf,
    api_key: Option<ApiKeyHandle>,
    /// Last state reported, so the transition is logged once instead of every
    /// tick. An unready daemon otherwise writes a line every few seconds
    /// forever, which is the log spam this gate exists to remove. Tracks the
    /// CREDENTIAL axis only; the login-required axis logs independently (see
    /// [`Self::trip_login_required`]).
    last_ready: Arc<AtomicBool>,
    /// Set when the CLI itself reported an authentication failure, cleared per
    /// SPEC-3.7.5 by the owner of the credential it blames (a verified sign-in or a
    /// probe reporting `loggedIn: true` for `Login`; a key save or removal for
    /// `ApiKey`). Not persisted: a restart re-derives it from the
    /// startup probe, and a re-trip after a restart costs nothing.
    login_required: Arc<Mutex<Option<LoginRequiredState>>>,
    /// SPEC-3.18.5: the store `trip_login_required` / `clear_login_required_for`
    /// raise and clear a durable `notification_events` row in, set by
    /// [`Self::with_pool`]. `None` on every gate built with no DB behind it
    /// (the `always()` gate, and every test gate here and elsewhere that
    /// constructs a `ReadinessGate` with `new()` alone), which is exactly the
    /// callers that have no pool to give it: the notification write is
    /// skipped rather than attempted against nothing.
    pool: Option<DbPool>,
}

impl ReadinessGate {
    pub fn new(agent_config_dir: PathBuf, api_key: Option<ApiKeyHandle>) -> Self {
        Self {
            agent_config_dir,
            api_key,
            // Start at "was ready" so the first unready check logs.
            last_ready: Arc::new(AtomicBool::new(true)),
            login_required: Arc::new(Mutex::new(None)),
            pool: None,
        }
    }

    /// SPEC-3.18.5: attach the DB pool a trip/clear raises or clears the
    /// durable `notification_events` row in. Only the daemon's own long-lived
    /// gate calls this; every other construction (tests, the daemonless CLI
    /// path) leaves the gate with no pool and no notification write.
    pub fn with_pool(mut self, pool: DbPool) -> Self {
        self.pool = Some(pool);
        self
    }

    /// A gate that is always ready. For tests and the daemonless `run` path,
    /// where the operator invoked the runner directly and any credential
    /// problem surfaces immediately at the `claude` call.
    pub fn always() -> Self {
        Self {
            agent_config_dir: PathBuf::new(),
            api_key: None,
            last_ready: Arc::new(AtomicBool::new(true)),
            login_required: Arc::new(Mutex::new(None)),
            pool: None,
        }
    }

    /// SPEC-3.7.1 through SPEC-3.7.3: checks the three credential sources in priority order
    /// (`.credentials.json` file, stored API key, `ANTHROPIC_API_KEY`).
    ///
    /// Credential-only readiness, ignoring the login-required overlay. This is
    /// what backs the credential axis's once-per-direction log in [`Self::ready`]
    /// so that axis is never disturbed by a login-required trip/clear.
    fn credential_readiness(&self) -> Readiness {
        if self.agent_config_dir.as_os_str().is_empty() {
            return Readiness {
                ready: true,
                source: "unchecked",
                kind: None,
                login_message: None,
                login_required_since: None,
                login_credential: None,
            };
        }
        if credentials_present(&self.agent_config_dir) {
            return Readiness {
                ready: true,
                source: "login",
                kind: None,
                login_message: None,
                login_required_since: None,
                login_credential: None,
            };
        }
        let stored_key = self
            .api_key
            .as_ref()
            .and_then(|h| h.read().ok().map(|slot| slot.is_some()))
            .unwrap_or(false);
        if stored_key {
            return Readiness {
                ready: true,
                source: "api_key",
                kind: None,
                login_message: None,
                login_required_since: None,
                login_credential: None,
            };
        }
        if std::env::var_os("ANTHROPIC_API_KEY").is_some_and(|v| !v.is_empty()) {
            return Readiness {
                ready: true,
                source: "env",
                kind: None,
                login_message: None,
                login_required_since: None,
                login_credential: None,
            };
        }
        Readiness {
            ready: false,
            source: "none",
            kind: Some(NotReadyKind::NoCredential),
            login_message: None,
            login_required_since: None,
            login_credential: None,
        }
    }

    /// SPEC-3.7.1 through SPEC-3.7.3: a login-required trip overrides a present-but-expired
    /// credential.
    ///
    /// Current readiness, without logging. The login-required axis (an
    /// expired/revoked login observed after a credential was once present)
    /// takes priority: `.credentials.json` stays on disk when a login expires,
    /// so the credential check alone would keep answering ready.
    pub fn check(&self) -> Readiness {
        // The "always ready" gate (empty `agent_config_dir`) never blocks,
        // regardless of either axis: it is used where there is no daemon to
        // hold a login-required state in the first place (tests, the
        // daemonless CLI-direct paths), so the overlay never applies to it.
        if self.agent_config_dir.as_os_str().is_empty() {
            return self.credential_readiness();
        }
        let login = self
            .login_required
            .lock()
            .expect("readiness mutex poisoned")
            .clone();
        if let Some(state) = login {
            let cred = self.credential_readiness();
            return Readiness {
                ready: false,
                source: cred.source,
                kind: Some(NotReadyKind::LoginRequired),
                login_message: Some(state.message),
                login_required_since: Some(state.detected_at),
                login_credential: Some(state.credential),
            };
        }
        self.credential_readiness()
    }

    /// SPEC-3.7.1 through SPEC-3.7.3: the scheduler's gating readiness check.
    ///
    /// Readiness for a scheduling decision, logging each CREDENTIAL-axis
    /// transition once. The login-required axis is logged separately, exactly
    /// once per transition, by [`Self::trip_login_required`] /
    /// [`Self::clear_login_required_for`] themselves.
    pub fn ready(&self) -> bool {
        let cred = self.credential_readiness();
        let was = self.last_ready.swap(cred.ready, Ordering::Relaxed);
        if was != cred.ready {
            if cred.ready {
                tracing::info!(
                    source = cred.source,
                    "Claude credential present; scheduling enabled"
                );
            } else {
                tracing::warn!(
                    agent_config_dir = %self.agent_config_dir.display(),
                    "{NOT_READY_REASON}; scheduling is disabled until then"
                );
            }
        }
        if self.agent_config_dir.as_os_str().is_empty() {
            return cred.ready;
        }
        cred.ready && !self.is_login_required()
    }

    /// SPEC-7.4.1 / SPEC-7.5.1 through SPEC-7.5.3: read-side check for the login-required axis.
    ///
    /// Whether the login-required axis is currently tripped, with no logging.
    pub fn is_login_required(&self) -> bool {
        self.login_required
            .lock()
            .expect("readiness mutex poisoned")
            .is_some()
    }

    /// Record that the CLI itself reported an authentication failure (a
    /// structured `authentication_failed`, never matched on human-readable
    /// text). `source` is `"invocation"` or `"probe"`, the detector, carried through
    /// to the log for operator context; detection logic never branches on it.
    /// `credential` is the credential the failing call was given (SPEC-3.7.5).
    /// Logs once, at `error`, the first time this trips; a repeated trip (a
    /// second invocation failing, or the probe re-confirming) updates the
    /// message and credential silently and keeps the first detection time.
    /// SPEC-7.4.1 / SPEC-7.5.1 through SPEC-7.5.3 and SPEC-3.7.5: write-side primitive that trips
    /// the login-required axis.
    pub fn trip_login_required(
        &self,
        message: impl Into<String>,
        source: &'static str,
        credential: CredentialSource,
    ) {
        let message = message.into();
        let mut guard = self
            .login_required
            .lock()
            .expect("readiness mutex poisoned");
        let already_tripped = guard.is_some();
        let now = Utc::now();
        *guard = Some(LoginRequiredState {
            message: message.clone(),
            detected_at: guard.as_ref().map(|s| s.detected_at).unwrap_or(now),
            credential,
        });
        drop(guard);
        if !already_tripped {
            tracing::error!(
                message = %message,
                source,
                credential = credential.as_str(),
                "Claude login required; scheduling is disabled until a fresh sign-in at Settings -> Auth"
            );
        }
        // SPEC-7.4.2: every trip, first or repeated, records the credentials file's state.
        if !self.agent_config_dir.as_os_str().is_empty() {
            crate::service_auth::inspect_credentials(&self.agent_config_dir).log("login required");
        }
        // SPEC-3.18.5: raise the durable event for this source. Fired on every
        // trip, not only the first, because `raise_login_required` itself is
        // the idempotent dedup boundary; spawned rather than awaited because
        // this method stays sync (most of its many call sites, including
        // plain `#[test]` functions with no pool and no runtime, are
        // unaffected either way since `pool` is `None` there).
        if let Some(pool) = self.pool.clone() {
            let message = message.clone();
            tokio::spawn(async move {
                if let Err(e) =
                    crate::notifications::raise_login_required(&pool, credential, &message).await
                {
                    tracing::error!(error = %e, "failed to raise the login_required notification event");
                }
            });
        }
    }

    /// SPEC-3.7.5: clear the login-required state only when its recorded credential is
    /// `credential`, so a caller clears only the trips it owns: the probe and a verified
    /// sign-in clear `Login`; a key save or removal clears `ApiKey`. Logs once, at `info`,
    /// only when a trip was actually cleared.
    /// SPEC-7.4.1 / SPEC-7.5.1 through SPEC-7.5.3: write-side primitive that clears the
    /// login-required axis.
    pub fn clear_login_required_for(&self, credential: CredentialSource) {
        let mut guard = self
            .login_required
            .lock()
            .expect("readiness mutex poisoned");
        if guard.as_ref().is_some_and(|s| s.credential == credential) {
            guard.take();
            drop(guard);
            tracing::info!(
                credential = credential.as_str(),
                "Claude credential restored; scheduling enabled"
            );
            // SPEC-3.18.5: clear the durable event for this source so its next
            // trip raises again. See `trip_login_required` for why this is
            // spawned rather than awaited.
            if let Some(pool) = self.pool.clone() {
                tokio::spawn(async move {
                    if let Err(e) =
                        crate::notifications::clear_login_required(&pool, credential).await
                    {
                        tracing::error!(error = %e, "failed to clear the login_required notification event");
                    }
                });
            }
        }
    }
}

/// SPEC-3.7.1 through SPEC-3.7.3: the `.credentials.json` file check, the first credential source
/// in priority order.
///
/// Whether a usable credential file sits in `dir`. `exists()` follows symlinks,
/// so the host install's link to `~/.claude/.credentials.json` counts and a
/// dangling link correctly does not.
fn credentials_present(dir: &Path) -> bool {
    dir.join(".credentials.json").exists()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::RwLock;

    /// SPEC-7.4.2: a trip logs the credentials file's state at `warn`, an unparsable file at
    /// `error`, and never a token.
    #[test]
    fn a_trip_logs_the_credentials_file_state_without_a_token() {
        let tmp = tempfile::tempdir().unwrap();
        let secret = "sk-ant-oat01-SECRET-TOKEN-VALUE";
        std::fs::write(
            tmp.path().join(".credentials.json"),
            format!(r#"{{"claudeAiOauth":{{"accessToken":"{secret}","expiresAt":0}}}}"#),
        )
        .unwrap();
        let gate = ReadinessGate::new(tmp.path().to_path_buf(), None);
        let (_, logs) = crate::testutil::capture_logs(|| {
            gate.trip_login_required("expired", "probe", CredentialSource::Login)
        });
        assert!(logs.contains("WARN"), "{logs}");
        assert!(logs.contains("expiresAt is zero true"), "{logs}");
        assert!(!logs.contains(secret), "{logs}");

        std::fs::write(tmp.path().join(".credentials.json"), "{{{").unwrap();
        let (_, logs) = crate::testutil::capture_logs(|| {
            gate.trip_login_required("expired", "probe", CredentialSource::Login)
        });
        assert!(logs.contains("ERROR"), "{logs}");
        assert!(logs.contains("not valid JSON"), "{logs}");
    }

    #[test]
    fn a_credential_file_makes_the_daemon_ready() {
        let tmp = tempfile::tempdir().unwrap();
        let gate = ReadinessGate::new(tmp.path().to_path_buf(), None);
        assert!(!gate.check().ready, "nothing is configured yet");
        assert_eq!(gate.check().source, "none");

        std::fs::write(tmp.path().join(".credentials.json"), "{}").unwrap();
        let r = gate.check();
        assert!(r.ready);
        assert_eq!(r.source, "login");
        assert_eq!(r.reason(), None);
    }

    #[test]
    fn a_dangling_symlink_is_not_a_credential() {
        let tmp = tempfile::tempdir().unwrap();
        std::os::unix::fs::symlink(
            tmp.path().join("nowhere.json"),
            tmp.path().join(".credentials.json"),
        )
        .unwrap();
        let gate = ReadinessGate::new(tmp.path().to_path_buf(), None);
        assert!(
            !gate.check().ready,
            "a link to a missing host login must not read as authenticated"
        );
    }

    #[test]
    fn a_stored_api_key_makes_the_daemon_ready() {
        let tmp = tempfile::tempdir().unwrap();
        let handle: ApiKeyHandle = Arc::new(RwLock::new(None));
        let gate = ReadinessGate::new(tmp.path().to_path_buf(), Some(Arc::clone(&handle)));
        assert!(!gate.check().ready);

        *handle.write().unwrap() = Some("sk-ant-test".to_string());
        let r = gate.check();
        assert!(r.ready);
        assert_eq!(r.source, "api_key");
    }

    #[test]
    fn the_unready_reason_names_where_to_fix_it() {
        let tmp = tempfile::tempdir().unwrap();
        let gate = ReadinessGate::new(tmp.path().to_path_buf(), None);
        let reason = gate.check().reason().unwrap();
        assert!(reason.contains("Settings -> Auth"), "{reason}");
    }

    #[test]
    fn the_always_gate_never_blocks() {
        let gate = ReadinessGate::always();
        assert!(gate.check().ready);
        assert!(gate.ready());
    }

    /// A credential file on disk stays ready from the OLD axis, but
    /// a trip makes the gate answer not-ready with the login-required kind, the
    /// CLI's message, and a detection time. `.credentials.json` is untouched by
    /// this, matching the real CLI behavior an expired login leaves on disk.
    #[test]
    fn tripping_login_required_overrides_a_present_credential() {
        let tmp = tempfile::tempdir().unwrap();
        std::fs::write(tmp.path().join(".credentials.json"), "{}").unwrap();
        let gate = ReadinessGate::new(tmp.path().to_path_buf(), None);
        assert!(gate.check().ready, "credential file alone is ready");

        gate.trip_login_required(
            "OAuth session expired and could not be refreshed",
            "invocation",
            CredentialSource::Login,
        );
        let r = gate.check();
        assert!(!r.ready);
        assert_eq!(r.kind, Some(NotReadyKind::LoginRequired));
        assert!(r
            .login_message
            .as_deref()
            .unwrap()
            .contains("OAuth session expired"));
        assert!(r.login_required_since.is_some());
        let reason = r.reason().unwrap();
        assert!(reason.contains("OAuth session expired"));
        assert!(reason.contains("Settings -> Auth"));
        assert!(!gate.ready());
    }

    /// A repeated trip does not reset the original detection time, and clearing
    /// restores full readiness.
    #[test]
    fn a_repeated_trip_keeps_the_first_detection_time_and_clear_restores_readiness() {
        let tmp = tempfile::tempdir().unwrap();
        std::fs::write(tmp.path().join(".credentials.json"), "{}").unwrap();
        let gate = ReadinessGate::new(tmp.path().to_path_buf(), None);

        gate.trip_login_required("first", "invocation", CredentialSource::Login);
        let first_since = gate.check().login_required_since.unwrap();
        std::thread::sleep(std::time::Duration::from_millis(5));
        gate.trip_login_required("second", "probe", CredentialSource::Login);
        let r = gate.check();
        assert_eq!(r.login_required_since.unwrap(), first_since);
        assert_eq!(r.login_message.as_deref(), Some("second"));

        gate.clear_login_required_for(CredentialSource::Login);
        let r = gate.check();
        assert!(r.ready);
        assert_eq!(r.kind, None);
    }

    /// The credential axis's once-per-direction log is untouched by the
    /// login-required overlay: `ready()` still reflects the credential check
    /// for its own transition bookkeeping, even while login-required is set (a
    /// removed credential file is still noticed independently).
    #[test]
    fn login_required_does_not_disturb_the_credential_axis() {
        let tmp = tempfile::tempdir().unwrap();
        std::fs::write(tmp.path().join(".credentials.json"), "{}").unwrap();
        let gate = ReadinessGate::new(tmp.path().to_path_buf(), None);
        gate.trip_login_required("expired", "invocation", CredentialSource::Login);
        // Not ready overall (login required)...
        assert!(!gate.ready());
        // ...but the credential itself is still considered present underneath.
        assert_eq!(gate.credential_readiness().source, "login");
    }

    /// The always-ready gate is genuinely never blocked, even if something
    /// mistakenly tripped login-required on it (it has no daemon holding it,
    /// so nothing should, but the doc promise is unconditional).
    #[test]
    fn the_always_gate_ignores_a_trip() {
        let gate = ReadinessGate::always();
        gate.trip_login_required("should not matter", "invocation", CredentialSource::Login);
        assert!(gate.check().ready);
        assert!(gate.ready());
    }

    /// SPEC-3.7.5: a probe reporting `loggedIn: true` clears a login-sourced trip and
    /// leaves an API-key-sourced one in place.
    #[test]
    fn the_probe_clears_only_a_login_sourced_trip() {
        let tmp = tempfile::tempdir().unwrap();
        std::fs::write(tmp.path().join(".credentials.json"), "{}").unwrap();
        let gate = ReadinessGate::new(tmp.path().to_path_buf(), None);

        gate.trip_login_required("expired", "probe", CredentialSource::Login);
        gate.clear_login_required_for(CredentialSource::Login);
        assert!(
            gate.check().ready,
            "a login trip clears on the probe outcome"
        );

        gate.trip_login_required("bad key", "invocation", CredentialSource::ApiKey);
        gate.clear_login_required_for(CredentialSource::Login);
        let r = gate.check();
        assert!(!r.ready, "the probe must not clear an API-key trip");
        assert_eq!(r.login_credential, Some(CredentialSource::ApiKey));

        gate.clear_login_required_for(CredentialSource::ApiKey);
        assert!(gate.check().ready, "the key's own owner clears it");
    }

    /// SPEC-3.7.5: the banner for an API-key trip names the key and never advises signing
    /// in again; a login trip keeps the sign-in wording.
    #[test]
    fn the_reason_names_the_failing_credential() {
        let tmp = tempfile::tempdir().unwrap();
        std::fs::write(tmp.path().join(".credentials.json"), "{}").unwrap();
        let gate = ReadinessGate::new(tmp.path().to_path_buf(), None);

        gate.trip_login_required("Invalid API key", "invocation", CredentialSource::ApiKey);
        let key = gate.check().reason().unwrap();
        assert!(key.contains("API key"), "{key}");
        assert!(key.contains("replace or remove"), "{key}");
        assert!(!key.contains("sign in again"), "{key}");

        gate.trip_login_required("expired", "invocation", CredentialSource::Login);
        let login = gate.check().reason().unwrap();
        assert!(
            login.contains("sign in again at Settings -> Auth"),
            "{login}"
        );
        assert!(!login.contains("API key"), "{login}");
    }

    /// SPEC-3.7.4: a stored key or a non-empty environment key makes the key the credential
    /// in use; with neither it is the login.
    #[test]
    fn the_credential_in_use_follows_the_key_priority() {
        assert_eq!(CredentialSource::in_use(true), CredentialSource::ApiKey);
        // `ANTHROPIC_API_KEY` is process-global, so the env branch is left to the
        // stored-key axis here and only the no-key default is asserted when it is unset.
        if std::env::var_os("ANTHROPIC_API_KEY").is_none_or(|v| v.is_empty()) {
            assert_eq!(CredentialSource::in_use(false), CredentialSource::Login);
        }
    }

    /// SPEC-3.18.5: a gate built with `with_pool` raises a durable event on
    /// trip and clears it on a matching clear, through the real
    /// `trip_login_required` / `clear_login_required_for` entry points rather
    /// than calling `crate::notifications` directly. Reconstructing a second
    /// gate against the same pool and tripping again (modeling a daemon
    /// restart while the first trip is still open) raises no second row,
    /// since the dedup lives in the DB, not in either gate's in-memory state.
    #[tokio::test]
    async fn a_pool_backed_gate_raises_and_clears_through_the_real_entry_points() {
        let pool = crate::db::test_pool().await;

        async fn open_rows(pool: &DbPool) -> Vec<String> {
            sqlx::query_as::<_, (String,)>(sqlx::AssertSqlSafe(
                crate::db::q(
                    pool,
                    "SELECT dedup_key FROM notification_events \
                     WHERE kind = 'login_required' AND cleared_at IS NULL",
                )
                .into_owned(),
            ))
            .fetch_all(pool)
            .await
            .unwrap()
            .into_iter()
            .map(|(k,)| k)
            .collect()
        }

        async fn wait_for<F>(pool: &DbPool, mut pred: F)
        where
            F: FnMut(&[String]) -> bool,
        {
            for _ in 0..200 {
                let rows = open_rows(pool).await;
                if pred(&rows) {
                    return;
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
            panic!("condition never became true");
        }

        let gate = ReadinessGate::always().with_pool(pool.clone());
        gate.trip_login_required("needs login", "invocation", CredentialSource::Login);
        wait_for(&pool, |rows| rows == ["login"]).await;

        // A restart: a brand-new gate against the same pool, tripping the same
        // source again, must not raise a second row.
        let restarted = ReadinessGate::always().with_pool(pool.clone());
        restarted.trip_login_required("needs login", "invocation", CredentialSource::Login);
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        assert_eq!(open_rows(&pool).await, vec!["login".to_string()]);

        restarted.clear_login_required_for(CredentialSource::Login);
        wait_for(&pool, |rows| rows.is_empty()).await;
    }
}
