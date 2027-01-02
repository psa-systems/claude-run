//! Run a nu snippet with bindings (`$job`, `$workdir`, `$claude_result`, ...)
//! injected via a prelude.
//!
//! Each binding is serialized to JSON and written to a tempfile next to the
//! snippet. The prelude reads those files and `let`-binds the values - this
//! avoids any quoting issues with embedding values inside nu source.
//!
//! Matches the semantics of the old `snippet-run` / `snippet-write` defs in
//! `scripts/claude-run.nu`.
//!
//! SPEC-3.2.13: "each `filter` / `pre` / `prompt` / `post` step ... runs as
//! a separate interpreter process rather than in-process", in its own process
//! group under the action's `limits.step_timeout_seconds`, ended on the limit
//! or a cancel.

use std::collections::BTreeMap;
use std::io::Read;
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::mpsc;
use std::time::{Duration, Instant};

use tokio_util::sync::CancellationToken;

use serde_json::Value;

use crate::action::Action;
use crate::db::DbPool;
use crate::error::Result;

#[derive(Debug, Clone, Default)]
pub struct Bindings {
    /// Ordered for reproducibility of the generated prelude. Each value is
    /// serialized to a tempfile and surfaced as a nu `let`.
    pub values: BTreeMap<String, Value>,
}

impl Bindings {
    pub fn new() -> Self {
        Self::default()
    }
    pub fn insert<S: Into<String>>(&mut self, name: S, value: Value) -> &mut Self {
        self.values.insert(name.into(), value);
        self
    }
}

#[derive(Debug)]
pub struct SnippetOutcome {
    pub ok: bool,
    pub stdout: String,
    pub stderr: String,
    pub exit_code: i32,
    /// SPEC-3.2.13: set when the runner ended the step (its limit or a
    /// cancel) instead of the step ending on its own. `stderr` then holds the
    /// message naming the step and the cause, plus the output's last lines.
    pub stopped: Option<StepStop>,
}

/// SPEC-3.2.13: why the runner ended a script step.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StepStop {
    /// The step reached `limits.step_timeout_seconds`.
    TimedOut(Duration),
    /// A cancel reached the step while it ran (SPEC-3.7.2).
    Cancelled,
}

/// SPEC-3.1.6: `limits.step_timeout_seconds` when unset.
pub const DEFAULT_STEP_TIMEOUT_SECS: u64 = 600;

/// SPEC-3.2.13: lines of each output stream kept in a stopped step's error.
const STOPPED_TAIL_LINES: usize = 20;

/// How often the bounded wait polls the step and the cancel token.
const STEP_POLL: Duration = Duration::from_millis(50);

/// How long a stopped step's pipe readers get to hand over what was buffered.
const STOPPED_DRAIN: Duration = Duration::from_millis(500);

/// SPEC-3.2.13: the bound one script step runs under: the action's
/// `limits.step_timeout_seconds`, and the run's cancel token, or `None` for a
/// step a cancel must not end (the gather, which runs before the run exists,
/// and the `post` a cancel causes to run).
#[derive(Clone, Copy)]
pub struct StepLimit<'a> {
    pub timeout: Duration,
    pub cancel: Option<&'a CancellationToken>,
}

impl StepLimit<'_> {
    /// SPEC-3.1.6, SPEC-3.2.13: the action's own limit, with no cancel.
    pub fn of(action: &Action) -> StepLimit<'static> {
        StepLimit {
            timeout: Duration::from_secs(
                action
                    .limits
                    .step_timeout_seconds
                    .map(u64::from)
                    .unwrap_or(DEFAULT_STEP_TIMEOUT_SECS),
            ),
            cancel: None,
        }
    }

    /// The same limit, also ended by `cancel`.
    pub fn with_cancel(self, cancel: &CancellationToken) -> StepLimit<'_> {
        StepLimit {
            timeout: self.timeout,
            cancel: Some(cancel),
        }
    }
}

pub struct SnippetRunner {
    nu_binary: String,
    /// Environment from the action's `env` and `secrets` blocks.
    /// Set on the snippet process only, so the `claude` child never sees it.
    env: Vec<(String, String)>,
    /// Values of the action's `secrets`, scrubbed from snippet output.
    secret_values: Vec<String>,
}

impl SnippetRunner {
    pub fn new(nu_binary: Option<&str>) -> Self {
        Self {
            nu_binary: nu_binary.unwrap_or("nu").to_string(),
            env: Vec::new(),
            secret_values: Vec::new(),
        }
    }

    /// A runner for `action`'s snippets, carrying its `env` and decrypted
    /// `secrets`, or `None` when it declares neither. An unknown secret fails
    /// here, before any job is gathered or attempt counted.
    ///
    /// SPEC-3.2.13: "an action's `env` and `secrets` blocks are set on the
    /// snippet's own process only, never on the `claude` child."
    pub async fn for_action(&self, action: &Action, pool: &DbPool) -> Result<Option<Self>> {
        if action.env.is_empty() && action.secrets.is_empty() {
            return Ok(None);
        }
        let mut env: Vec<(String, String)> = action
            .env
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        let mut secret_values = Vec::new();
        if !action.secrets.is_empty() {
            let key = crate::secrets::SecretsKey::load()?;
            for (var, secret) in &action.secrets {
                let value = crate::secrets::resolve_secret(pool, &key, secret).await?;
                secret_values.push(value.clone());
                env.push((var.clone(), value));
            }
        }
        Ok(Some(Self {
            nu_binary: self.nu_binary.clone(),
            env,
            secret_values,
        }))
    }

    /// Replace every secret value in `text`, so a script that prints one
    /// cannot put it in a log, an error or a prompt.
    ///
    /// SPEC-3.2.13: "every secret value is replaced with a fixed placeholder
    /// in both the snippet's stdout and stderr before either is logged,
    /// returned, or folded into a later prompt."
    fn scrub(&self, text: String) -> String {
        self.secret_values
            .iter()
            .filter(|s| !s.is_empty())
            .fold(text, |t, s| t.replace(s.as_str(), "[REDACTED]"))
    }

    /// Write the snippet to `<snippet_dir>/<phase>.<ext>` and execute it with
    /// the declared interpreter. `shell` is the per-field interpreter from the
    /// action's `{run:, shell:}` mapping; `None` (or `"nu"`) selects the
    /// runner's configured nu binary.
    ///
    /// For `nu`, bindings are written to sibling JSON files and loaded by a
    /// generated prelude (`let <name> = (open --raw '<path>' | from json)`).
    /// For any other interpreter the prelude does not apply, so each binding is
    /// exposed instead as an environment variable named after the binding,
    /// holding the compact-JSON value (e.g. `$job`, `$workdir` in a bash
    /// snippet, decode with `jq`).
    ///
    /// SPEC-3.2.13: "for the `nu` interpreter ... bindings are each written
    /// to a sibling JSON tempfile and loaded by a generated `let`-binding
    /// prelude ...; for any other declared interpreter, each binding is
    /// instead exposed as an environment variable holding its compact-JSON
    /// value."
    ///
    /// SPEC-3.2.13: the step runs in its own process group under `limit`. On
    /// the limit, or a cancel `limit` carries, the whole group gets SIGTERM,
    /// the grace period, then SIGKILL (the `claude` teardown), and the outcome
    /// fails with [`SnippetOutcome::stopped`] set and a message naming the
    /// step, the cause and the last lines of its scrubbed output.
    pub fn run(
        &self,
        body: &str,
        bindings: &Bindings,
        snippet_dir: &Path,
        phase: &str,
        shell: Option<&str>,
        limit: StepLimit<'_>,
    ) -> Result<SnippetOutcome> {
        std::fs::create_dir_all(snippet_dir)?;

        // None or "nu" -> configured nu binary; anything else is the literal
        // interpreter resolved on PATH.
        let is_nu = matches!(shell, None | Some("nu"));
        let interpreter: &str = if is_nu {
            self.nu_binary.as_str()
        } else {
            shell.unwrap()
        };

        let mut prelude = String::new();
        let mut env_bindings: Vec<(String, String)> = Vec::new();
        for (name, value) in &bindings.values {
            let json = serde_json::to_string(value)?;
            if is_nu {
                let val_path = snippet_dir.join(format!("binding-{name}.json"));
                std::fs::write(&val_path, &json)?;
                // Each binding becomes: let <name> = (open --raw '<path>' | from json)
                prelude.push_str(&format!(
                    "let {name} = (open --raw '{path}' | from json)\n",
                    name = name,
                    path = val_path.display(),
                ));
            } else {
                env_bindings.push((name.clone(), json));
            }
        }

        let ext = if is_nu { "nu" } else { "script" };
        let script_path = snippet_dir.join(format!("{phase}.{ext}"));
        let script = if is_nu {
            format!("{prelude}\n{body}")
        } else {
            body.to_string()
        };
        std::fs::write(&script_path, script)?;

        // Arbitrary operator code, waited for in a poll loop; keep it off the
        // async worker thread.
        let mut command = Command::new(interpreter);
        command
            .arg(&script_path)
            .envs(self.env.iter().map(|(k, v)| (k, v)))
            .envs(env_bindings)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .process_group(0);
        let (status, stdout, stderr, stopped) =
            crate::blocking::in_place(|| run_bounded(&mut command, limit))?;
        let stdout = self.scrub(String::from_utf8_lossy(&stdout).into_owned());
        let stderr = self.scrub(String::from_utf8_lossy(&stderr).into_owned());

        let Some(stop) = stopped else {
            return Ok(SnippetOutcome {
                ok: status.success(),
                stdout,
                stderr,
                exit_code: status.code().unwrap_or(-1),
                stopped: None,
            });
        };
        let (cause, exit_code) = match stop {
            StepStop::TimedOut(t) => (
                format!(
                    "did not end within its limit of {}s (limits.step_timeout_seconds)",
                    t.as_secs()
                ),
                124,
            ),
            StepStop::Cancelled => ("was ended by a cancel".to_string(), 130),
        };
        let mut message =
            format!("step `{phase}` {cause}; the runner ended it and its process group.");
        for (name, text) in [("stdout", &stdout), ("stderr", &stderr)] {
            let tail = last_lines(text, STOPPED_TAIL_LINES);
            if !tail.is_empty() {
                message.push_str(&format!("\nlast lines of {name}:\n{tail}"));
            }
        }
        tracing::warn!(phase, %message, "script step stopped");
        Ok(SnippetOutcome {
            ok: false,
            stdout,
            stderr: message,
            exit_code,
            stopped: Some(stop),
        })
    }
}

/// What [`run_bounded`] returns: the exit status, stdout, stderr, and why the
/// runner ended the step, if it did.
type BoundedRun = (std::process::ExitStatus, Vec<u8>, Vec<u8>, Option<StepStop>);

/// SPEC-3.2.13: spawn `command` (already in its own process group) and wait
/// for it under `limit`, draining both pipes on their own threads so a step
/// that fills a pipe cannot stall the wait. On the limit or a cancel the group
/// gets [`crate::claude::terminate_group`]'s SIGTERM, grace, SIGKILL. The
/// pipe readers are waited for until the same deadline (a descendant that
/// left the group could otherwise hold a pipe open forever), and briefly
/// after a stop.
fn run_bounded(command: &mut Command, limit: StepLimit<'_>) -> std::io::Result<BoundedRun> {
    let mut child = command.spawn()?;
    let pgid = child.id() as i32;
    let readers = [
        child.stdout.take().map(drain),
        child.stderr.take().map(drain),
    ];
    let deadline = Instant::now() + limit.timeout;
    let (status, mut stopped) = loop {
        if let Some(status) = child.try_wait()? {
            break (status, None);
        }
        if limit.cancel.is_some_and(CancellationToken::is_cancelled) {
            break (
                crate::claude::terminate_group(&mut child, pgid)?,
                Some(StepStop::Cancelled),
            );
        }
        if Instant::now() >= deadline {
            let status = crate::claude::terminate_group(&mut child, pgid)?;
            break (status, Some(StepStop::TimedOut(limit.timeout)));
        }
        std::thread::sleep(STEP_POLL);
    };
    let mut outputs = Vec::with_capacity(2);
    for reader in readers {
        let wait = if stopped.is_some() {
            STOPPED_DRAIN
        } else {
            deadline
                .saturating_duration_since(Instant::now())
                .max(STEP_POLL)
        };
        let bytes = match reader.map(|rx| rx.recv_timeout(wait)) {
            Some(Ok(bytes)) => bytes,
            Some(Err(_)) if stopped.is_none() => {
                // The step exited but something it started still holds the
                // pipe past the limit: end the group and report the limit.
                unsafe {
                    libc::kill(-pgid, libc::SIGKILL);
                }
                stopped = Some(StepStop::TimedOut(limit.timeout));
                Vec::new()
            }
            _ => Vec::new(),
        };
        outputs.push(bytes);
    }
    let stderr = outputs.pop().unwrap_or_default();
    let stdout = outputs.pop().unwrap_or_default();
    Ok((status, stdout, stderr, stopped))
}

/// Read a child pipe to its end on its own thread; the result arrives on the
/// returned channel.
fn drain<R: Read + Send + 'static>(mut pipe: R) -> mpsc::Receiver<Vec<u8>> {
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        let mut buf = Vec::new();
        let _ = pipe.read_to_end(&mut buf);
        let _ = tx.send(buf);
    });
    rx
}

/// The last `n` non-empty-trailing lines of `text`.
fn last_lines(text: &str, n: usize) -> String {
    let lines: Vec<&str> = text.trim_end().lines().collect();
    lines[lines.len().saturating_sub(n)..].join("\n")
}

/// Compute the per-job snippet directory:
/// `<state_dir>/snippets/<action_name>/<job_key>/`.
///
/// This directory is bounded by a periodic AGE sweep
/// ([`crate::gc::sweep_snippets`]), not deleted at the end of `process_job`
/// beside the workdir: unlike the workdir, a snippet directory is small (one
/// rendered script plus a JSON binding file per step) and is the only place a
/// failed `filter` / `pre` / `prompt` / `post` step's rendered nu source and
/// inputs survive for debugging after the job ends, so deleting it immediately
/// would remove diagnostic value the age window instead preserves for a while.
pub fn snippet_dir_for(state_dir: &Path, action_name: &str, job_key: &str) -> PathBuf {
    state_dir.join("snippets").join(action_name).join(job_key)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use tempfile::tempdir;

    /// A generous bound for the tests that are not about the limit.
    fn test_limit() -> StepLimit<'static> {
        StepLimit {
            timeout: Duration::from_secs(60),
            cancel: None,
        }
    }

    #[test]
    fn snippet_sees_job_binding() {
        // Use `sh` (guaranteed present, including in the minimal alpine/musl dev
        // image used by CI's build job) instead of `nu`, which is a host
        // runtime dependency not installed in that image. For non-nu shells each
        // binding arrives as an env var holding the compact-JSON value, so the
        // snippet echoes `$job` and we assert on the serialized form.
        let dir = tempdir().unwrap();
        let runner = SnippetRunner::new(None);
        let mut b = Bindings::new();
        b.insert("job", json!({"id": "hello"}));
        let out = runner
            .run(
                r#"printf '%s' "$job""#,
                &b,
                dir.path(),
                "test",
                Some("sh"),
                test_limit(),
            )
            .unwrap();
        assert!(out.ok, "stderr: {}", out.stderr);
        assert_eq!(
            out.stdout.trim(),
            r#"{"id":"hello"}"#,
            "got {:?}",
            out.stdout
        );
    }

    #[test]
    fn snippet_exit_code_propagates() {
        // `sh` rather than `nu`: see `snippet_sees_job_binding` for why. Exit-code
        // propagation is shell-agnostic, so this also covers the nu path.
        let dir = tempdir().unwrap();
        let runner = SnippetRunner::new(None);
        let out = runner
            .run(
                r#"exit 7"#,
                &Bindings::new(),
                dir.path(),
                "fail",
                Some("sh"),
                test_limit(),
            )
            .unwrap();
        assert!(!out.ok);
        assert_eq!(out.exit_code, 7);
    }

    #[test]
    fn snippet_dispatches_to_declared_shell() {
        let dir = tempdir().unwrap();
        let runner = SnippetRunner::new(None);
        // Non-nu interpreter: bindings arrive as env vars holding compact JSON.
        let mut b = Bindings::new();
        b.insert("job", json!({"id": "hello"}));
        let out = runner
            .run(
                r#"echo "$job""#,
                &b,
                dir.path(),
                "test",
                Some("bash"),
                test_limit(),
            )
            .unwrap();
        assert!(out.ok, "stderr: {}", out.stderr);
        assert_eq!(out.stdout.trim(), r#"{"id":"hello"}"#);
    }

    /// The snippet sees the action's env and secrets, a printed
    /// secret comes back redacted on both streams, and it is on no file.
    #[test]
    fn action_env_reaches_the_snippet_and_secrets_are_scrubbed() {
        let dir = tempdir().unwrap();
        let runner = SnippetRunner {
            nu_binary: "nu".into(),
            env: vec![
                ("SITE".into(), "news.example.com".into()),
                ("TOKEN".into(), "tok_supersecret".into()),
            ],
            secret_values: vec!["tok_supersecret".into()],
        };
        let out = runner
            .run(
                r#"echo "$SITE $TOKEN"; echo "err $TOKEN" >&2"#,
                &Bindings::new(),
                dir.path(),
                "test",
                Some("bash"),
                test_limit(),
            )
            .unwrap();
        assert!(out.ok, "stderr: {}", out.stderr);
        assert_eq!(out.stdout.trim(), "news.example.com [REDACTED]");
        assert_eq!(out.stderr.trim(), "err [REDACTED]");
        for entry in std::fs::read_dir(dir.path()).unwrap() {
            let body = std::fs::read_to_string(entry.unwrap().path()).unwrap();
            assert!(!body.contains("tok_supersecret"), "{body}");
        }
    }

    fn limit_secs(secs: u64) -> StepLimit<'static> {
        StepLimit {
            timeout: Duration::from_secs(secs),
            cancel: None,
        }
    }

    // Not `kill(pid, 0)`: it succeeds on a zombie, which an orphan stays when CI's PID 1 never reaps.
    fn running(pid: i32) -> bool {
        match std::fs::read_to_string(format!("/proc/{pid}/stat")) {
            // The state follows the parenthesised command name.
            Ok(stat) => {
                let (_, rest) = stat.rsplit_once(") ").expect("malformed /proc stat");
                !rest.starts_with(['Z', 'X'])
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => false,
            Err(e) if e.raw_os_error() == Some(libc::ESRCH) => false,
            Err(e) => panic!("cannot read /proc/{pid}/stat: {e}"),
        }
    }

    /// SPEC-3.2.13: a step past its limit is ended with its child processes,
    /// and fails naming the step and the limit.
    #[test]
    fn a_step_past_its_limit_is_ended_with_its_children() {
        let dir = tempdir().unwrap();
        let pidfile = dir.path().join("child.pid");
        let runner = SnippetRunner::new(None);
        let body = format!("sleep 300 & echo $! > '{}'; wait", pidfile.display());
        let started = Instant::now();
        let out = runner
            .run(
                &body,
                &Bindings::new(),
                dir.path(),
                "pre-0",
                Some("sh"),
                limit_secs(1),
            )
            .unwrap();
        assert!(
            started.elapsed() < Duration::from_secs(10),
            "{:?}",
            started.elapsed()
        );
        assert!(!out.ok);
        assert_eq!(
            out.stopped,
            Some(StepStop::TimedOut(Duration::from_secs(1)))
        );
        assert_eq!(out.exit_code, 124);
        assert!(out.stderr.contains("step `pre-0`"), "{}", out.stderr);
        assert!(out.stderr.contains("limit of 1s"), "{}", out.stderr);
        let pid: i32 = std::fs::read_to_string(&pidfile)
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        // The group got SIGKILL at the latest; give the kernel a moment to end it.
        let deadline = Instant::now() + Duration::from_secs(5);
        while running(pid) && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(20));
        }
        assert!(!running(pid), "the step's child {pid} outlived the step");
    }

    /// SPEC-3.2.13, SPEC-3.7.2: a cancel ends a running step promptly.
    #[test]
    fn a_cancel_ends_a_running_step() {
        let dir = tempdir().unwrap();
        let runner = SnippetRunner::new(None);
        let cancel = CancellationToken::new();
        let trip = cancel.clone();
        std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(300));
            trip.cancel();
        });
        let started = Instant::now();
        let out = runner
            .run(
                "sleep 300",
                &Bindings::new(),
                dir.path(),
                "pre-0",
                Some("sh"),
                limit_secs(600).with_cancel(&cancel),
            )
            .unwrap();
        assert!(
            started.elapsed() < Duration::from_secs(10),
            "{:?}",
            started.elapsed()
        );
        assert_eq!(out.stopped, Some(StepStop::Cancelled));
        assert_eq!(out.exit_code, 130);
        assert!(out.stderr.contains("ended by a cancel"), "{}", out.stderr);
    }

    /// SPEC-3.2.13: the error keeps the last 20 lines of the output.
    #[test]
    fn a_stopped_step_reports_the_last_twenty_lines() {
        let dir = tempdir().unwrap();
        let runner = SnippetRunner::new(None);
        let out = runner
            .run(
                "i=1; while [ $i -le 30 ]; do echo line-$i; i=$((i+1)); done; sleep 300",
                &Bindings::new(),
                dir.path(),
                "post-0",
                Some("sh"),
                limit_secs(1),
            )
            .unwrap();
        assert!(out.stderr.contains("line-11\n"), "{}", out.stderr);
        assert!(out.stderr.contains("line-30"), "{}", out.stderr);
        assert!(!out.stderr.contains("line-10\n"), "{}", out.stderr);
    }

    /// SPEC-3.2.13: a step that exits but leaves a child holding its output
    /// open is still bounded by its limit, instead of hanging on the pipe.
    #[test]
    fn a_child_holding_the_pipe_open_does_not_outlast_the_limit() {
        let dir = tempdir().unwrap();
        let runner = SnippetRunner::new(None);
        let started = Instant::now();
        let out = runner
            .run(
                "sleep 300 & exit 0",
                &Bindings::new(),
                dir.path(),
                "pre-0",
                Some("sh"),
                limit_secs(1),
            )
            .unwrap();
        assert!(
            started.elapsed() < Duration::from_secs(10),
            "{:?}",
            started.elapsed()
        );
        assert_eq!(
            out.stopped,
            Some(StepStop::TimedOut(Duration::from_secs(1)))
        );
    }

    /// SPEC-3.2.13: a step that ends in time behaves as before, cancel token
    /// or not.
    #[test]
    fn a_step_that_ends_in_time_is_unchanged() {
        let dir = tempdir().unwrap();
        let runner = SnippetRunner::new(None);
        let cancel = CancellationToken::new();
        let out = runner
            .run(
                "echo ok; echo warn >&2; exit 3",
                &Bindings::new(),
                dir.path(),
                "pre-0",
                Some("sh"),
                limit_secs(60).with_cancel(&cancel),
            )
            .unwrap();
        assert_eq!(out.stopped, None);
        assert_eq!(out.exit_code, 3);
        assert_eq!(out.stdout.trim(), "ok");
        assert_eq!(out.stderr.trim(), "warn");
    }
}
