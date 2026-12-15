//! Broker for an interactive `claude auth login`, driven from the web UI.
//!
//! `claude auth login` is an OAuth flow, but not one that needs a browser on the
//! machine running it: with pipes on stdin/stdout it prints the authorize URL,
//! then blocks reading a code from stdin, and its redirect target is a
//! paste-the-code callback rather than a `localhost` listener. That is what
//! makes it brokerable from a container:
//!
//! ```text
//! Opening browser to sign in...
//! If the browser didn't open, visit: https://claude.com/cai/oauth/authorize?code=true&...
//! Paste code here if prompted >
//! ```
//!
//! So the daemon spawns the child, hands the operator the URL, takes the code
//! back through a form, and writes it to the child's stdin. The child must stay
//! alive between those two requests because it holds the PKCE verifier the code
//! is redeemed against; that is why this is daemon state and not a pair of
//! independent handlers. A wrong code does not kill it (`Invalid code. Please
//! make sure the full code was copied.` on stderr, prompt re-armed), so a retry
//! reuses the same session.
//!
//! The alternative remains an `ANTHROPIC_API_KEY` typed into the same card,
//! which is the right credential for API-billed deployments.

use std::io::{BufRead, BufReader, Write};
use std::path::PathBuf;
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use crate::error::{Error, Result};

/// How long to wait for the child to print its authorize URL before giving up.
const URL_TIMEOUT: Duration = Duration::from_secs(30);
/// SPEC-7.5.4: how long to wait for the child to exit after the code is submitted, unless
/// `CLAUDE_RUN_LOGIN_CODE_TIMEOUT_SECONDS` sets another.
const DEFAULT_CODE_TIMEOUT: Duration = Duration::from_secs(45);
/// SPEC-7.5.4: the environment variable that sets the code wait, in whole seconds.
pub const CODE_TIMEOUT_ENV: &str = "CLAUDE_RUN_LOGIN_CODE_TIMEOUT_SECONDS";
/// SPEC-7.5.4: the inclusive range of seconds the variable accepts.
const CODE_TIMEOUT_SECS_RANGE: std::ops::RangeInclusive<u64> = 1..=900;

/// SPEC-7.5.4: the code wait from an environment value. Unset is the default; anything that is
/// not a whole number of seconds in `1..=900` is an error naming the variable and the value, never
/// replaced by the default.
pub fn parse_code_timeout(raw: Option<&str>) -> Result<Duration> {
    let Some(raw) = raw else {
        return Ok(DEFAULT_CODE_TIMEOUT);
    };
    let secs = if !raw.is_empty() && raw.bytes().all(|b| b.is_ascii_digit()) {
        raw.parse::<u64>().ok()
    } else {
        None
    };
    match secs {
        Some(s) if CODE_TIMEOUT_SECS_RANGE.contains(&s) => Ok(Duration::from_secs(s)),
        _ => Err(Error::Secret(format!(
            "{CODE_TIMEOUT_ENV} must be a whole number of seconds from {} to {}, got `{raw}`",
            CODE_TIMEOUT_SECS_RANGE.start(),
            CODE_TIMEOUT_SECS_RANGE.end()
        ))),
    }
}

/// SPEC-7.5.4: read `CLAUDE_RUN_LOGIN_CODE_TIMEOUT_SECONDS` from the process environment. A value
/// that is not valid Unicode is an error like any other invalid value, not "unset".
pub fn code_timeout_from_env() -> Result<Duration> {
    match std::env::var_os(CODE_TIMEOUT_ENV) {
        None => parse_code_timeout(None),
        Some(os) => match os.to_str() {
            Some(s) => parse_code_timeout(Some(s)),
            None => Err(Error::Secret(format!(
                "{CODE_TIMEOUT_ENV} must be a whole number of seconds, got a value that is not valid Unicode: `{}`",
                os.to_string_lossy()
            ))),
        },
    }
}
/// A started login older than this is abandoned: the child holds a PKCE verifier
/// and a pipe, and an operator who wandered off should not pin either forever.
pub const SESSION_MAX_AGE: Duration = Duration::from_secs(15 * 60);

/// What the Auth card renders for an in-flight login.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PendingView {
    /// The authorize URL to open.
    pub url: String,
    /// Seconds since the login was started.
    pub age_secs: u64,
}

/// A live `claude auth login` child plus everything needed to finish it.
struct Pending {
    child: Child,
    stdin: ChildStdin,
    url: String,
    /// The agent config dir the child signs in under; read back to verify the sign-in.
    config_dir: PathBuf,
    started: Instant,
    /// Everything the child has written to stdout and stderr, appended by the
    /// reader threads. The tail is what the operator is shown when a code is
    /// refused, so the CLI's own wording reaches the page instead of a generic
    /// failure.
    output: Arc<Mutex<String>>,
    /// Only what the child wrote to stderr. A refused code is the CLI's own
    /// `Invalid code...` on stderr, while stdout carries the banner and the
    /// re-armed prompt; keeping them apart is what stops ordinary stdout
    /// chatter from reading as a refusal.
    errors: Arc<Mutex<String>>,
}

impl Pending {
    /// Kill the child and reap it. Called on cancel, expiry, and every failure
    /// path, so no login session outlives its usefulness.
    fn terminate(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// Outcome of submitting a code.
#[derive(Debug, PartialEq, Eq)]
pub enum CodeOutcome {
    /// The child exited 0 and the credentials file it left was verified (SPEC-7.5.5).
    LoggedIn,
    /// The child exited 0 but the credentials file is not usable (SPEC-7.5.5). Carries what was
    /// observed. The session is over and the login-required gate stays as it was.
    Failed(String),
    /// The child rejected the code and is still waiting: the operator can paste
    /// another one into the same session. Carries the CLI's own message.
    Retry(String),
}

/// Daemon-wide holder for the one login that may be in flight.
#[derive(Clone)]
pub struct LoginBroker {
    pending: Arc<Mutex<Option<Pending>>>,
    /// SPEC-7.5.4: how long `submit_code` waits after a code is written.
    code_timeout: Duration,
}

impl Default for LoginBroker {
    fn default() -> Self {
        Self {
            pending: Arc::default(),
            code_timeout: DEFAULT_CODE_TIMEOUT,
        }
    }
}

impl LoginBroker {
    pub fn new() -> Self {
        Self::default()
    }

    /// SPEC-7.5.4: the same broker with another post-code wait.
    pub fn with_code_timeout(mut self, code_timeout: Duration) -> Self {
        self.code_timeout = code_timeout;
        self
    }

    /// Start `claude auth login` under `config_dir` and return the authorize URL.
    ///
    /// Replaces any existing session: the operator pressing the button again
    /// means the old URL is stale, and leaving the old child running would leak
    /// a process. Blocking (spawn plus a bounded read), so callers on an async
    /// task must wrap it.
    // SPEC-7.5.1 through SPEC-7.5.3: replaces any in-flight session; fails and kills the child if no
    // authorize URL appears within `URL_TIMEOUT`.
    pub fn start(&self, binary: &str, config_dir: &PathBuf) -> Result<String> {
        self.cancel();

        let mut child = Command::new(binary)
            .arg("auth")
            .arg("login")
            .env("CLAUDE_CONFIG_DIR", config_dir)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .map_err(|e| Error::Secret(format!("spawning `{binary} auth login`: {e}")))?;

        let stdin = child
            .stdin
            .take()
            .ok_or_else(|| Error::Secret("claude login child has no stdin".to_string()))?;
        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| Error::Secret("claude login child has no stdout".to_string()))?;
        let stderr = child
            .stderr
            .take()
            .ok_or_else(|| Error::Secret("claude login child has no stderr".to_string()))?;

        let output = Arc::new(Mutex::new(String::new()));
        let errors = Arc::new(Mutex::new(String::new()));
        let (url_tx, url_rx) = std::sync::mpsc::channel::<String>();

        // stdout reader: forwards the authorize URL as soon as it appears, and
        // keeps draining afterwards so the pipe never fills and blocks the child.
        {
            let output = Arc::clone(&output);
            std::thread::spawn(move || {
                let mut sent = false;
                for line in BufReader::new(stdout)
                    .lines()
                    .map_while(std::result::Result::ok)
                {
                    // Append BEFORE announcing the URL. `start()` returns as soon
                    // as it receives the URL, and `submit_code` marks the output
                    // length it has already seen; announcing first lets this line
                    // land after that mark, where it reads as the CLI answering
                    // the code.
                    append(&output, &line);
                    if !sent {
                        if let Some(url) = extract_url(&line) {
                            sent = url_tx.send(url).is_ok();
                        }
                    }
                }
            });
        }
        // stderr reader: this is where `Invalid code` and any real failure land.
        {
            let output = Arc::clone(&output);
            let errors = Arc::clone(&errors);
            std::thread::spawn(move || {
                for line in BufReader::new(stderr)
                    .lines()
                    .map_while(std::result::Result::ok)
                {
                    append(&errors, &line);
                    append(&output, &line);
                }
            });
        }

        let url = match url_rx.recv_timeout(URL_TIMEOUT) {
            Ok(u) => u,
            Err(_) => {
                let _ = child.kill();
                let _ = child.wait();
                let seen = output.lock().map(|o| o.clone()).unwrap_or_default();
                return Err(Error::Secret(format!(
                    "`{binary} auth login` printed no authorize URL within {}s. Output so far: {}",
                    URL_TIMEOUT.as_secs(),
                    tail(&seen)
                )));
            }
        };

        *self.lock()? = Some(Pending {
            child,
            stdin,
            url: url.clone(),
            config_dir: config_dir.clone(),
            started: Instant::now(),
            output,
            errors,
        });
        Ok(url)
    }

    /// Write `code` to the waiting child and report what happened.
    ///
    /// `Ok(LoggedIn)` clears the session. `Ok(Retry)` keeps it, because the CLI
    /// re-arms its prompt after a bad code. Every error path terminates the
    /// child rather than leaving a half-dead session behind.
    // SPEC-7.5.1 through SPEC-7.5.3, SPEC-7.5.5: exit 0 is LoggedIn only once the credentials file
    // verifies, else Failed; a refused code keeps the session and returns the CLI's wording as Retry.
    pub fn submit_code(&self, code: &str) -> Result<CodeOutcome> {
        let mut slot = self.lock()?;
        let Some(pending) = slot.as_mut() else {
            return Err(Error::Secret(
                "no sign-in is in progress; start one first".to_string(),
            ));
        };

        // Mark stderr, not the combined buffer: only the CLI's own error output
        // answers a submitted code.
        let mark = pending
            .errors
            .lock()
            .map(|o| o.len())
            .map_err(|e| Error::Secret(format!("login output lock poisoned: {e}")))?;

        if let Err(e) = writeln!(pending.stdin, "{}", code.trim()) {
            pending.terminate();
            *slot = None;
            return Err(Error::Secret(format!("writing the code to `claude`: {e}")));
        }
        if let Err(e) = pending.stdin.flush() {
            pending.terminate();
            *slot = None;
            return Err(Error::Secret(format!("flushing the code to `claude`: {e}")));
        }

        // Poll for exit. The child stays alive on a bad code, so a timeout here
        // is the normal "wrong code" path, not a hang.
        let deadline = Instant::now() + self.code_timeout;
        loop {
            match pending.child.try_wait() {
                Ok(Some(status)) => {
                    let seen = pending.output.lock().map(|o| o.clone()).unwrap_or_default();
                    let _ = pending.child.wait();
                    let config_dir = pending.config_dir.clone();
                    *slot = None;
                    return if status.success() {
                        Ok(verified_outcome(&config_dir))
                    } else {
                        Err(Error::Secret(format!(
                            "`claude auth login` exited {}: {}",
                            status.code().unwrap_or(-1),
                            tail(&seen)
                        )))
                    };
                }
                Ok(None) => {}
                Err(e) => {
                    pending.terminate();
                    *slot = None;
                    return Err(Error::Secret(format!("waiting for `claude`: {e}")));
                }
            }
            let fresh = pending
                .errors
                .lock()
                .map(|o| o[mark.min(o.len())..].trim().to_string())
                .unwrap_or_default();
            if !fresh.is_empty() {
                // An exit outranks late output: closing the pipes flushes the
                // unterminated prompt as one last line, and reporting that as a
                // refusal would fail a login that actually succeeded.
                // Re-check before believing the text.
                if let Ok(Some(status)) = pending.child.try_wait() {
                    let seen = pending.output.lock().map(|o| o.clone()).unwrap_or_default();
                    let _ = pending.child.wait();
                    let config_dir = pending.config_dir.clone();
                    *slot = None;
                    return if status.success() {
                        Ok(verified_outcome(&config_dir))
                    } else {
                        Err(Error::Secret(format!(
                            "`claude auth login` exited {}: {}",
                            status.code().unwrap_or(-1),
                            tail(&seen)
                        )))
                    };
                }
                // The CLI said something without exiting: a refused code. Hand
                // its own wording back and keep the session for another try.
                return Ok(CodeOutcome::Retry(tail(&fresh)));
            }
            if Instant::now() >= deadline {
                pending.terminate();
                *slot = None;
                return Err(Error::Secret(format!(
                    "`claude auth login` neither finished nor answered within {}s",
                    self.code_timeout.as_secs()
                )));
            }
            std::thread::sleep(Duration::from_millis(200));
        }
    }

    /// Abandon any in-flight login.
    // SPEC-7.5.1 through SPEC-7.5.3: an operator can explicitly abandon an in-flight session,
    // killing its child immediately rather than waiting for the staleness
    // drop.
    pub fn cancel(&self) {
        if let Ok(mut slot) = self.pending.lock() {
            if let Some(mut p) = slot.take() {
                p.terminate();
            }
        }
    }

    /// The in-flight login for the page, dropping one that has aged out.
    // SPEC-7.5.1 through SPEC-7.5.3: a session unclaimed longer than `SESSION_MAX_AGE` is dropped
    // the next time it is viewed.
    pub fn view(&self) -> Option<PendingView> {
        let mut slot = self.pending.lock().ok()?;
        let expired = slot
            .as_ref()
            .is_some_and(|p| p.started.elapsed() > SESSION_MAX_AGE);
        if expired {
            if let Some(mut p) = slot.take() {
                p.terminate();
            }
            return None;
        }
        slot.as_ref().map(|p| PendingView {
            url: p.url.clone(),
            age_secs: p.started.elapsed().as_secs(),
        })
    }

    fn lock(&self) -> Result<std::sync::MutexGuard<'_, Option<Pending>>> {
        self.pending
            .lock()
            .map_err(|e| Error::Secret(format!("login broker lock poisoned: {e}")))
    }
}

/// SPEC-7.5.5: a child that exited 0 is `LoggedIn` only when the credentials file it left is
/// usable. Reads only; the broker never renames, copies or deletes a credential file.
fn verified_outcome(config_dir: &std::path::Path) -> CodeOutcome {
    verify_outcome_at(config_dir, chrono::Utc::now())
}

fn verify_outcome_at(
    config_dir: &std::path::Path,
    now: chrono::DateTime<chrono::Utc>,
) -> CodeOutcome {
    let state = crate::service_auth::inspect_credentials(config_dir);
    match state.verify_signin(now) {
        Ok(expires_at) => {
            tracing::info!(expires_at = %expires_at.to_rfc3339(), "claude sign-in verified");
            CodeOutcome::LoggedIn
        }
        Err(observed) => {
            tracing::error!(state = %state.describe(), "claude sign-in exited 0 but left no usable credentials file");
            CodeOutcome::Failed(observed)
        }
    }
}

fn append(buf: &Arc<Mutex<String>>, line: &str) {
    if let Ok(mut b) = buf.lock() {
        b.push_str(line);
        b.push('\n');
    }
}

/// The last 400 characters, so a page shows the CLI's message without pasting a
/// screenful of banner.
fn tail(s: &str) -> String {
    let t = s.trim();
    match t.char_indices().nth_back(399) {
        Some((i, _)) => format!("...{}", &t[i..]),
        None => t.to_string(),
    }
}

/// Pull the authorize URL out of a line of the CLI's output. Matches on the
/// scheme rather than the surrounding prose, so a reworded prompt still works.
fn extract_url(line: &str) -> Option<String> {
    let start = line.find("https://")?;
    let rest = &line[start..];
    let end = rest.find(|c: char| c.is_whitespace()).unwrap_or(rest.len());
    let url = rest[..end].trim_end_matches(['.', ',']);
    url.contains("oauth").then(|| url.to_string())
}

/// Strip any URL out of `s` before it reaches a log line. The CLI's own output
/// (buffered into an error message or a refusal's wording) can carry the
/// authorize URL, whose query string holds the PKCE state; a log line must
/// never repeat it.
pub fn redact_urls(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let mut rest = s;
    while let Some(start) = rest.find("https://") {
        out.push_str(&rest[..start]);
        let after = &rest[start..];
        let end = after.find(char::is_whitespace).unwrap_or(after.len());
        out.push_str("[redacted-url]");
        rest = &after[end..];
    }
    out.push_str(rest);
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testutil::write_stub;

    #[test]
    fn the_authorize_url_is_recognized_in_the_cli_wording() {
        let line = "If the browser didn't open, visit: https://claude.com/cai/oauth/authorize?code=true&client_id=abc&state=xyz";
        assert_eq!(
            extract_url(line).as_deref(),
            Some("https://claude.com/cai/oauth/authorize?code=true&client_id=abc&state=xyz")
        );
    }

    #[test]
    fn non_oauth_lines_are_not_mistaken_for_the_url() {
        assert_eq!(extract_url("Opening browser to sign in..."), None);
        assert_eq!(
            extract_url("see https://docs.claude.com/help for more"),
            None
        );
        assert_eq!(extract_url("Paste code here if prompted > "), None);
    }

    #[test]
    fn redact_urls_strips_the_authorize_url_and_its_query_string() {
        let msg = "`claude auth login` exited 1: If the browser didn't open, visit: https://claude.com/cai/oauth/authorize?code=true&client_id=abc&state=xyz and paste the code";
        let redacted = redact_urls(msg);
        assert!(!redacted.contains("https://"), "{redacted}");
        assert!(!redacted.contains("state=xyz"), "{redacted}");
        assert!(redacted.contains("[redacted-url]"), "{redacted}");
        assert!(redacted.contains("and paste the code"), "{redacted}");
    }

    #[test]
    fn redact_urls_leaves_plain_text_alone() {
        assert_eq!(
            redact_urls("Invalid code. Please try again."),
            "Invalid code. Please try again."
        );
    }

    #[test]
    fn tail_keeps_the_end_and_marks_the_cut() {
        assert_eq!(tail("  short message  "), "short message");
        let long = "x".repeat(1000);
        let t = tail(&long);
        assert!(t.starts_with("..."), "{t}");
        assert_eq!(t.chars().count(), 403);
    }

    /// The broker drives a real child over pipes: a stub that prints the URL,
    /// reads a line, and exits 0 on the expected code. Proves the two-step
    /// handshake without contacting Anthropic.
    #[test]
    fn a_login_round_trips_through_the_broker() {
        let tmp = tempfile::tempdir().unwrap();
        let stub = tmp.path().join("claude-stub");
        // Written by an external `sh`, so this process never holds a
        // writable descriptor a sibling test thread's fork could carry into the
        // exec below (`ETXTBSY`). See `crate::testutil::write_stub`.
        write_stub(
            &stub,
            "#!/bin/sh\n\
             echo \"Opening browser to sign in...\"\n\
             echo \"If the browser didn't open, visit: https://claude.com/cai/oauth/authorize?code=true&state=s\"\n\
             printf 'Paste code here if prompted > '\n\
             read code\n\
             if [ \"$code\" = \"good-code\" ]; then\n\
             printf '{\"claudeAiOauth\":{\"expiresAt\":4102444800000}}' > \"$CLAUDE_CONFIG_DIR/.credentials.json\"\n\
             exit 0\n\
             fi\n\
             echo 'Invalid code. Please make sure the full code was copied.' >&2\n\
             sleep 30\n",
        );

        let broker = LoginBroker::new();
        let dir = tmp.path().to_path_buf();
        let url = broker.start(stub.to_str().unwrap(), &dir).unwrap();
        assert!(url.contains("oauth/authorize"), "{url}");
        assert!(broker.view().is_some(), "the session is held for the code");

        // A wrong code keeps the session and returns the CLI's own wording.
        match broker.submit_code("wrong").unwrap() {
            CodeOutcome::Retry(msg) => assert!(msg.contains("Invalid code"), "{msg}"),
            other => panic!("expected a retry, got {other:?}"),
        }
        assert!(broker.view().is_some(), "a refused code keeps the session");

        broker.cancel();
        assert!(broker.view().is_none(), "cancel terminates the session");

        // The happy path clears the session.
        broker.start(stub.to_str().unwrap(), &dir).unwrap();
        assert_eq!(
            broker.submit_code("good-code").unwrap(),
            CodeOutcome::LoggedIn
        );
        assert!(broker.view().is_none(), "a completed login holds nothing");
    }

    /// A stub `claude auth login` that exits 0 on any code, leaving whatever the test put in `dir`.
    fn exit_zero_login(dir: &std::path::Path) -> (LoginBroker, String) {
        let stub = dir.join("claude-stub");
        write_stub(
            &stub,
            "#!/bin/sh\n\
             echo \"If the browser didn't open, visit: https://claude.com/cai/oauth/authorize?code=true&state=s\"\n\
             printf 'Paste code here if prompted > '\n\
             read code\n\
             exit 0\n",
        );
        (LoginBroker::new(), stub.to_str().unwrap().to_string())
    }

    const SECRET: &str = "sk-ant-oat01-SECRET-TOKEN-VALUE";

    fn credentials_json(expires_at: i64) -> String {
        format!(
            r#"{{"claudeAiOauth":{{"accessToken":"{SECRET}","refreshToken":"{SECRET}","expiresAt":{expires_at},"refreshTokenExpiresAt":4102444800000}}}}"#
        )
    }

    fn submit_after_exit_zero(dir: &std::path::Path) -> (CodeOutcome, String) {
        let (broker, stub) = exit_zero_login(dir);
        broker.start(&stub, &dir.to_path_buf()).unwrap();
        let (outcome, logs) = crate::testutil::capture_logs(|| broker.submit_code("any").unwrap());
        assert!(broker.view().is_none(), "a finished sign-in holds nothing");
        (outcome, logs)
    }

    /// Every file name in `dir` except the stub, with its bytes, sorted.
    fn snapshot(dir: &std::path::Path) -> Vec<(String, Vec<u8>)> {
        let mut v: Vec<_> = std::fs::read_dir(dir)
            .unwrap()
            .map(|e| {
                let e = e.unwrap();
                (
                    e.file_name().to_string_lossy().into_owned(),
                    std::fs::read(e.path()).unwrap(),
                )
            })
            .filter(|(n, _)| n != "claude-stub")
            .collect();
        v.sort();
        v
    }

    /// SPEC-7.5.5: exit 0 with a future `expiresAt` is `LoggedIn` and logs the expiry at `info`,
    /// never a token.
    #[test]
    fn exit_zero_with_a_future_expiry_is_logged_in() {
        let tmp = tempfile::tempdir().unwrap();
        std::fs::write(
            tmp.path().join(".credentials.json"),
            credentials_json(4102444800000),
        )
        .unwrap();
        let (outcome, logs) = submit_after_exit_zero(tmp.path());
        assert_eq!(outcome, CodeOutcome::LoggedIn);
        assert!(logs.contains("claude sign-in verified"), "{logs}");
        assert!(logs.contains("2100-01-01"), "{logs}");
        assert!(!logs.contains(SECRET), "{logs}");
    }

    /// SPEC-7.5.5: a missing file, unparsable JSON, no `claudeAiOauth` entry, a zero or past
    /// `expiresAt`, or a newer tmp sibling each end as `Failed` with the observed values, an
    /// `error` log, no token anywhere, and every file left byte-identical.
    #[test]
    fn exit_zero_with_an_unusable_file_is_failed() {
        fn live(dir: &std::path::Path, body: &str) {
            std::fs::write(dir.join(".credentials.json"), body).unwrap();
        }
        type Setup = Box<dyn Fn(&std::path::Path)>;
        let cases: Vec<(&str, &str, Setup)> = vec![
            ("missing", "is missing", Box::new(|_| {})),
            (
                "unparsable",
                "not valid JSON",
                Box::new(|d| live(d, &format!("{{{SECRET}"))),
            ),
            (
                "no entry",
                "no claudeAiOauth entry",
                Box::new(|d| live(d, &format!(r#"{{"other":"{SECRET}"}}"#))),
            ),
            (
                "zero",
                "expiresAt of zero",
                Box::new(|d| live(d, &credentials_json(0))),
            ),
            (
                "past",
                "in the past",
                Box::new(|d| live(d, &credentials_json(1_000_000_000_000))),
            ),
            (
                "newer sibling",
                "newer .credentials.json.tmp.",
                Box::new(|d| {
                    live(d, &credentials_json(4102444800000));
                    let tmp = d.join(".credentials.json.tmp.1234");
                    std::fs::write(&tmp, credentials_json(4102444800000)).unwrap();
                    std::fs::File::options()
                        .write(true)
                        .open(&tmp)
                        .unwrap()
                        .set_modified(std::time::SystemTime::now() + Duration::from_secs(60))
                        .unwrap();
                }),
            ),
        ];
        for (name, expect, setup) in cases {
            let tmp = tempfile::tempdir().unwrap();
            setup(tmp.path());
            let before = snapshot(tmp.path());
            let (outcome, logs) = submit_after_exit_zero(tmp.path());
            let CodeOutcome::Failed(observed) = outcome else {
                panic!("{name}: expected Failed, got {outcome:?}");
            };
            assert!(observed.contains(expect), "{name}: {observed}");
            assert!(observed.contains(".credentials.json"), "{name}: {observed}");
            assert!(logs.contains("ERROR"), "{name}: {logs}");
            assert!(
                logs.contains("no usable credentials file"),
                "{name}: {logs}"
            );
            assert!(
                !observed.contains(SECRET) && !logs.contains(SECRET),
                "{name}: a token reached the card or the log"
            );
            assert_eq!(
                before,
                snapshot(tmp.path()),
                "{name}: the broker changed a credential file"
            );
        }
    }

    /// SPEC-7.5.4: unset is `45s`, and `1` and `900` are the accepted bounds.
    #[test]
    fn the_code_wait_defaults_to_45s_and_accepts_its_bounds() {
        assert_eq!(parse_code_timeout(None).unwrap(), Duration::from_secs(45));
        assert_eq!(
            parse_code_timeout(Some("1")).unwrap(),
            Duration::from_secs(1)
        );
        assert_eq!(
            parse_code_timeout(Some("900")).unwrap(),
            Duration::from_secs(900)
        );
        assert_eq!(
            parse_code_timeout(Some("45")).unwrap(),
            Duration::from_secs(45)
        );
    }

    /// SPEC-7.5.4: a value that is not a whole number in `1..=900` is an error naming the variable
    /// and the offending value, never the default.
    #[test]
    fn an_invalid_code_wait_is_an_error_naming_the_variable_and_value() {
        for bad in ["0", "901", "abc", "", "-5", "1.5", "+5", " 5", "5s"] {
            let err = parse_code_timeout(Some(bad)).unwrap_err().to_string();
            assert!(err.contains(CODE_TIMEOUT_ENV), "{bad:?}: {err}");
            assert!(err.contains(&format!("`{bad}`")), "{bad:?}: {err}");
        }
    }

    /// SPEC-7.5.4: the timeout error states the seconds in force. A child that reads the code and
    /// then says nothing runs the wait out.
    #[test]
    fn the_timeout_error_states_the_configured_seconds() {
        let tmp = tempfile::tempdir().unwrap();
        let stub = tmp.path().join("claude-stub");
        write_stub(
            &stub,
            "#!/bin/sh\n\
             echo \"If the browser didn't open, visit: https://claude.com/cai/oauth/authorize?code=true&state=s\"\n\
             printf 'Paste code here if prompted > '\n\
             read code\n\
             sleep 30\n",
        );
        let broker = LoginBroker::new().with_code_timeout(Duration::from_secs(1));
        broker
            .start(stub.to_str().unwrap(), &tmp.path().to_path_buf())
            .unwrap();
        let err = broker.submit_code("any-code").unwrap_err().to_string();
        assert!(err.contains("within 1s"), "{err}");
        assert!(broker.view().is_none(), "a timed-out session is dropped");
    }

    /// Submitting with no session in flight is an error naming the fix, not a
    /// silent no-op.
    #[test]
    fn submitting_without_a_session_errors() {
        let broker = LoginBroker::new();
        let err = broker.submit_code("whatever").unwrap_err();
        assert!(err.to_string().contains("start one first"), "{err}");
    }

    /// Banner lines the child prints after its authorize URL are not
    /// the CLI answering a code, and must never be reported as a refusal.
    ///
    /// The stub emits the URL, then a slow trickle of further banner lines, so
    /// they are guaranteed to be in flight when the code is submitted. Before
    /// the fix `start()` announced the URL before appending it, and the poll
    /// loop read whichever line arrived after its mark, so a correct code came
    /// back as `Retry` carrying banner text.
    #[test]
    fn banner_lines_after_the_url_are_not_a_refusal() {
        let tmp = tempfile::tempdir().unwrap();
        let stub = tmp.path().join("chatty");
        write_stub(
            &stub,
            "#!/bin/sh\n\
             echo \"If the browser didn't open, visit: https://claude.com/cai/oauth/authorize?code=true&state=s\"\n\
             i=0\n\
             while [ $i -lt 5 ]; do echo \"still working on it $i\"; sleep 0.1; i=$((i+1)); done\n\
             printf 'Paste code here if prompted > '\n\
             read code\n\
             if [ \"$code\" = \"good-code\" ]; then\n\
             printf '{\"claudeAiOauth\":{\"expiresAt\":4102444800000}}' > \"$CLAUDE_CONFIG_DIR/.credentials.json\"\n\
             exit 0\n\
             fi\n\
             echo 'Invalid code. Please make sure the full code was copied.' >&2\n\
             sleep 30\n",
        );

        let broker = LoginBroker::new();
        let dir = tmp.path().to_path_buf();
        broker.start(stub.to_str().unwrap(), &dir).unwrap();
        assert_eq!(
            broker.submit_code("good-code").unwrap(),
            CodeOutcome::LoggedIn,
            "banner output after the URL must not read as a refused code"
        );
        assert!(broker.view().is_none(), "a completed login holds nothing");
    }

    /// The refusal path still reports the CLI's own wording, so a banner line
    /// being misread never turns every refusal into a success.
    #[test]
    fn a_refused_code_still_reports_the_clis_wording() {
        let tmp = tempfile::tempdir().unwrap();
        let stub = tmp.path().join("refuser");
        write_stub(
            &stub,
            "#!/bin/sh\n\
             echo \"If the browser didn't open, visit: https://claude.com/cai/oauth/authorize?code=true&state=s\"\n\
             read code\n\
             echo 'Invalid code. Please make sure the full code was copied.' >&2\n\
             sleep 30\n",
        );

        let broker = LoginBroker::new();
        let dir = tmp.path().to_path_buf();
        broker.start(stub.to_str().unwrap(), &dir).unwrap();
        match broker.submit_code("wrong").unwrap() {
            CodeOutcome::Retry(msg) => {
                assert!(msg.contains("Invalid code"), "{msg}");
                assert!(
                    !msg.contains("oauth/authorize"),
                    "the banner is not the refusal reason: {msg}"
                );
            }
            other => panic!("expected a retry, got {other:?}"),
        }
        assert!(broker.view().is_some(), "a refused code keeps the session");
        broker.cancel();
    }

    /// A child that never prints a URL is killed and reported, not left running.
    #[test]
    fn a_child_that_prints_no_url_is_reaped() {
        let tmp = tempfile::tempdir().unwrap();
        let stub = tmp.path().join("silent");
        write_stub(&stub, "#!/bin/sh\nexit 3\n");

        let broker = LoginBroker::new();
        let err = broker
            .start(stub.to_str().unwrap(), &tmp.path().to_path_buf())
            .unwrap_err();
        assert!(err.to_string().contains("no authorize URL"), "{err}");
        assert!(broker.view().is_none());
    }
}
