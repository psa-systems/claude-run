//! The daemon's own logins to Claude, YouTrack and Forgejo, entered on the
//! Settings page and materialized into the files and env the CLIs read.
//!
//! Before this the daemon had exactly one way to reach YouTrack or Forgejo for
//! its own scheduler work: whatever the host operator had logged in with, i.e.
//! `~/.config/youtrack-cli` and `~/.local/share/forgejo-cli/keys.json`. A
//! container has neither, so every poll failed with `no instance configured.
//! Run 'yt auth login --base-url <url>'`, and the fix was a CLI the operator was
//! not supposed to need. Now the operator types the credentials into the web UI
//! once and this module writes them where the CLIs look:
//!
//! - **YouTrack**: a single-file `yt` config at `<config_dir>/auth/youtrack.yml`
//!   (`url:` + `token:`, 0600), pointed at by `YOUTRACK_CLI_CONFIG` which the
//!   daemon exports at startup. Every `yt` child inherits it, so no call site
//!   changes. A per-job credential (an action's `youtrack.token_ref`) sets the
//!   same variable in the child's own env and still wins.
//! - **Forgejo**: `keys.json` in the daemon's XDG data dir, the exact file
//!   `fj auth add-key` writes, through the same writer the per-job path uses.
//! - **GitHub**: `gh`'s own `hosts.yml`, written by `gh auth login --with-token`
//!   itself (the tool's own writer, not a format this module reproduces) under
//!   `<config_dir>/auth/gh`, pointed at by `GH_CONFIG_DIR` which the daemon
//!   exports at startup next to `YOUTRACK_CLI_CONFIG`.
//! - **Claude**: the API key is handed to [`crate::claude::ClaudeInvoker`] as
//!   `ANTHROPIC_API_KEY` for the child. It is an alternative to an interactive
//!   `claude auth login` inside the container, not a replacement: an OAuth login
//!   in the agent's config dir keeps working and is not touched here.
//!
//! Only the non-secret parts (base URL, host, secret NAMES) live in the
//! `config.auth` settings document. The tokens live encrypted in the secrets
//! store and are read back only here.

use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};

use chrono::{DateTime, Utc};

use crate::db::DbPool;

use crate::config::{AuthConfig, Paths, DEFAULT_GIT_AUTHOR_EMAIL, DEFAULT_GIT_AUTHOR_NAME};
use crate::error::Result;
use crate::secrets::{resolve_secret, SecretsKey};

/// Env var naming the single-file `yt` config. Exported by the daemon so every
/// `yt` child inherits the configured login.
pub const YT_CONFIG_ENV: &str = "YOUTRACK_CLI_CONFIG";

/// Env var naming `gh`'s own config dir. Exported by the daemon so every `gh`
/// child (the runner's own `GithubForge` calls and agent sessions) inherits
/// the configured login.
pub const GH_CONFIG_ENV: &str = "GH_CONFIG_DIR";

/// Live Anthropic API key, shared with the `claude` invoker. A `std::sync`
/// lock because the reader (`ClaudeInvoker::invoke`) is synchronous.
pub type ApiKeyHandle = Arc<RwLock<Option<String>>>;

/// Where the materialized `yt` config lives. Fixed, so `YOUTRACK_CLI_CONFIG` can
/// be exported once at startup and stay correct as the credential changes.
// SPEC-7.3.1 through SPEC-7.3.4: a fixed path so the exported env var stays correct across saves.
pub fn yt_config_path(paths: &Paths) -> PathBuf {
    paths.config_dir.join("auth").join("youtrack.yml")
}

/// Export [`YT_CONFIG_ENV`] for this process and its children.
///
/// Called once at serve start, before any child is spawned. Exported even when
/// nothing is configured yet: `yt` treats a missing config file as "no instance
/// configured" (verified against yt 0.13.0), which is the same state the daemon
/// would be in anyway, and it means a credential saved later needs no restart.
///
/// # Safety
///
/// `std::env::set_var` is not thread-safe against concurrent `getenv`. This runs
/// on the serve path before the daemon spawns anything, which is the same
/// discipline the rest of the startup sequence follows.
// SPEC-7.3.1 through SPEC-7.3.4: exported once at serve start, before any child is spawned.
pub fn export_yt_config_env(paths: &Paths) {
    std::env::set_var(YT_CONFIG_ENV, yt_config_path(paths));
}

/// Where the materialized `gh` config lives. Fixed, so [`GH_CONFIG_ENV`] can be
/// exported once at startup and stay correct as the credential changes.
// SPEC-7.3.1 through SPEC-7.3.4: a fixed path so the exported env var stays correct across saves.
pub fn gh_config_dir(paths: &Paths) -> PathBuf {
    paths.config_dir.join("auth").join("gh")
}

/// Export [`GH_CONFIG_ENV`] for this process and its children. See
/// [`export_yt_config_env`] for why this runs unconditionally at serve start,
/// before any child is spawned, and the same `set_var` safety note applies.
///
/// # Safety
///
/// `std::env::set_var` is not thread-safe against concurrent `getenv`. This
/// runs on the serve path before the daemon spawns anything.
// SPEC-7.3.1 through SPEC-7.3.4: exported once at serve start, before any child is spawned.
pub fn export_gh_config_env(paths: &Paths) {
    std::env::set_var(GH_CONFIG_ENV, gh_config_dir(paths));
}

/// Where the materialized git identity config lives: the path
/// `GIT_CONFIG_GLOBAL` names in the container image
/// (`oci-build/Dockerfile`: `/config/git/config`, i.e.
/// `<config_dir>/git/config`), so the env var can be exported once at startup
/// and stay correct as the credential changes. A host install leaves
/// `GIT_CONFIG_GLOBAL` unset and resolves git config the normal way; this path
/// only matters once [`export_git_config_env`] points the var at it.
// SPEC-7.3.1 through SPEC-7.3.4: a fixed path so the exported env var stays correct across saves.
pub fn git_config_path(paths: &Paths) -> PathBuf {
    paths.config_dir.join("git").join("config")
}

/// Export `GIT_CONFIG_GLOBAL` for this process and its children, pointing at
/// [`git_config_path`]. See [`export_yt_config_env`] for why this runs
/// unconditionally at serve start, before any child is spawned, and the same
/// `set_var` safety note applies.
///
/// # Safety
///
/// `std::env::set_var` is not thread-safe against concurrent `getenv`. This
/// runs on the serve path before the daemon spawns anything.
// SPEC-7.3.1 through SPEC-7.3.4: exported once at serve start, before any child is spawned.
pub fn export_git_config_env(paths: &Paths) {
    std::env::set_var("GIT_CONFIG_GLOBAL", git_config_path(paths));
}

/// What is configured, for the Settings page. Never carries a secret value.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize)]
pub struct AuthStatus {
    /// An Anthropic API key is stored.
    pub anthropic_key: bool,
    /// The configured YouTrack base URL, when a token is stored for it.
    pub youtrack_base_url: Option<String>,
    /// The configured Forgejo host, when a token is stored for it.
    pub forgejo_host: Option<String>,
    /// The configured GitHub host, when a token is stored for it.
    pub github_host: Option<String>,
    /// The git commit author name actually in effect: the configured value, or
    /// the `"claude-run"` default when unset. Always present, since a git
    /// identity is always materialized.
    pub git_author_name: String,
    /// The git commit author email actually in effect. See
    /// [`AuthStatus::git_author_name`].
    pub git_author_email: String,
}

/// The XDG data dir `fj` reads its `keys.json` from. Callers pass this in; it is
/// deliberately NOT a `dirs::data_dir()` call inside [`materialize`], because a
/// test that reached for the real one overwrote the developer's own
/// `~/.local/share/forgejo-cli/keys.json` and destroyed two live tokens. Nothing
/// in this module resolves a home directory on its own.
// SPEC-7.3.1 through SPEC-7.3.4: the XDG data dir `fj` reads, passed in rather than resolved by
// `materialize` itself; see the module-level doc and the no-write-path test
// below for why.
pub fn default_fj_data_home() -> PathBuf {
    dirs::data_dir().unwrap_or_else(|| PathBuf::from("."))
}

/// Materialize whatever `config.auth` names into the credential files the CLIs
/// read, and return the Anthropic key for the `claude` invoker.
///
/// A configured credential whose secret cannot be resolved is a `warn` naming
/// the secret, and that one credential is skipped: a broken YouTrack token must
/// not stop the Forgejo login from being written, and neither is worth refusing
/// to start over.
// SPEC-7.3.1 through SPEC-7.3.4: each of the four logins materializes independently; a broken one
// warns and is skipped rather than aborting the rest. The git identity (below)
// is the one credential always written, defaulted when unset.
pub async fn materialize(
    pool: &DbPool,
    paths: &Paths,
    cfg: &AuthConfig,
    fj_data_home: &Path,
    gh_binary: &str,
) -> Result<(AuthStatus, Option<String>)> {
    let mut status = AuthStatus::default();
    let mut api_key = None;

    // Git identity is written unconditionally, defaulted rather
    // than gated on "something else is configured", so a fresh deployment
    // with nothing set in Settings -> Auth still produces a working commit
    // identity with no exec step.
    let git_author_name = cfg
        .git_author_name
        .clone()
        .unwrap_or_else(|| DEFAULT_GIT_AUTHOR_NAME.to_string());
    let git_author_email = cfg
        .git_author_email
        .clone()
        .unwrap_or_else(|| DEFAULT_GIT_AUTHOR_EMAIL.to_string());
    write_git_config(
        &git_config_path(paths),
        &git_author_name,
        &git_author_email,
        cfg.forgejo_host.as_deref(),
    )?;
    status.git_author_name = git_author_name;
    status.git_author_email = git_author_email;

    // Nothing configured: leave every other file alone (an operator may have
    // logged the CLIs in by hand inside the container, and overwriting that
    // would be rude).
    if cfg.anthropic_key_ref.is_none()
        && cfg.youtrack_token_ref.is_none()
        && cfg.forgejo_token_ref.is_none()
        && cfg.github_token_ref.is_none()
    {
        return Ok((status, None));
    }

    let key = SecretsKey::load()?;

    if let Some(name) = &cfg.anthropic_key_ref {
        match resolve_secret(pool, &key, name).await {
            Ok(v) if !v.is_empty() => {
                api_key = Some(v);
                status.anthropic_key = true;
            }
            Ok(_) => tracing::warn!(secret = name, "stored Anthropic API key is empty; ignoring"),
            Err(e) => tracing::warn!(secret = name, error = %e, "Anthropic API key not resolvable"),
        }
    }

    if let (Some(name), Some(url)) = (&cfg.youtrack_token_ref, &cfg.youtrack_base_url) {
        match resolve_secret(pool, &key, name).await {
            Ok(token) if !token.is_empty() => {
                write_yt_config(&yt_config_path(paths), url, &token)?;
                status.youtrack_base_url = Some(url.clone());
            }
            Ok(_) => tracing::warn!(secret = name, "stored YouTrack token is empty; ignoring"),
            Err(e) => tracing::warn!(secret = name, error = %e, "YouTrack token not resolvable"),
        }
    }

    if let (Some(name), Some(host)) = (&cfg.forgejo_token_ref, &cfg.forgejo_host) {
        match resolve_secret(pool, &key, name).await {
            Ok(token) if !token.is_empty() => {
                crate::secrets::write_fj_keys(fj_data_home, host, &token)?;
                status.forgejo_host = Some(host.clone());
            }
            Ok(_) => tracing::warn!(secret = name, "stored Forgejo token is empty; ignoring"),
            Err(e) => tracing::warn!(secret = name, error = %e, "Forgejo token not resolvable"),
        }
    }

    if let (Some(name), Some(host)) = (&cfg.github_token_ref, &cfg.github_host) {
        match resolve_secret(pool, &key, name).await {
            Ok(token) if !token.is_empty() => {
                match gh_login(gh_binary, &gh_config_dir(paths), host, &token) {
                    Ok(()) => status.github_host = Some(host.clone()),
                    Err(e) => tracing::warn!(host, error = %e, "gh auth login failed"),
                }
            }
            Ok(_) => tracing::warn!(secret = name, "stored GitHub token is empty; ignoring"),
            Err(e) => tracing::warn!(secret = name, error = %e, "GitHub token not resolvable"),
        }
    }

    Ok((status, api_key))
}

/// Outcome of one `claude auth status --json` probe.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LoginProbeOutcome {
    /// `{"loggedIn": true, ...}`.
    LoggedIn,
    /// `{"loggedIn": false, ...}`.
    LoggedOut,
    /// The probe could not spawn, timed out, or printed something that did not
    /// parse as the expected JSON shape. Neither logged in nor logged out: the
    /// caller must change nothing on this outcome rather than guess.
    Indeterminate(String),
}

/// Run `claude auth status --json` under the agent's own config dir (and its
/// `ANTHROPIC_API_KEY`, when one is stored), with a 30s wall-clock timeout via
/// the same coreutils `timeout(1)` wrapper [`crate::claude::ClaudeInvoker`]
/// uses. Blocking (a real subprocess spawn and wait): callers run this off the
/// tokio worker (`crate::blocking::in_place` or `spawn_blocking`).
// SPEC-7.4.1: loggedIn true/false are decisive; everything else is
// Indeterminate and must never be collapsed into either.
pub fn probe_claude_login(
    claude_binary: &str,
    config_dir: &Path,
    api_key: Option<&str>,
) -> LoginProbeOutcome {
    let mut cmd = std::process::Command::new("timeout");
    cmd.arg("30s")
        .arg(claude_binary)
        .arg("auth")
        .arg("status")
        .arg("--json")
        .env("CLAUDE_CONFIG_DIR", config_dir)
        .stdin(std::process::Stdio::null());
    if let Some(key) = api_key {
        cmd.env("ANTHROPIC_API_KEY", key);
    }
    let out = match cmd.output() {
        Ok(out) => out,
        Err(e) => return LoginProbeOutcome::Indeterminate(format!("spawn failed: {e}")),
    };
    let stdout = String::from_utf8_lossy(&out.stdout);
    match serde_json::from_str::<serde_json::Value>(stdout.trim()) {
        Ok(v) => match v.get("loggedIn").and_then(|b| b.as_bool()) {
            Some(true) => LoginProbeOutcome::LoggedIn,
            Some(false) => LoginProbeOutcome::LoggedOut,
            None => LoginProbeOutcome::Indeterminate(format!("no `loggedIn` field in: {stdout}")),
        },
        Err(e) => LoginProbeOutcome::Indeterminate(format!("unparseable output ({e}): {stdout}")),
    }
}

/// SPEC-7.4.2: one sibling of `.credentials.json` named `.credentials.json.tmp.*`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TmpSibling {
    pub path: PathBuf,
    pub modified: Option<DateTime<Utc>>,
    pub size: u64,
}

/// SPEC-7.4.2: what `.credentials.json` in the agent config dir looks like. Holds only existence,
/// times, sizes and paths: never a token or any other credential field.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CredentialsFileState {
    pub path: PathBuf,
    pub exists: bool,
    pub modified: Option<DateTime<Utc>>,
    /// `claudeAiOauth.expiresAt`, a Unix time in milliseconds on disk.
    pub expires_at: Option<DateTime<Utc>>,
    pub refresh_token_expires_at: Option<DateTime<Utc>>,
    pub expires_at_is_zero: bool,
    /// A read or parse failure, or a missing `claudeAiOauth.expiresAt`; the cause, no content.
    pub problem: Option<String>,
    /// Every `.credentials.json.tmp.*` sibling newer than the live file (all of them when the
    /// live file is missing), sorted by path.
    pub newer_tmp: Vec<TmpSibling>,
}

fn utc(t: std::time::SystemTime) -> DateTime<Utc> {
    DateTime::<Utc>::from(t)
}

fn expiry_field(oauth: &serde_json::Value, key: &str) -> Option<i64> {
    oauth.get(key).and_then(serde_json::Value::as_i64)
}

/// SPEC-7.4.2 and SPEC-7.5.5: read `.credentials.json` and its tmp siblings in `dir`. Read-only:
/// never renames, copies or deletes anything, and never keeps a field other than the two expiry
/// times.
pub fn inspect_credentials(dir: &Path) -> CredentialsFileState {
    let path = dir.join(".credentials.json");
    let mut state = CredentialsFileState {
        path: path.clone(),
        exists: false,
        modified: None,
        expires_at: None,
        refresh_token_expires_at: None,
        expires_at_is_zero: false,
        problem: None,
        newer_tmp: Vec::new(),
    };
    let mut problems: Vec<String> = Vec::new();
    let mut live_mtime = None;
    match std::fs::metadata(&path) {
        Ok(meta) => {
            state.exists = true;
            match meta.modified() {
                Ok(t) => {
                    live_mtime = Some(t);
                    state.modified = Some(utc(t));
                }
                Err(e) => problems.push(format!("reading the modification time: {e}")),
            }
            match std::fs::read_to_string(&path) {
                Ok(text) => match serde_json::from_str::<serde_json::Value>(&text) {
                    Ok(v) => match v.get("claudeAiOauth").filter(|o| o.is_object()) {
                        Some(oauth) => {
                            match expiry_field(oauth, "expiresAt") {
                                Some(ms) => {
                                    state.expires_at_is_zero = ms == 0;
                                    state.expires_at = DateTime::<Utc>::from_timestamp_millis(ms);
                                }
                                None => problems.push(
                                    "claudeAiOauth.expiresAt is missing or not a number".into(),
                                ),
                            }
                            state.refresh_token_expires_at =
                                expiry_field(oauth, "refreshTokenExpiresAt")
                                    .and_then(DateTime::<Utc>::from_timestamp_millis);
                        }
                        None => problems.push("no claudeAiOauth entry".into()),
                    },
                    // serde_json's message names a position, never the content.
                    Err(e) => problems.push(format!("not valid JSON: {e}")),
                },
                Err(e) => problems.push(format!("reading the file: {e}")),
            }
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => problems.push(format!("reading the file's metadata: {e}")),
    }
    match std::fs::read_dir(dir) {
        Ok(entries) => {
            for entry in entries {
                let entry = match entry {
                    Ok(entry) => entry,
                    Err(e) => {
                        problems.push(format!("listing the directory: {e}"));
                        continue;
                    }
                };
                if !entry
                    .file_name()
                    .to_string_lossy()
                    .starts_with(".credentials.json.tmp.")
                {
                    continue;
                }
                let meta = match entry.metadata() {
                    Ok(m) => m,
                    Err(e) => {
                        problems.push(format!("reading {}: {e}", entry.path().display()));
                        continue;
                    }
                };
                let modified = meta.modified().ok();
                let newer = match (live_mtime, modified) {
                    (Some(live), Some(tmp)) => tmp > live,
                    // No live file to compare with, or an unreadable time: report it.
                    _ => true,
                };
                if newer {
                    state.newer_tmp.push(TmpSibling {
                        path: entry.path(),
                        modified: modified.map(utc),
                        size: meta.len(),
                    });
                }
            }
            state.newer_tmp.sort_by(|a, b| a.path.cmp(&b.path));
        }
        Err(e) => problems.push(format!("listing {}: {e}", dir.display())),
    }
    if !problems.is_empty() {
        state.problem = Some(problems.join("; "));
    }
    state
}

impl CredentialsFileState {
    /// One line of observed values for a log or a card: no token, no field but the two expiries.
    pub fn describe(&self) -> String {
        let time =
            |t: &Option<DateTime<Utc>>| t.map_or_else(|| "none".to_string(), |t| t.to_rfc3339());
        let siblings = if self.newer_tmp.is_empty() {
            "none".to_string()
        } else {
            self.newer_tmp
                .iter()
                .map(|s| {
                    format!(
                        "{} (modified {}, {} bytes)",
                        s.path.display(),
                        time(&s.modified),
                        s.size
                    )
                })
                .collect::<Vec<_>>()
                .join(", ")
        };
        format!(
            "path {}, exists {}, modified {}, expiresAt {}, refreshTokenExpiresAt {}, expiresAt is zero {}, problem {}, newer tmp siblings {}",
            self.path.display(),
            self.exists,
            time(&self.modified),
            time(&self.expires_at),
            time(&self.refresh_token_expires_at),
            self.expires_at_is_zero,
            self.problem.as_deref().unwrap_or("none"),
            siblings
        )
    }

    /// SPEC-7.4.2: log the state. A file that cannot be read or parsed is an `error`; otherwise a
    /// `warn`, because the caller reports it while a login is failing.
    pub fn log(&self, why: &str) {
        if self.problem.is_some() {
            tracing::error!(why, state = %self.describe(), "Claude credentials file cannot be used");
        } else {
            tracing::warn!(why, state = %self.describe(), "Claude credentials file state");
        }
    }

    /// SPEC-7.5.5: the `expiresAt` of a usable sign-in, or what was observed instead. Usable means
    /// the file exists, parses, `expiresAt` is after `now`, and no tmp sibling is newer.
    pub fn verify_signin(&self, now: DateTime<Utc>) -> std::result::Result<DateTime<Utc>, String> {
        let reason = if !self.exists {
            "the credentials file is missing".to_string()
        } else if let Some(p) = &self.problem {
            format!("the credentials file cannot be read: {p}")
        } else if self.expires_at_is_zero {
            "the credentials file has an expiresAt of zero".to_string()
        } else {
            match self.expires_at {
                Some(t) if t > now => {
                    if self.newer_tmp.is_empty() {
                        return Ok(t);
                    }
                    "a newer .credentials.json.tmp.* file sits beside the credentials file"
                        .to_string()
                }
                Some(_) => "the credentials file's expiresAt is in the past".to_string(),
                None => "the credentials file's expiresAt is not a valid time".to_string(),
            }
        };
        Err(format!(
            "The sign-in did not leave a usable credentials file: {reason}. Observed: {}",
            self.describe()
        ))
    }
}

/// Single-quote `s` for interpolation into a POSIX shell command line.
fn shell_quote(s: &str) -> String {
    format!("'{}'", s.replace('\'', "'\\''"))
}

/// Run `gh auth login --hostname <host> --with-token --git-protocol https
/// --insecure-storage`, delivering `token` on `gh`'s stdin via an explicit
/// shell redirection from a throwaway 0600 file (rather than a pipe this
/// process writes to directly): a `timeout(1)` that backgrounds its child
/// (some test doubles do, and a real `timeout` never does) substitutes
/// `/dev/null` for a backgrounded command's own inherited stdin per POSIX,
/// which would silently hand `gh` an empty token; an explicit `<` redirection
/// written on the command itself is unaffected because it is applied fresh
/// when that command runs, regardless of what its parent's stdin was. `GH_CONFIG_DIR`
/// is set to `config_dir` so the login lands there rather than in whatever
/// config `gh` would otherwise resolve. `--insecure-storage` because the
/// container has no keyring. Blocking: callers run this off the tokio worker
/// (`crate::blocking::in_place`).
///
/// A non-zero exit is an error carrying the exit code and `gh`'s stderr, run
/// through [`crate::forge_log::redact`] with the token as a known secret so it
/// never reaches a log line or a rendered page.
// SPEC-7.3.1 through SPEC-7.3.4: the token travels on stdin via an explicit redirection, never argv
// or a bare pipe; a failure redacts the token from the reported error.
pub fn gh_login(gh_binary: &str, config_dir: &Path, host: &str, token: &str) -> Result<()> {
    std::fs::create_dir_all(config_dir)?;
    std::fs::set_permissions(config_dir, std::fs::Permissions::from_mode(0o700))?;

    let token_path = config_dir.join(format!(
        ".gh-login-token-{}",
        crate::secrets::unique_suffix()
    ));
    crate::secrets::write_0600(&token_path, token.as_bytes())?;
    let cleanup = || {
        let _ = std::fs::remove_file(&token_path);
    };

    let script = format!(
        "exec {} auth login --hostname {} --with-token --git-protocol https --insecure-storage < {}",
        shell_quote(gh_binary),
        shell_quote(host),
        shell_quote(token_path.to_string_lossy().as_ref()),
    );

    let out = std::process::Command::new("timeout")
        .arg("30s")
        .arg("sh")
        .arg("-c")
        .arg(&script)
        .env(GH_CONFIG_ENV, config_dir)
        .stdin(std::process::Stdio::null())
        .output();
    cleanup();
    let out = out.map_err(|e| {
        crate::error::Error::Other(anyhow::anyhow!("spawning {gh_binary} auth login: {e}"))
    })?;

    if out.status.success() {
        Ok(())
    } else {
        let stderr = String::from_utf8_lossy(&out.stderr);
        let redacted = crate::forge_log::redact(&stderr, &[token.to_string()]);
        Err(crate::error::Error::CliFailed {
            binary: gh_binary.to_string(),
            args: "auth login".to_string(),
            exit_code: out.status.code().unwrap_or(-1),
            stderr: redacted.trim().to_string(),
        })
    }
}

/// Write the single-file `yt` config: `url:` + `token:`, 0600, parent created.
/// Same two-line shape [`crate::secrets::JobCredentials::materialize`] writes for
/// a per-job credential, so there is one format in the tree, not two.
// SPEC-7.3.1 through SPEC-7.3.4: same two-line 0600 shape the per-job path writes (SPEC-7.2.1 through SPEC-7.2.4), so
// there is one `yt` config format in the tree.
fn write_yt_config(path: &Path, base_url: &str, token: &str) -> Result<()> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    crate::secrets::write_0600(
        path,
        format!("url: {}\ntoken: {}\n", base_url.trim(), token).as_bytes(),
    )?;
    Ok(())
}

/// Write the `[user]` git config block `GIT_CONFIG_GLOBAL` names, 0600 like
/// [`write_yt_config`]'s output. With a Forgejo host, also scope `fj auth
/// git-credential` to that host so the agent's plain `git` authenticates from
/// `keys.json`. The file never holds a token.
// SPEC-7.3.1 through SPEC-7.3.4: the Forgejo credential stanza is scoped to one host, and a host
// value that could break out of the config quoting is refused.
fn write_git_config(
    path: &Path,
    name: &str,
    email: &str,
    forgejo_host: Option<&str>,
) -> Result<()> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let mut body = format!("[user]\n\tname = {name}\n\temail = {email}\n");
    if let Some(host) = forgejo_host {
        let host = host.trim();
        // The host lands inside a quoted config subsection header: reject
        // anything that could close it or start a new line.
        if host.is_empty()
            || host
                .chars()
                .any(|c| c.is_whitespace() || c.is_control() || matches!(c, '"' | '\\' | '[' | ']'))
        {
            return Err(crate::error::Error::Other(anyhow::anyhow!(
                "forgejo_host {host:?} is not a bare host; refusing to write it into the git config"
            )));
        }
        // The empty `helper =` clears any inherited helper list for this host.
        body.push_str(&format!(
            "[credential \"https://{host}\"]\n\thelper =\n\thelper = !fj auth git-credential\n"
        ));
    }
    crate::secrets::write_0600(path, body.as_bytes())?;
    Ok(())
}

/// SPEC-4.3.63: the Anthropic API origin the key check talks to.
pub const ANTHROPIC_API_BASE_URL: &str = "https://api.anthropic.com";

/// SPEC-4.3.63: the bound on one key check.
const KEY_CHECK_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

/// SPEC-4.3.63: the three outcomes of a live key check, never collapsed into one another.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum KeyCheck {
    /// The API accepted the key.
    Accepted,
    /// The API rejected the key as invalid; carries the API's own reason.
    Rejected(String),
    /// The check could not complete (transport error, timeout, or an unexpected status);
    /// carries the cause. Says nothing about the key itself.
    Incomplete(String),
}

/// SPEC-4.3.63: check an Anthropic API key with one `GET {base_url}/v1/models`, which lists
/// models and runs none, so it spends no model tokens. The key is never logged or returned.
pub async fn check_api_key(base_url: &str, key: &str) -> KeyCheck {
    let client = match reqwest::Client::builder()
        .timeout(KEY_CHECK_TIMEOUT)
        .build()
    {
        Ok(c) => c,
        Err(e) => return KeyCheck::Incomplete(format!("building the HTTP client failed: {e}")),
    };
    let url = format!("{}/v1/models", base_url.trim_end_matches('/'));
    let response = match client
        .get(&url)
        .header("x-api-key", key)
        .header("anthropic-version", "2023-06-01")
        .send()
        .await
    {
        Ok(r) => r,
        Err(e) => return KeyCheck::Incomplete(format!("request to {url} failed: {e}")),
    };
    let status = response.status();
    if status == reqwest::StatusCode::OK {
        return KeyCheck::Accepted;
    }
    if status == reqwest::StatusCode::UNAUTHORIZED {
        // A body that cannot be read or parsed only costs the API's wording; the 401 is
        // still a rejection, so the status line stands in for the reason.
        let reason = match response.json::<serde_json::Value>().await {
            Ok(body) => body["error"]["message"]
                .as_str()
                .map(str::to_string)
                .unwrap_or_else(|| status.to_string()),
            Err(_) => status.to_string(),
        };
        return KeyCheck::Rejected(reason);
    }
    KeyCheck::Incomplete(format!("{url} answered {status}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;

    fn paths_in(dir: &Path) -> Paths {
        Paths {
            config_dir: dir.join("config"),
            data_dir: dir.join("data"),
            state_dir: dir.join("state"),
            runtime_dir: dir.join("run"),
        }
    }

    #[test]
    fn yt_config_is_written_owner_only_in_the_shape_yt_reads() {
        let tmp = tempfile::tempdir().unwrap();
        let paths = paths_in(tmp.path());
        let path = yt_config_path(&paths);

        write_yt_config(&path, "https://yt.example.com", "perm:token").unwrap();

        let body = std::fs::read_to_string(&path).unwrap();
        assert_eq!(body, "url: https://yt.example.com\ntoken: perm:token\n");
        let mode = std::fs::metadata(&path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600, "a file holding a token must be owner-only");
    }

    #[test]
    fn the_config_path_is_stable_so_the_env_can_be_exported_once() {
        let tmp = tempfile::tempdir().unwrap();
        let paths = paths_in(tmp.path());
        assert_eq!(
            yt_config_path(&paths),
            paths.config_dir.join("auth").join("youtrack.yml"),
            "the path must not depend on the credential, or a later save would \
             need a restart to be picked up"
        );
    }

    /// Every path this module writes is derived from an argument, never from
    /// `dirs::data_dir()` or `$HOME`. A test that reached for the real Forgejo
    /// data dir once overwrote the developer's own `keys.json` and destroyed two
    /// live tokens; this asserts the only home-resolving helper is the explicit
    /// one callers opt into.
    #[test]
    fn no_write_path_resolves_a_home_directory_on_its_own() {
        let src = include_str!("service_auth.rs");
        let mut in_resolver = false;
        for (n, line) in src.lines().enumerate() {
            let code = line.split("//").next().unwrap_or("");
            if code.contains("fn default_fj_data_home") {
                in_resolver = true;
            } else if in_resolver && line == "}" {
                in_resolver = false;
            }
            if code.contains("dirs::data_dir") || code.contains("dirs::home_dir") {
                assert!(
                    in_resolver,
                    "line {}: home resolution outside default_fj_data_home: {line}",
                    n + 1
                );
            }
        }
        // The one permitted resolver lives in its own function, so a caller that
        // wants the real location has to say so.
        assert!(src.contains("pub fn default_fj_data_home"));
    }

    /// `loggedIn: true` / `loggedIn: false` are the two decisive
    /// outcomes; anything else (a spawn failure, a timeout, unparseable
    /// output) is `Indeterminate` and must never be collapsed into either.
    #[test]
    fn probe_reads_logged_in_and_logged_out() {
        let dir = tempfile::tempdir().unwrap();
        let stub = dir.path().join("claude-stub.sh");
        crate::testutil::write_stub(
            &stub,
            "#!/bin/sh\nprintf '%s' '{\"loggedIn\":true,\"authMethod\":\"oauth\"}'\n",
        );
        assert_eq!(
            probe_claude_login(stub.to_str().unwrap(), dir.path(), None),
            LoginProbeOutcome::LoggedIn
        );

        crate::testutil::write_stub(&stub, "#!/bin/sh\nprintf '%s' '{\"loggedIn\":false}'\n");
        assert_eq!(
            probe_claude_login(stub.to_str().unwrap(), dir.path(), None),
            LoginProbeOutcome::LoggedOut
        );
    }

    /// A spawn failure (binary absent) is indeterminate, not logged-out.
    #[test]
    fn probe_reports_a_missing_binary_as_indeterminate() {
        let dir = tempfile::tempdir().unwrap();
        let outcome = probe_claude_login(
            dir.path().join("no-such-claude-binary").to_str().unwrap(),
            dir.path(),
            None,
        );
        assert!(
            matches!(outcome, LoginProbeOutcome::Indeterminate(_)),
            "{outcome:?}"
        );
    }

    /// Unparseable output (a crash, a non-JSON error message) is indeterminate,
    /// never guessed as either logged-in or logged-out state.
    #[test]
    fn probe_reports_unparseable_output_as_indeterminate() {
        let dir = tempfile::tempdir().unwrap();
        let stub = dir.path().join("claude-stub.sh");
        crate::testutil::write_stub(&stub, "#!/bin/sh\nprintf 'not json'\nexit 1\n");
        let outcome = probe_claude_login(stub.to_str().unwrap(), dir.path(), None);
        assert!(
            matches!(outcome, LoginProbeOutcome::Indeterminate(_)),
            "{outcome:?}"
        );
    }

    #[tokio::test]
    async fn nothing_configured_writes_nothing_but_the_defaulted_git_identity() {
        let tmp = tempfile::tempdir().unwrap();
        let paths = paths_in(tmp.path());
        let pool = crate::db::test_pool().await;

        let (status, key) = materialize(
            &pool,
            &paths,
            &AuthConfig::default(),
            &tmp.path().join("fj-data"),
            "gh",
        )
        .await
        .unwrap();
        assert_eq!(
            status,
            AuthStatus {
                git_author_name: "claude-run".to_string(),
                git_author_email: "claude-run@a8n.run".to_string(),
                ..AuthStatus::default()
            },
            "git identity is the one login that always defaults; everything \
             else stays unset with nothing configured"
        );
        assert!(key.is_none());
        assert!(
            !yt_config_path(&paths).exists(),
            "an unconfigured instance must not clobber a hand-made login"
        );
        let body = std::fs::read_to_string(git_config_path(&paths)).unwrap();
        assert_eq!(
            body,
            "[user]\n\tname = claude-run\n\temail = claude-run@a8n.run\n"
        );
    }

    /// Both fields configured are used verbatim; only one
    /// configured leaves the other defaulted; the materialized file is 0600.
    #[tokio::test]
    async fn git_identity_configured_fields_are_used_verbatim_and_unset_fields_default() {
        let tmp = tempfile::tempdir().unwrap();
        let paths = paths_in(tmp.path());
        let pool = crate::db::test_pool().await;

        let cfg = AuthConfig {
            git_author_name: Some("Ops Bot".to_string()),
            git_author_email: None,
            ..Default::default()
        };
        let (status, _key) = materialize(&pool, &paths, &cfg, &tmp.path().join("fj-data"), "gh")
            .await
            .unwrap();
        assert_eq!(status.git_author_name, "Ops Bot");
        assert_eq!(status.git_author_email, "claude-run@a8n.run");
        let body = std::fs::read_to_string(git_config_path(&paths)).unwrap();
        assert_eq!(
            body,
            "[user]\n\tname = Ops Bot\n\temail = claude-run@a8n.run\n"
        );
        let mode = std::fs::metadata(git_config_path(&paths))
            .unwrap()
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(mode, 0o600);

        let cfg = AuthConfig {
            git_author_name: Some("Ops Bot".to_string()),
            git_author_email: Some("ops@example.com".to_string()),
            ..Default::default()
        };
        let (status, _key) = materialize(&pool, &paths, &cfg, &tmp.path().join("fj-data"), "gh")
            .await
            .unwrap();
        assert_eq!(status.git_author_name, "Ops Bot");
        assert_eq!(status.git_author_email, "ops@example.com");
        let body = std::fs::read_to_string(git_config_path(&paths)).unwrap();
        assert_eq!(
            body,
            "[user]\n\tname = Ops Bot\n\temail = ops@example.com\n"
        );
    }

    fn forgejo_cfg(host: &str) -> AuthConfig {
        AuthConfig {
            forgejo_host: Some(host.to_string()),
            ..Default::default()
        }
    }

    /// With a Forgejo host the stanza follows the `[user]` block, the file stays
    /// 0600, and a host change rewrites it on the next materialize.
    #[tokio::test]
    async fn forgejo_host_writes_the_credential_stanza_and_a_new_host_rewrites_it() {
        let tmp = tempfile::tempdir().unwrap();
        let paths = paths_in(tmp.path());
        let pool = crate::db::test_pool().await;
        let fj_data = tmp.path().join("fj-data");

        materialize(
            &pool,
            &paths,
            &forgejo_cfg("forge.example.com"),
            &fj_data,
            "gh",
        )
        .await
        .unwrap();
        let body = std::fs::read_to_string(git_config_path(&paths)).unwrap();
        assert_eq!(
            body,
            "[user]\n\tname = claude-run\n\temail = claude-run@a8n.run\n\
             [credential \"https://forge.example.com\"]\n\thelper =\n\
             \thelper = !fj auth git-credential\n"
        );
        let mode = std::fs::metadata(git_config_path(&paths))
            .unwrap()
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(mode, 0o600);

        materialize(
            &pool,
            &paths,
            &forgejo_cfg("other.example.org"),
            &fj_data,
            "gh",
        )
        .await
        .unwrap();
        let body = std::fs::read_to_string(git_config_path(&paths)).unwrap();
        assert!(body.contains("[credential \"https://other.example.org\"]"));
        assert!(!body.contains("forge.example.com"));
    }

    /// A host that could close the quoted subsection header or start a new
    /// config line fails loudly instead of landing in the file.
    #[test]
    fn write_git_config_rejects_a_host_that_is_not_bare() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("git").join("config");
        for bad in [
            "",
            "a\"]\n[core]\n\tpager = x",
            "host name",
            "host]",
            "back\\slash",
        ] {
            let err = write_git_config(&path, "n", "e", Some(bad)).unwrap_err();
            assert!(
                err.to_string().contains("not a bare host"),
                "{bad:?}: {err}"
            );
            assert!(!path.exists(), "{bad:?} must not leave a partial file");
        }
    }

    /// Real `git credential fill` through the written config: the stub `fj`
    /// answers for the configured host, and git never asks it about another.
    #[test]
    fn git_credential_fill_uses_the_fj_helper_for_the_configured_host_only() {
        use std::io::Write;
        use std::process::{Command, Stdio};

        // Reads the process-wide `PATH` below to build the child's env; held
        // for the whole body per `testutil::path_env_lock`'s contract so no
        // other test's concurrent `PATH` mutation can hand this test a torn
        // or wrong value.
        let _path_guard = crate::testutil::path_env_lock();

        let tmp = tempfile::tempdir().unwrap();
        let bin = tmp.path().join("bin");
        std::fs::create_dir_all(&bin).unwrap();
        crate::testutil::write_stub(
            &bin.join("fj"),
            "#!/bin/sh\n\
             [ \"$1 $2 $3\" = \"auth git-credential get\" ] || exit 2\n\
             cat >/dev/null\n\
             printf 'username=fixture-user\\npassword=fixture-pass\\n'\n",
        );
        let cfg = tmp.path().join("git-config");
        write_git_config(&cfg, "n", "e", Some("forge.example.com")).unwrap();
        let path = format!(
            "{}:{}",
            bin.display(),
            std::env::var("PATH").unwrap_or_default()
        );

        let fill = |host: &str| {
            let mut cmd = Command::new("git");
            cmd.args(["credential", "fill"])
                .env("PATH", &path)
                .env("GIT_CONFIG_GLOBAL", &cfg)
                .env("GIT_CONFIG_NOSYSTEM", "1")
                .env("XDG_CONFIG_HOME", tmp.path().join("xdg"))
                .env("HOME", tmp.path().join("home"))
                .env("GIT_TERMINAL_PROMPT", "0");
            crate::testutil::clear_ambient_git_env(&mut cmd);
            let mut child = cmd
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .spawn()
                .unwrap();
            child
                .stdin
                .take()
                .unwrap()
                .write_all(format!("protocol=https\nhost={host}\n\n").as_bytes())
                .unwrap();
            child.wait_with_output().unwrap()
        };

        let hit = fill("forge.example.com");
        let out = String::from_utf8_lossy(&hit.stdout);
        assert!(
            hit.status.success(),
            "stderr: {}",
            String::from_utf8_lossy(&hit.stderr)
        );
        assert!(out.contains("username=fixture-user"), "{out}");
        assert!(out.contains("password=fixture-pass"), "{out}");

        let miss = fill("elsewhere.example.net");
        assert!(
            !miss.status.success(),
            "a host outside the stanza must get no credential: {}",
            String::from_utf8_lossy(&miss.stdout)
        );
        assert!(!String::from_utf8_lossy(&miss.stdout).contains("fixture-pass"));
    }

    /// `gh_login` passes the documented flag set, points `GH_CONFIG_DIR`
    /// at the given dir, and delivers the token on stdin rather than as an argv
    /// value (which would leak it into `ps`).
    #[test]
    fn gh_login_passes_flags_env_and_stdin_to_the_stub() {
        let dir = tempfile::tempdir().unwrap();
        let stub = dir.path().join("gh-stub.sh");
        let record = dir.path().join("record.txt");
        crate::testutil::write_stub(
            &stub,
            &format!(
                "#!/bin/sh\n{{ printf 'args: %s\\n' \"$*\"; printf 'GH_CONFIG_DIR: %s\\n' \"$GH_CONFIG_DIR\"; printf 'stdin: '; cat; printf '\\n'; }} > \"{}\"\n",
                record.display()
            ),
        );
        let config_dir = dir.path().join("gh-config");

        gh_login(
            stub.to_str().unwrap(),
            &config_dir,
            "github.com",
            "ghp_secret",
        )
        .unwrap();

        let body = std::fs::read_to_string(&record).unwrap();
        assert!(
            body.contains("args: auth login --hostname github.com --with-token --git-protocol https --insecure-storage"),
            "{body}"
        );
        assert!(
            body.contains(&format!("GH_CONFIG_DIR: {}", config_dir.display())),
            "{body}"
        );
        assert!(body.contains("stdin: ghp_secret"), "{body}");
    }

    /// A failing `gh` names the exit code and its stderr, with the token
    /// redacted so it never lands in a log line or a rendered page.
    #[test]
    fn gh_login_failure_carries_exit_code_and_redacts_the_token() {
        let dir = tempfile::tempdir().unwrap();
        let stub = dir.path().join("gh-stub.sh");
        crate::testutil::write_stub(
            &stub,
            "#!/bin/sh\ncat >/dev/null\necho 'error: bad credentials for ghp_secret' >&2\nexit 1\n",
        );
        let config_dir = dir.path().join("gh-config");

        let err = gh_login(
            stub.to_str().unwrap(),
            &config_dir,
            "github.com",
            "ghp_secret",
        )
        .unwrap_err()
        .to_string();
        assert!(err.contains("exit 1"), "{err}");
        assert!(!err.contains("ghp_secret"), "{err}");
        assert!(err.contains("[REDACTED]"), "{err}");
    }

    /// A configured GitHub credential calls `gh_login` and reports the host in
    /// `AuthStatus`; nothing configured still writes nothing (the existing
    /// `nothing_configured_writes_nothing` case above).
    #[tokio::test]
    async fn materialize_with_github_credential_calls_gh_login() {
        use age::secrecy::ExposeSecret;

        let _env = crate::secrets::key_file_env_lock().await;
        let tmp = tempfile::tempdir().unwrap();
        let key_path = tmp.path().join("key.txt");
        let identity = age::x25519::Identity::generate();
        std::fs::write(&key_path, identity.to_string().expose_secret()).unwrap();
        std::env::set_var(crate::secrets::KEY_FILE_ENV, &key_path);

        let paths = paths_in(tmp.path());
        let pool = crate::db::test_pool().await;
        let key = SecretsKey::load().unwrap();
        let ciphertext = key.encrypt("ghp_secret").unwrap();
        crate::state::secret_create(&pool, "auth-github-token", &ciphertext)
            .await
            .unwrap();

        let stub = tmp.path().join("gh-stub.sh");
        crate::testutil::write_stub(&stub, "#!/bin/sh\ncat >/dev/null\nexit 0\n");

        let cfg = AuthConfig {
            github_host: Some("github.com".to_string()),
            github_token_ref: Some("auth-github-token".to_string()),
            ..Default::default()
        };

        let (status, _key) = materialize(
            &pool,
            &paths,
            &cfg,
            &tmp.path().join("fj-data"),
            stub.to_str().unwrap(),
        )
        .await
        .unwrap();
        assert_eq!(status.github_host.as_deref(), Some("github.com"));

        std::env::remove_var(crate::secrets::KEY_FILE_ENV);
    }

    /// A one-route stub of the Anthropic models endpoint that answers `status` with `body`
    /// and records the headers and path it saw.
    async fn models_stub(
        status: axum::http::StatusCode,
        body: &'static str,
    ) -> (String, Arc<std::sync::Mutex<Vec<(String, String, String)>>>) {
        let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
        let seen_in = Arc::clone(&seen);
        let app = axum::Router::new().route(
            "/v1/models",
            axum::routing::get(move |headers: axum::http::HeaderMap| {
                let seen = Arc::clone(&seen_in);
                async move {
                    let header = |n: &str| {
                        headers
                            .get(n)
                            .and_then(|v| v.to_str().ok())
                            .unwrap_or("")
                            .to_string()
                    };
                    seen.lock().unwrap().push((
                        "/v1/models".to_string(),
                        header("x-api-key"),
                        header("anthropic-version"),
                    ));
                    (status, body)
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        (addr, seen)
    }

    /// SPEC-4.3.63: a 200 is accepted, and the check sends the key and API version to the
    /// models route and nothing else.
    #[tokio::test]
    async fn check_api_key_accepts_a_200() {
        let (base, seen) = models_stub(axum::http::StatusCode::OK, "{}").await;
        assert_eq!(
            check_api_key(&base, "sk-ant-good").await,
            KeyCheck::Accepted
        );
        assert_eq!(
            *seen.lock().unwrap(),
            vec![(
                "/v1/models".to_string(),
                "sk-ant-good".to_string(),
                "2023-06-01".to_string()
            )]
        );
    }

    /// SPEC-4.3.63: a 401 is a rejection carrying the API's own message.
    #[tokio::test]
    async fn check_api_key_rejects_a_401_with_the_api_message() {
        let (base, _) = models_stub(
            axum::http::StatusCode::UNAUTHORIZED,
            r#"{"type":"error","error":{"type":"authentication_error","message":"invalid x-api-key"}}"#,
        )
        .await;
        assert_eq!(
            check_api_key(&base, "sk-ant-bad").await,
            KeyCheck::Rejected("invalid x-api-key".to_string())
        );
    }

    /// SPEC-4.3.63: a 401 whose body is not the API's JSON is still a rejection.
    #[tokio::test]
    async fn check_api_key_rejects_a_401_with_an_unparseable_body() {
        let (base, _) = models_stub(axum::http::StatusCode::UNAUTHORIZED, "nope").await;
        match check_api_key(&base, "k").await {
            KeyCheck::Rejected(reason) => assert!(reason.contains("401"), "{reason}"),
            other => panic!("expected a rejection, got {other:?}"),
        }
    }

    /// SPEC-4.3.63: any other status is "could not check", never a rejection.
    #[tokio::test]
    async fn check_api_key_reports_a_500_as_incomplete() {
        let (base, _) = models_stub(axum::http::StatusCode::INTERNAL_SERVER_ERROR, "boom").await;
        match check_api_key(&base, "k").await {
            KeyCheck::Incomplete(cause) => assert!(cause.contains("500"), "{cause}"),
            other => panic!("expected incomplete, got {other:?}"),
        }
    }

    /// SPEC-4.3.63: a refused connection is "could not check", naming the URL.
    #[tokio::test]
    async fn check_api_key_reports_a_refused_connection_as_incomplete() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        drop(listener);
        match check_api_key(&base, "k").await {
            KeyCheck::Incomplete(cause) => assert!(cause.contains(&base), "{cause}"),
            other => panic!("expected incomplete, got {other:?}"),
        }
    }

    const SECRET: &str = "sk-ant-oat01-SECRET-TOKEN-VALUE";

    fn set_mtime(p: &Path, offset_secs: i64) {
        let now = std::time::SystemTime::now();
        let d = std::time::Duration::from_secs(offset_secs.unsigned_abs());
        let t = if offset_secs < 0 { now - d } else { now + d };
        std::fs::File::options()
            .write(true)
            .open(p)
            .unwrap()
            .set_modified(t)
            .unwrap();
    }

    /// SPEC-7.4.2: the inspector reports existence, times and the zero flag, lists only tmp
    /// siblings newer than the live file, and never carries a token.
    #[test]
    fn inspect_credentials_reports_the_file_state_and_newer_siblings_only() {
        let tmp = tempfile::tempdir().unwrap();
        let missing = inspect_credentials(tmp.path());
        assert!(!missing.exists && missing.problem.is_none(), "{missing:?}");

        let live = tmp.path().join(".credentials.json");
        std::fs::write(
            &live,
            format!(
                r#"{{"claudeAiOauth":{{"accessToken":"{SECRET}","expiresAt":0,"refreshTokenExpiresAt":4102444800000}}}}"#
            ),
        )
        .unwrap();
        let old = tmp.path().join(".credentials.json.tmp.old");
        let new = tmp.path().join(".credentials.json.tmp.new");
        std::fs::write(&old, "x").unwrap();
        std::fs::write(&new, "yy").unwrap();
        set_mtime(&live, -30);
        set_mtime(&old, -60);
        set_mtime(&new, 60);

        let state = inspect_credentials(tmp.path());
        assert!(state.exists && state.problem.is_none(), "{state:?}");
        assert!(state.expires_at_is_zero);
        assert!(
            state.describe().contains("2100-01-01"),
            "{}",
            state.describe()
        );
        assert_eq!(state.newer_tmp.len(), 1, "{state:?}");
        assert_eq!(state.newer_tmp[0].path, new);
        assert_eq!(state.newer_tmp[0].size, 2);
        let text = format!("{state:?} {}", state.describe());
        assert!(!text.contains(SECRET), "{text}");
        assert!(state.verify_signin(Utc::now()).is_err());
    }

    /// SPEC-7.4.2: a file that does not parse is a `problem` naming the cause, not the content.
    #[test]
    fn inspect_credentials_names_a_parse_failure_without_the_content() {
        let tmp = tempfile::tempdir().unwrap();
        std::fs::write(tmp.path().join(".credentials.json"), format!("{{{SECRET}")).unwrap();
        let state = inspect_credentials(tmp.path());
        let problem = state.problem.clone().expect("a parse problem");
        assert!(problem.contains("not valid JSON"), "{problem}");
        assert!(!format!("{state:?} {}", state.describe()).contains(SECRET));
    }
}
