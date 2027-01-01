//! SPEC-8.2.1 through SPEC-8.2.4: CLI backend: implements [`IssueTracker`] + [`Forge`] over the host `yt` /
//! `fj` binaries, parsing their `--json` output and mapping failures to typed
//! errors. No raw REST.
//!
//! Process spawning goes through the [`CommandRunner`] seam so the backend can
//! be unit-tested with a stub that returns canned stdout / exit codes (see
//! [`testutil::StubRunner`]) instead of invoking real binaries.

use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::time::Duration;

use serde::Deserialize;
use tracing::{debug, error, info, warn};

use super::{Backend, Forge, ForgePullRequest, IssueTracker, PullRequest, VcsMapEntry, VcsRepo};
use crate::error::{Error, Result};

/// The envelope `fj pr search --json` reports as of `fj` 0.17.1
/// (`{"total_count": N, "pull_requests": [...]}`); older `fj` versions emitted
/// the bare array. `total_count` is read by nothing here; the array is.
#[derive(Deserialize)]
struct PrSearchResponse {
    pull_requests: Vec<ForgePullRequest>,
}

/// Wait before attempts 2, 3 and 4 of a retried read-only CLI call:
/// the first retry runs immediately, then 2s, then
/// 5s, for a worst-case added delay of 7s across four attempts total. Shared
/// by every binary-neutral read-retry caller (`fj` and `gh` reads alike) so
/// there is one copy of the schedule.
/// SPEC-8.4.1 through SPEC-8.4.3: read-only CLI retry schedule, shared by `fj` and `gh` reads.
pub(crate) const DEFAULT_READ_RETRY_WAITS: [Duration; 3] = [
    Duration::from_secs(0),
    Duration::from_secs(2),
    Duration::from_secs(5),
];

/// The known secrets to redact out of a retried git call's logged stderr:
/// `token_url`'s userinfo when it carries a credential, empty
/// when the call ran unauthenticated.
fn token_url_secrets(token_url: Option<&str>) -> Vec<String> {
    token_url
        .map(crate::provider::url_secrets)
        .unwrap_or_default()
}

/// The last non-empty line of `stderr`, for a retry log that names the failure
/// without repeating the CLI's full (often multi-line) error text.
fn stderr_tail(stderr: &str) -> &str {
    stderr
        .lines()
        .rev()
        .map(str::trim)
        .find(|l| !l.is_empty())
        .unwrap_or("no stderr")
}

/// SPEC-8.4.1 through SPEC-8.4.3: run a read-only CLI invocation with up to four attempts total, waiting
/// `waits[0]` / `waits[1]` / `waits[2]` before attempts 2, 3 and 4 (/// generalized beyond `fj`). A failed attempt is a runner
/// `Ok(out)` with `!out.ok`: any non-zero exit is retried on the exit code
/// alone, never by classifying `stderr`'s wording (forbidden by
/// `tooling-gap-discipline`), because every read-only call routed through here
/// is idempotent and a deterministic failure (404, 401) only costs the wait
/// time. A runner `Err` (a spawn failure, `CliNotFound`) is not retried, since
/// it cannot be transient. Only the last attempt's outcome is returned; the
/// caller converts it to `Error::CliFailed` exactly as it did before this call
/// could retry. `binary` names the CLI (`fj` or `gh`) for the log line only.
pub(crate) fn run_read_retrying(
    runner: &dyn CommandRunner,
    binary: &str,
    dir: Option<&Path>,
    args: &[&str],
    envs: &[(&str, &str)],
    waits: &[Duration; 3],
) -> Result<CmdOutput> {
    let mut out = runner.run_in_env(dir, binary, args, envs)?;
    for (idx, wait) in waits.iter().enumerate() {
        if out.ok {
            return Ok(out);
        }
        let attempt = idx as u32 + 1;
        warn!(
            binary = %binary,
            args = %args.join(" "),
            attempt,
            stderr = %stderr_tail(&out.stderr),
            "read-only call failed; retrying"
        );
        if !wait.is_zero() {
            crate::blocking::in_place(|| std::thread::sleep(*wait));
        }
        out = runner.run_in_env(dir, binary, args, envs)?;
        if out.ok {
            info!(
                binary = %binary,
                args = %args.join(" "),
                attempt = attempt + 1,
                "read-only call succeeded after a retry"
            );
        }
    }
    Ok(out)
}

/// Restate a `fj pr create` failure with the repo, the host, and the
/// permission hypothesis. The bare CLI text for a repo the token cannot see is
/// `not found: The target couldn't be found.`, which names none of the three, and
/// the push having succeeded (it authenticates with the host's git credentials,
/// not the forge token) makes a permission cause look impossible. Applied on both
/// create paths (branch and AGit); `head` is the pushed branch where there is one.
fn pr_create_error(fj: &str, repo: &str, host: &str, head: Option<&str>, e: Error) -> Error {
    let head = head
        .map(|b| format!(" (head branch `{b}`)"))
        .unwrap_or_default();
    Error::Other(anyhow::anyhow!(
        "`{fj} pr create` failed for `{repo}` on {host}{head}: {e}. The forge token may lack \
         access to `{repo}`: a private repo the token cannot see answers 404 `not found` here \
         even though the push succeeded, because the push authenticates with the host's git \
         credentials, not the forge token."
    ))
}

/// Does this `fj pr create` failure mean "an open PR for this head
/// already exists"? Forgejo answers the create with 409 and the body message
/// `pull request already exists for these targets [...]`
/// (`ErrPullRequestAlreadyExists`), and `forgejo-api` renders a 409 from
/// `RepoCreatePullRequest` as `api error: <message>`, so that text is what `fj`
/// prints. Matched on the message, not on a status code the CLI never prints.
fn is_pr_already_exists(e: &Error) -> bool {
    matches!(e, Error::CliFailed { stderr, .. } if stderr.to_lowercase().contains("already exists"))
}

/// How a lookup attempt ended, for an error message that has to name
/// both causes. `None` is "the lookup ran and found no open PR".
fn lookup_outcome(e: Option<&Error>) -> String {
    match e {
        Some(e) => format!("failed ({e})"),
        None => "succeeded and found no open PR for the branch".to_string(),
    }
}

/// A `pr create` failure where the open-PR lookup had ALSO failed.
/// [`pr_create_error`] alone reads as "PR creation failed" when the run really
/// could not check whether a PR already existed, so the lookup cause is named
/// alongside it.
fn pr_create_error_with_lookup(
    fj: &str,
    repo: &str,
    host: &str,
    branch: &str,
    create_err: Error,
    lookup_err: Option<Error>,
) -> Error {
    let base = pr_create_error(fj, repo, host, Some(branch), create_err);
    match lookup_err {
        None => base,
        Some(l) => Error::Other(anyhow::anyhow!(
            "{base} The open-PR lookup for `{repo}` had also {}, so the runner could not tell \
             whether a PR already existed before creating one; both calls failed.",
            lookup_outcome(Some(&l))
        )),
    }
}

/// Derive a PR number from a forge PR URL's trailing
/// `/pulls/<n>` (Forgejo) or `/pull/<n>` (GitHub-style) segment. Used only as a
/// fallback when `fj pr create --json` omits the `number` field.
/// Match a branch-protection rule name against a branch, where the rule name
/// may be a literal branch name or a glob using `*` (any run of characters,
/// including none) and `?` (exactly one character). Used to find which rule
/// governs a PR's base branch when no rule name matches it exactly.
fn glob_match(pattern: &str, candidate: &str) -> bool {
    fn rec(pat: &[char], text: &[char]) -> bool {
        match pat.first() {
            None => text.is_empty(),
            Some('*') => rec(&pat[1..], text) || (!text.is_empty() && rec(pat, &text[1..])),
            Some('?') => !text.is_empty() && rec(&pat[1..], &text[1..]),
            Some(c) => text.first() == Some(c) && rec(&pat[1..], &text[1..]),
        }
    }
    let pat: Vec<char> = pattern.chars().collect();
    let text: Vec<char> = candidate.chars().collect();
    rec(&pat, &text)
}

fn number_from_pr_url(url: &str) -> Option<u64> {
    let rest = url
        .rsplit_once("/pulls/")
        .or_else(|| url.rsplit_once("/pull/"))?
        .1;
    let digits: String = rest.chars().take_while(|c| c.is_ascii_digit()).collect();
    digits.parse::<u64>().ok()
}

/// Derive the `owner/repo` path (the form `list_open_prs` expects)
/// from an `origin` remote URL. Handles the HTTPS clone URLs this runner uses
/// (`https://[creds@]host/owner/repo[.git]`) and the SSH form
/// (`git@host:owner/repo[.git]`): strip a trailing `.git`, take the last two
/// `/`-separated segments, and drop any scheme/host/credentials prefix left on
/// the owner segment. Returns `None` if either segment is empty.
fn repo_path_from_remote_url(url: &str) -> Option<String> {
    let url = url.trim();
    let url = url.strip_suffix(".git").unwrap_or(url);
    let mut segments = url.rsplit('/');
    let repo = segments.next()?;
    let owner_seg = segments.next()?;
    // The owner segment may still carry an SSH `host:` or userinfo `@` prefix;
    // keep only the final component after the last `:` or `@`.
    let owner = owner_seg.rsplit([':', '@']).next()?;
    if owner.is_empty() || repo.is_empty() {
        return None;
    }
    Some(format!("{owner}/{repo}"))
}

/// If `s` is EXACTLY a bare `#<KEY>-N` reference and nothing else,
/// return the key (`<KEY>-N`, no leading `#`); otherwise `None`. Callers pass an
/// already-trimmed line, so any surrounding prose leaves trailing/leading bytes
/// that make the match fail - which is precisely how a cross-link mention is
/// distinguished from the owning-reference trailer.
pub(crate) fn bare_issue_ref(s: &str) -> Option<String> {
    let rest = s.strip_prefix('#')?;
    let bytes = rest.as_bytes();
    let mut j = 0;
    // KEY: an uppercase letter then uppercase letters / digits.
    if j < bytes.len() && bytes[j].is_ascii_uppercase() {
        j += 1;
        while j < bytes.len() && (bytes[j].is_ascii_uppercase() || bytes[j].is_ascii_digit()) {
            j += 1;
        }
        // `-` then one or more digits, consuming the WHOLE string (bare id,
        // nothing after it).
        if j < bytes.len() && bytes[j] == b'-' {
            j += 1;
            let digits_start = j;
            while j < bytes.len() && bytes[j].is_ascii_digit() {
                j += 1;
            }
            if j > digits_start && j == bytes.len() {
                return Some(rest.to_string());
            }
        }
    }
    None
}

/// Does `trimmed` (already `trim_start`'d) open or close a fenced
/// code block?
fn is_fence_line(trimmed: &str) -> bool {
    trimmed.starts_with("```") || trimmed.starts_with("~~~")
}

/// An ATX heading, `#` to `######` followed by a space.
fn is_atx_heading(line: &str) -> bool {
    let t = line.trim_start();
    let hashes = t.chars().take_while(|&c| c == '#').count();
    (1..=6).contains(&hashes) && t.as_bytes().get(hashes) == Some(&b' ')
}

/// A bullet (`- `, `* `, `+ `) or ordered (`1. ` style) list item,
/// optionally indented.
fn is_list_item(line: &str) -> bool {
    let t = line.trim_start();
    if t.starts_with("- ") || t.starts_with("* ") || t.starts_with("+ ") {
        return true;
    }
    let digits = t.bytes().take_while(u8::is_ascii_digit).count();
    digits > 0 && t[digits..].starts_with(". ")
}

/// A `Co-Authored-By:` / `Signed-off-by:` / `Reviewed-by:` trailer,
/// unindented (a commit trailer never is).
pub(crate) fn is_trailer_line(line: &str) -> bool {
    line.starts_with("Co-Authored-By:")
        || line.starts_with("Signed-off-by:")
        || line.starts_with("Reviewed-by:")
}

/// Does `line` end in an intentional Markdown hard break (two or
/// more trailing spaces, or a trailing backslash)?
fn ends_with_hard_break(line: &str) -> bool {
    line.ends_with('\\') || line.len() - line.trim_end_matches(' ').len() >= 2
}

/// Is `line` a blockquote, optionally indented?
fn is_blockquote(line: &str) -> bool {
    line.trim_start().starts_with('>')
}

/// Does `line` start a new Markdown block, so it is never joined
/// onto the previous line? Covers headings, list items, blockquotes, table
/// rows, fence lines, the `Closes` line, a bare issue reference, and a commit
/// trailer.
fn starts_new_block(line: &str) -> bool {
    let trimmed = line.trim();
    is_atx_heading(line)
        || is_list_item(line)
        || is_blockquote(line)
        || line.trim_start().starts_with('|')
        || is_fence_line(line.trim_start())
        || trimmed == "Closes"
        || bare_issue_ref(trimmed).is_some()
        || is_trailer_line(line)
}

/// Once `line` has been emitted (whether it started a new block or
/// was itself a joined continuation), can a following wrapped line join onto
/// it? A list item or blockquote wraps like prose; a heading, table row,
/// `Closes` line, bare issue reference, or trailer never takes a
/// continuation, since each is a single, complete line by construction.
fn accepts_continuation(line: &str) -> bool {
    if is_atx_heading(line)
        || line.trim_start().starts_with('|')
        || line.trim() == "Closes"
        || bare_issue_ref(line.trim()).is_some()
        || is_trailer_line(line)
    {
        return false;
    }
    !ends_with_hard_break(line)
}

/// Reflow hard-wrapped prose in a PR body so Forgejo renders it at
/// full page width instead of a ragged column at the agent's commit-wrap
/// width. Line by line: a fenced code block is copied untouched (including
/// blank lines inside it); a blank line ends the current paragraph and is
/// kept as is; a line that starts a new block (see [`starts_new_block`]) is
/// never joined onto the previous line; any other non-blank line is a wrapped
/// continuation, joined onto the previous line with a single space; a line
/// ending in a hard break (two or more trailing spaces, or a backslash) is
/// never joined to by the line after it. Infallible, introduces no new error
/// path.
/// SPEC-8.7.1 through SPEC-8.7.5: rejoin a hard-wrapped PR body back to one line per paragraph.
fn unwrap_prose(body: &str) -> String {
    let mut out: Vec<String> = Vec::new();
    let mut in_fence = false;
    let mut prev_continues = false;

    for line in body.lines() {
        if in_fence {
            out.push(line.to_string());
            if is_fence_line(line.trim_start()) {
                in_fence = false;
            }
            prev_continues = false;
            continue;
        }
        if is_fence_line(line.trim_start()) {
            out.push(line.to_string());
            in_fence = true;
            prev_continues = false;
            continue;
        }
        if line.trim().is_empty() {
            out.push(line.to_string());
            prev_continues = false;
            continue;
        }
        if prev_continues && !starts_new_block(line) {
            if let Some(last) = out.last_mut() {
                last.push(' ');
                last.push_str(line.trim());
            }
        } else {
            out.push(line.to_string());
        }
        prev_continues = accepts_continuation(line);
    }

    out.join("\n")
}

/// Captured result of running an external command.
#[derive(Debug, Clone)]
pub struct CmdOutput {
    pub ok: bool,
    pub stdout: String,
    pub stderr: String,
    pub exit_code: i32,
}

/// Abstraction over spawning a process. The real impl is [`ProcessRunner`];
/// tests substitute a stub. The methods return [`Error::CliNotFound`] when
/// `binary` is absent from `PATH`, so callers can probe availability.
///
/// [`CommandRunner::run_in_env`] is the one required method (it adds
/// per-child env injection so a job's decrypted credentials reach the `yt` / `fj`
/// child only). `run` / `run_in` are thin wrappers, so existing call sites that
/// need neither a working dir nor env are unchanged.
pub trait CommandRunner: Send + Sync {
    /// Run `binary args...` in optional working dir `dir`, with `envs`
    /// (`(name, value)`) set on the child process only.
    fn run_in_env(
        &self,
        dir: Option<&Path>,
        binary: &str,
        args: &[&str],
        envs: &[(&str, &str)],
    ) -> Result<CmdOutput>;

    /// Run `binary args...` and capture its output.
    fn run(&self, binary: &str, args: &[&str]) -> Result<CmdOutput> {
        self.run_in_env(None, binary, args, &[])
    }

    /// Run `binary args...` with the working directory set to `dir` (needed for
    /// `fj pr create`, which reads the repo from `cwd`).
    fn run_in(&self, dir: &Path, binary: &str, args: &[&str]) -> Result<CmdOutput> {
        self.run_in_env(Some(dir), binary, args, &[])
    }
}

/// Real [`CommandRunner`]: shells out via [`std::process::Command`].
#[derive(Debug, Default, Clone)]
pub struct ProcessRunner;

impl ProcessRunner {
    pub fn new() -> Self {
        Self
    }

    fn exec(
        binary: &str,
        args: &[&str],
        dir: Option<&Path>,
        envs: &[(&str, &str)],
    ) -> Result<CmdOutput> {
        let mut cmd = Command::new(binary);
        cmd.args(args)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        if let Some(d) = dir {
            cmd.current_dir(d);
        }
        for (k, v) in envs {
            cmd.env(k, v);
        }
        // Every `yt` / `fj` call in the runner lands here, most of
        // them from an async job future. `yt list` has been observed taking
        // minutes under load, so the worker's core goes back to the runtime.
        let output = match crate::blocking::in_place(|| cmd.output()) {
            Ok(o) => o,
            // A missing binary surfaces as NotFound from the spawn; map it to
            // the typed CliNotFound so the factory can fall through.
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                return Err(Error::CliNotFound {
                    binary: binary.to_string(),
                });
            }
            Err(e) => return Err(Error::Io(e)),
        };
        Ok(CmdOutput {
            ok: output.status.success(),
            stdout: String::from_utf8_lossy(&output.stdout).into_owned(),
            stderr: String::from_utf8_lossy(&output.stderr).into_owned(),
            exit_code: output.status.code().unwrap_or(-1),
        })
    }
}

impl CommandRunner for ProcessRunner {
    fn run_in_env(
        &self,
        dir: Option<&Path>,
        binary: &str,
        args: &[&str],
        envs: &[(&str, &str)],
    ) -> Result<CmdOutput> {
        Self::exec(binary, args, dir, envs)
    }
}

/// SPEC-3.12.5: a bounded, one-shot pass that resolves a real merge
/// conflict found while landing the final push, in the same clone, instead
/// of the runner aborting the merge immediately. The real implementation (a
/// `claude` invocation with budget, timeout and cancellation, followed by
/// the SPEC-3.3.20 through SPEC-3.3.25 verification gate) lives in `native::youtrack`, which
/// alone owns `ClaudeInvoker`; this provider-layer trait is the seam that
/// lets [`CliBackend::merge_remote_branch`] call it without this module
/// depending on that layer. `workdir` has a conflicted merge in progress
/// (`MERGE_HEAD` present) between the local branch and `origin/<branch>`;
/// an implementation is expected to resolve every conflict and conclude the
/// merge with a commit. `Ok(())` is not trusted blindly: the caller
/// independently re-checks the merge actually concluded before proceeding.
pub trait ConflictResolver: Send + Sync {
    fn resolve(
        &self,
        workdir: &Path,
        branch: &str,
        local_sha: &str,
        remote_sha: &str,
    ) -> Result<()>;
}

/// CLI-backed provider. Holds the configurable binary names and the forge
/// credential store path, plus the [`CommandRunner`] used to invoke them.
pub struct CliBackend {
    runner: Arc<dyn CommandRunner>,
    yt: String,
    fj: String,
    /// Path to the forge CLI's key store (`forgejo-cli/keys.json`), read by
    /// [`Forge::clone_url`]. Overridable for tests and for the per-job
    /// temp credential store.
    keys_path: PathBuf,
    /// Env (`(name, value)`) injected on the `yt` child only, e.g.
    /// `YOUTRACK_CLI_CONFIG` pointing at a temp single-file config holding the
    /// decrypted token. Empty (the default) leaves the `yt` CLI on host auth.
    yt_env: Vec<(String, String)>,
    /// Env injected on the `fj` child only, e.g. an `XDG_DATA_HOME`
    /// override pointing at a temp `forgejo-cli/keys.json`. Empty by default.
    fj_env: Vec<(String, String)>,
    /// Operator-visible notices accumulated while serving the job
    /// (currently: an open-PR lookup that failed and was degraded to a create).
    /// Drained by [`Forge::take_notices`] and persisted as run events.
    notices: std::sync::Mutex<Vec<String>>,
    /// Wait schedule for a retried read-only `fj` call. Defaults to
    /// [`DEFAULT_READ_RETRY_WAITS`]; overridable so tests run with no delay.
    fj_read_retry_waits: [Duration; 3],
    /// Wait schedule for a retried git network call. Defaults to
    /// [`crate::provider::GIT_NETWORK_RETRY_WAITS`]; overridable so tests run
    /// with no delay.
    git_retry_waits: [Duration; 3],
    /// SPEC-3.12.5: the bounded conflict-resolution pass to try before
    /// [`Self::merge_remote_branch`] aborts a conflicted merge. `None` (the
    /// default) keeps that method aborting on the first conflict exactly as
    /// it always has.
    conflict_resolver: Option<Arc<dyn ConflictResolver>>,
    /// Caps the pass to one attempt per `CliBackend` instance (SPEC-3.12.5: "a second divergence ... aborts the merge as before"), since
    /// one instance lives for exactly one job attempt.
    conflict_resolve_spent: std::sync::atomic::AtomicBool,
    /// SPEC-3.3.29: how this job writes system references (key block, key line
    /// and footer in push comments). Set by the run once its privacy block is known.
    system_refs: std::sync::Mutex<crate::provider::SystemRefs>,
}

/// Shape of the forge CLI key store (`~/.local/share/forgejo-cli/keys.json`):
/// `{ "hosts": { "<host>": { "token": "..." } } }`.
#[derive(Debug, Deserialize)]
struct ForgeKeys {
    hosts: std::collections::BTreeMap<String, ForgeHostKey>,
}

#[derive(Debug, Deserialize)]
struct ForgeHostKey {
    token: String,
}

/// One enabled VCS processor as `yt project vcs --json` emits it.
#[derive(Debug, Deserialize)]
struct VcsProcessor {
    #[serde(rename = "serverUrl")]
    server_url: String,
    path: String,
}

/// `yt auth verify --json`, whose `user` object carries the
/// authenticated login. Only the login is consumed; no token is present in the
/// payload.
#[derive(Debug, Deserialize)]
struct AuthVerify {
    user: AuthUser,
}

#[derive(Debug, Deserialize)]
struct AuthUser {
    #[serde(default)]
    login: String,
}

/// `yt project show <KEY> --json`. Only the display name is read.
#[derive(Debug, Deserialize)]
struct ProjectShow {
    #[serde(default)]
    name: String,
}

/// `yt issue get-field <KEY> Estimation --json`. `raw` is `null` when the
/// field is unset; only the whole-minute count is consumed.
#[derive(Debug, Deserialize)]
struct EstimationField {
    #[serde(default)]
    raw: Option<EstimationRaw>,
}

#[derive(Debug, Deserialize)]
struct EstimationRaw {
    minutes: i64,
}

/// One entry of `yt issue history <KEY> --json --category
/// CustomFieldCategory`: a single custom-field change with its millisecond
/// epoch `timestamp`, the changed field's name, and the value(s) it was set
/// to. `added` is left as raw JSON because its shape depends on the field
/// type: an enum field (like `AI Agent`) carries an array of
/// `{"name": ..., ...}` objects, a numeric field a bare number. Only the
/// enum shape is consumed by [`CliBackend::field_changed_at`].
#[derive(Debug, Deserialize)]
struct HistoryEntry {
    timestamp: i64,
    field: HistoryField,
    #[serde(default)]
    added: serde_json::Value,
}

#[derive(Debug, Deserialize)]
struct HistoryField {
    name: String,
}

/// `true` iff `added` (a `HistoryEntry::added` value) names `value`: an
/// array of enum-bundle objects containing one whose `name` matches.
fn history_added_names(added: &serde_json::Value, value: &str) -> bool {
    added.as_array().is_some_and(|items| {
        items
            .iter()
            .any(|i| i.get("name").and_then(|n| n.as_str()) == Some(value))
    })
}

/// One project as `yt project list --json` emits it. Only the short name and the
/// archived flag are consumed; unknown fields are ignored.
#[derive(Debug, Deserialize)]
struct ProjectListEntry {
    #[serde(rename = "shortName")]
    short_name: String,
    #[serde(default)]
    archived: bool,
}

/// The `links` array of `yt issue inspect --json`. Only the
/// links are deserialized; the surrounding `issue` / `comments` / etc. objects
/// are ignored.
#[derive(Debug, Deserialize)]
struct InspectLinks {
    #[serde(default)]
    links: Vec<RawLink>,
}

/// The `issue` + `comments` of `yt issue inspect --json`. Only the
/// description and each comment's text are consumed; `links` and the rest are
/// ignored here (parsed separately by [`InspectLinks`]).
#[derive(Debug, Deserialize)]
struct InspectBody {
    #[serde(default)]
    issue: InspectIssue,
    #[serde(default)]
    comments: Vec<InspectComment>,
}

/// The `issue` object of the inspect JSON. Only the description is read.
#[derive(Debug, Default, Deserialize)]
struct InspectIssue {
    #[serde(default)]
    description: String,
}

/// One `comments[]` entry. Forgejo/YouTrack name the body `text`; a couple of
/// fallbacks keep the parse tolerant across `yt` versions.
#[derive(Debug, Deserialize)]
struct InspectComment {
    #[serde(default, alias = "content", alias = "body")]
    text: String,
}

/// One `links[]` entry: the resolved `direction` / `verb` plus the linked
/// issues that entry connects to.
#[derive(Debug, Deserialize)]
struct RawLink {
    #[serde(default)]
    direction: String,
    #[serde(default)]
    verb: String,
    #[serde(default)]
    issues: Vec<RawLinkedIssue>,
}

/// One linked issue inside a `links[]` entry. `resolved` is the nullable epoch-ms
/// resolution timestamp; it is omitted entirely for an unresolved issue, so
/// `#[serde(default)]` maps both absent and null to `None` (an unmet dependency).
#[derive(Debug, Deserialize)]
struct RawLinkedIssue {
    #[serde(rename = "idReadable")]
    id_readable: String,
    #[serde(default)]
    resolved: Option<i64>,
}

/// True only for [`CliBackend::resolve_feature_branch`]'s deliberate "no
/// branch has commits ahead of base" finding: the one case [`CliBackend::
/// final_push`] treats as legitimately nothing to push. Any other error
/// (a failed git command, or the "multiple candidates" ambiguity) is a real
/// failure and must propagate instead of reading the same as a clean no-op.
fn is_no_commits_ahead(e: &Error) -> bool {
    matches!(e, Error::Other(_))
        && e.to_string()
            .starts_with("no feature branch with commits ahead of")
}

impl CliBackend {
    /// Backend with default binary names (`yt`, `fj`) and the default forge key
    /// store under the user's data dir.
    pub fn new(runner: Arc<dyn CommandRunner>) -> Self {
        #[cfg(not(test))]
        let keys_path = dirs::data_dir()
            .unwrap_or_else(|| {
                warn!("could not resolve the platform data dir; falling back to `.`");
                PathBuf::from(".")
            })
            .join("forgejo-cli")
            .join("keys.json");
        // Tests never read the host's real key store; one that did cloned a live repo.
        #[cfg(test)]
        let keys_path = PathBuf::from("/nonexistent/forgejo-cli/keys.json");
        Self {
            runner,
            yt: "yt".to_string(),
            fj: "fj".to_string(),
            keys_path,
            yt_env: Vec::new(),
            fj_env: Vec::new(),
            notices: std::sync::Mutex::new(Vec::new()),
            fj_read_retry_waits: DEFAULT_READ_RETRY_WAITS,
            git_retry_waits: crate::provider::GIT_NETWORK_RETRY_WAITS,
            conflict_resolver: None,
            conflict_resolve_spent: std::sync::atomic::AtomicBool::new(false),
            system_refs: std::sync::Mutex::new(crate::provider::SystemRefs::default()),
        }
    }

    /// An owned, independent copy for
    /// [`crate::provider::pr_status_on_thread`]: same runner, binaries, key
    /// store, child env and read-retry schedule, with its own empty notice
    /// buffer (a status read records none).
    fn status_probe(&self) -> Self {
        Self {
            runner: self.runner.clone(),
            yt: self.yt.clone(),
            fj: self.fj.clone(),
            keys_path: self.keys_path.clone(),
            yt_env: self.yt_env.clone(),
            fj_env: self.fj_env.clone(),
            notices: std::sync::Mutex::new(Vec::new()),
            fj_read_retry_waits: self.fj_read_retry_waits,
            git_retry_waits: self.git_retry_waits,
            // A status probe never pushes or merges, so it never spends
            // the resolver it was handed; each probe gets its own unspent
            // cap regardless.
            conflict_resolver: self.conflict_resolver.clone(),
            conflict_resolve_spent: std::sync::atomic::AtomicBool::new(false),
            system_refs: std::sync::Mutex::new(crate::provider::SystemRefs::default()),
        }
    }

    /// Override the binary names (config-driven later).
    pub fn with_binaries(mut self, yt: impl Into<String>, fj: impl Into<String>) -> Self {
        self.yt = yt.into();
        self.fj = fj.into();
        self
    }

    /// Override the forge key store path (tests).
    pub fn with_keys_path(mut self, path: impl Into<PathBuf>) -> Self {
        self.keys_path = path.into();
        self
    }

    /// Inject env on the `yt` child only (decrypted-credential
    /// `YOUTRACK_CLI_CONFIG`). Empty leaves host auth.
    pub fn with_yt_env(mut self, env: Vec<(String, String)>) -> Self {
        self.yt_env = env;
        self
    }

    /// Inject env on the `fj` child only (an `XDG_DATA_HOME` override
    /// pointing at a temp `keys.json`). Empty leaves host auth.
    pub fn with_fj_env(mut self, env: Vec<(String, String)>) -> Self {
        self.fj_env = env;
        self
    }

    /// Override the read-retry wait schedule (tests set this to all-zero so a
    /// retried read runs with no delay).
    pub fn with_fj_read_retry_waits(mut self, waits: [Duration; 3]) -> Self {
        self.fj_read_retry_waits = waits;
        self
    }

    /// Override the git network retry wait schedule (tests set
    /// this to all-zero so a retried git call runs with no delay).
    pub fn with_git_retry_waits(mut self, waits: [Duration; 3]) -> Self {
        self.git_retry_waits = waits;
        self
    }

    /// Inject the SPEC-3.12.5 bounded conflict-resolution pass (the
    /// real `native::youtrack` implementation in production, a stub in
    /// tests). Leaving this unset keeps [`Self::merge_remote_branch`]
    /// aborting a conflicted merge on first sight, exactly as before this
    /// feature existed.
    pub fn with_conflict_resolver(mut self, resolver: Arc<dyn ConflictResolver>) -> Self {
        self.conflict_resolver = Some(resolver);
        self
    }

    /// Run a read-only `fj` invocation, retried up to four attempts total.
    /// Never used for a write: a write must fail on its first and
    /// only attempt.
    fn run_fj_read(
        &self,
        dir: Option<&Path>,
        args: &[&str],
        envs: &[(&str, &str)],
    ) -> Result<CmdOutput> {
        run_read_retrying(
            self.runner.as_ref(),
            &self.fj,
            dir,
            args,
            envs,
            &self.fj_read_retry_waits,
        )
    }

    /// Borrow the `yt` child env as the `(&str, &str)` slice the runner takes.
    fn yt_envs(&self) -> Vec<(&str, &str)> {
        self.yt_env
            .iter()
            .map(|(k, v)| (k.as_str(), v.as_str()))
            .collect()
    }

    /// Borrow the `fj` child env as the `(&str, &str)` slice the runner takes.
    fn fj_envs(&self) -> Vec<(&str, &str)> {
        self.fj_env
            .iter()
            .map(|(k, v)| (k.as_str(), v.as_str()))
            .collect()
    }

    /// Parse `fj pr create --json` stdout into a [`PullRequest`]. The human
    /// `text` line carries only the PR URL (`.../pulls/<n>`) and no
    /// `#<n>` token, so the old `#`-splitting heuristic always lost the number
    /// (or split on the body's `#<KEY>-N` reference and read zero digits),
    /// which silently disabled automerge. `--json` returns the number and URL
    /// directly; consume that. Shared by the AGit and branch paths.
    fn created_pr(&self, stdout: &str) -> Result<PullRequest> {
        /// The created PR as `fj pr create --json` reports it. Field names
        /// mirror `fj pr search --json` ([`super::ForgePullRequest`]); `url` is
        /// accepted as an alias so a differing field name still binds. Unknown
        /// fields are ignored.
        #[derive(Deserialize)]
        struct Created {
            #[serde(default)]
            number: Option<u64>,
            #[serde(default, alias = "url")]
            html_url: String,
        }
        let created: Created = Self::parse_json(&self.fj, "fj pr create --json", stdout.trim())?;
        // On the normal success path the JSON carries `number`; if a future fj
        // omits it, fall back to the URL's trailing `/pulls/<n>` (or `/pull/<n>`)
        // segment rather than the discarded `#` heuristic.
        let number = created
            .number
            .or_else(|| number_from_pr_url(&created.html_url));
        Ok(PullRequest {
            number,
            url: created.html_url,
            // The caller (branch-backed create, or AGit) fills in
            // `head_branch` when it has one; AGit has none.
            head_branch: None,
            push_comment_failure: None,
            push_ended_at: None,
        })
    }

    /// Resolve the feature branch by NAME, independent of the
    /// current `HEAD`. The base (default) branch is whatever `origin/HEAD` points
    /// at (e.g. `origin/main`); the feature branch is the single LOCAL branch
    /// (other than the base) that has commits ahead of the base. This is also the
    /// defense-in-depth guardrail (proposed-approach step 6): a branch is a
    /// candidate ONLY if it has a non-empty `rev-list <base>..<branch>`, so the
    /// "no commits ahead" / no-diff case falls into the zero-candidate error
    /// below rather than delegating to `fj`'s opaque "no changes between head and
    /// base". The workdir is named in the errors so the branch stays recoverable
    /// (the failure comment in `src/native/youtrack.rs` preserves it).
    ///
    /// Called from [`Forge::create_pr`] BEFORE the strategy dispatch,
    /// so the ahead check guards AGit too. AGit discards the resolved name (`fj
    /// pr create -aA` pushes `HEAD`), it only needs the zero/multiple-candidate
    /// rejection.
    fn resolve_feature_branch(&self, workdir: &Path) -> Result<String> {
        // The base branch is whatever `origin/HEAD` points at, e.g. `origin/main`.
        let base_args = ["rev-parse", "--abbrev-ref", "origin/HEAD"];
        let out = self
            .runner
            .run_in_env(Some(workdir), "git", &base_args, &[])?;
        let base_ref = Self::checked("git", out, &base_args)?.trim().to_string();
        let base_branch = base_ref
            .strip_prefix("origin/")
            .unwrap_or(&base_ref)
            .to_string();

        // Enumerate local branches (never the remote-tracking or `HEAD` refs).
        let list_args = ["for-each-ref", "--format=%(refname:short)", "refs/heads/"];
        let out = self
            .runner
            .run_in_env(Some(workdir), "git", &list_args, &[])?;
        let listed = Self::checked("git", out, &list_args)?;

        let mut candidates: Vec<String> = Vec::new();
        for line in listed.lines() {
            let branch = line.trim();
            if branch.is_empty() || branch == base_branch {
                continue;
            }
            // Ahead of base? A non-empty `rev-list <base>..<branch>` means yes.
            let range = format!("{base_ref}..{branch}");
            let ahead_args = ["rev-list", range.as_str()];
            let out = self
                .runner
                .run_in_env(Some(workdir), "git", &ahead_args, &[])?;
            let ahead = Self::checked("git", out, &ahead_args)?;
            if !ahead.trim().is_empty() {
                candidates.push(branch.to_string());
            }
        }

        match candidates.len() {
            1 => Ok(candidates.pop().unwrap()),
            0 => Err(Error::Other(anyhow::anyhow!(
                // State the condition, not an outcome
                // the later `cleanup_or_preserve` decision can contradict: it
                // is the one that checks the workdir and decides whether
                // anything is preserved.
                "no feature branch with commits ahead of `{base_ref}`; the agent \
                 produced no branch or no commits (base `{base_branch}`). Any \
                 unpushed work in the workdir `{}` is preserved only if the \
                 cleanup check finds it there; branches already pushed remain on \
                 the remote regardless.",
                workdir.display()
            ))),
            _ => Err(Error::Other(anyhow::anyhow!(
                "multiple candidate feature branches ahead of `{base_ref}`: {}; \
                 refusing to guess which to open a PR for. Any unpushed work in \
                 the workdir `{}` is preserved only if the cleanup check finds it \
                 there; branches already pushed remain on the remote regardless.",
                candidates.join(", "),
                workdir.display()
            ))),
        }
    }

    /// Branch-backed PR creation (the default strategy). Push the working branch
    /// with the git CLI (same-name remote
    /// branch), then open the PR over the Forgejo API with `fj pr create`,
    /// deriving the title and body from the head commit exactly like AGit
    /// autofill would (the body carries the bare `#<KEY>-N` reference, so
    /// YouTrack still links the PR). The body travels via a file (fj convention
    /// for long bodies), written into the clone's git-directory scratch space
    /// rather than the workdir, so it can never be staged or
    /// committed; its removal failure is logged rather than swallowed. The head
    /// is `refs/heads/<branch>`, never `refs/pull/<N>/head`.
    ///
    /// The feature branch is resolved authoritatively by NAME, never
    /// from the ambient `HEAD`. Everything (push, title/body, `fj --head`) binds
    /// to that resolved branch, so a stray `git checkout main`, a detached
    /// `HEAD`, or an agent bug can no longer strand the work and open a silent
    /// `main`-vs-`main` PR. The push, title, and body all target the resolved
    /// branch; `fj pr create` is invoked with an explicit `--head`, mirroring the
    /// GitHub backend (`github.rs`). `branch` is resolved by the
    /// caller ([`Forge::create_pr`]) so both strategies share the ahead check.
    ///
    /// Idempotent against a pre-existing `origin/<branch>`. The
    /// feature-branch name is chosen by the agent and not deterministic per issue
    /// key; a pre-existing remote branch of the same name is legitimate, not just
    /// a collision, because the resume path for a re-queued issue clones its
    /// recorded PR branch by name and continues committing on it. Before pushing,
    /// the remote state of the branch is read (`git ls-remote`) and the remote
    /// branch is fetched (a resumed run's clone predates any commit
    /// the runner pushed onto the branch while the run was working, and without
    /// the fetch `is_ancestor` fails with exit 128 rather than resolving
    /// ancestry), then reconciled WITHOUT force: absent -> push + create; local
    /// fast-forwards or equals remote -> (fast-forward) push then find-or-create
    /// the PR; diverged (the remote gained commits, typically the runner's own
    /// "behind its base" update, while the local branch has the agent's own) ->
    /// merge `origin/<branch>` into the local branch, then push (still a fast-
    /// forward, since the merge now carries the remote tip as an ancestor) and
    /// find-or-create the PR. No `--force` / `--force-with-lease` is ever
    /// issued; a merge conflict aborts the merge and fails loudly naming both
    /// SHAs and the workdir.
    ///
    /// The error text states the retention CONDITION
    /// ("preserved only if the cleanup check finds it there"), never a flat
    /// outcome, because `cleanup_or_preserve` makes the keep-or-delete
    /// decision later, from its own check of the workdir, and can legitimately
    /// delete the directory.
    /// SPEC-8.7.1 through SPEC-8.7.5: validates the tip subject before any push or PR-create call.
    fn create_pr_branch(
        &self,
        workdir: &Path,
        host: &str,
        branch: &str,
        draft: bool,
        body: Option<&str>,
    ) -> Result<PullRequest> {
        // The subject guard runs before anything else here: a
        // tip whose subject is a template heading or a bare issue reference
        // must refuse before any push or PR-create call is made. The body
        // guard runs alongside it, but only when `body` is
        // `None`: a caller-supplied override (the timeout-salvage draft body)
        // replaces the tip's own body outright, so the tip's `%b` is never
        // read in that case (mirroring the no-override path's own rule that
        // the tip's own body, not a placeholder, becomes the PR description).
        crate::provider::validate_pr_subject(&self.tip_subject(workdir, branch)?, branch)?;
        if body.is_none() {
            crate::provider::validate_pr_body(&self.tip_body(workdir, branch)?, branch)?;
        }

        // Repo path (`owner/repo`) for the open-PR lookup, derived from the
        // workdir's `origin` remote (the form `list_open_prs` expects).
        let repo = self.origin_repo_path(workdir)?;

        // The token-bearing URL for this host/repo, resolved once up front:
        // `origin` itself carries no credential after the
        // post-clone scrub, so every network call below authenticates
        // per invocation through this instead. `None` when no credential
        // resolves; callers fall back to an unauthenticated invocation (any
        // host git credential helper still applies), matching the existing
        // `clone_url` failure behavior.
        let token_url = self.clone_url(host, &repo).ok();
        let token_url = token_url.as_deref();

        // Local tip of the resolved branch, and the remote branch's tip (if the
        // branch already exists on `origin`), read BEFORE any push.
        let local_sha = self.rev_parse(workdir, branch)?;
        let remote_sha = self.remote_branch_sha(workdir, branch, token_url)?;

        match remote_sha {
            // Absent: unchanged happy path (push `<branch>:<branch>`, create the
            // PR with `--head <branch>`).
            None => {
                self.push_branch(workdir, branch, token_url)?;
                let pushed_at = chrono::Utc::now();
                let mut pr = self.find_or_create_pr(workdir, host, &repo, branch, draft, body)?;
                pr.push_ended_at = Some(pushed_at);
                self.post_branch_push_comment(
                    workdir,
                    host,
                    &repo,
                    branch,
                    draft,
                    body.is_some(),
                    crate::push_comment::PushEvent::InitialPush,
                    None,
                    &local_sha,
                    &mut pr,
                );
                Ok(pr)
            }
            // Equal to local: nothing to push; find-or-create the PR. No push
            // comment: nothing was written to the branch (a comment is only
            // required after an actual write).
            Some(ref remote_sha) if *remote_sha == local_sha => {
                self.find_or_create_pr(workdir, host, &repo, branch, draft, body)
            }
            // Present and not equal. Fetch first so the remote
            // tip's objects exist locally: a resumed run's clone predates any
            // commit the runner pushed onto the branch while the run was
            // working, and without this `is_ancestor` fails with exit 128
            // ("not a valid commit name") rather than resolving ancestry.
            Some(remote_sha) => {
                self.fetch_branch(workdir, branch, token_url)?;
                if self.is_ancestor(workdir, &remote_sha, &local_sha)? {
                    // A fast-forward push is legal when the remote tip is an
                    // ancestor of the local tip.
                    self.push_branch(workdir, branch, token_url)?;
                    let pushed_at = chrono::Utc::now();
                    let mut pr =
                        self.find_or_create_pr(workdir, host, &repo, branch, draft, body)?;
                    pr.push_ended_at = Some(pushed_at);
                    self.post_branch_push_comment(
                        workdir,
                        host,
                        &repo,
                        branch,
                        draft,
                        body.is_some(),
                        crate::push_comment::PushEvent::ResumedRunPush,
                        Some(&remote_sha),
                        &local_sha,
                        &mut pr,
                    );
                    Ok(pr)
                } else {
                    // Diverged: the remote gained commits (typically the
                    // runner's own "branch was behind its base" update) while
                    // the local branch has the agent's own. Merge the remote
                    // in (never force) so the push below stays a fast-forward,
                    // then find-or-create the PR as usual.
                    self.merge_remote_branch(workdir, branch, &local_sha, &remote_sha)?;
                    self.push_branch(workdir, branch, token_url)?;
                    let pushed_at = chrono::Utc::now();
                    let merged_sha = self.rev_parse(workdir, branch)?;
                    let mut pr =
                        self.find_or_create_pr(workdir, host, &repo, branch, draft, body)?;
                    pr.push_ended_at = Some(pushed_at);
                    self.post_branch_push_comment(
                        workdir,
                        host,
                        &repo,
                        branch,
                        draft,
                        body.is_some(),
                        crate::push_comment::PushEvent::MergedRemoteBranchBeforePush,
                        Some(&remote_sha),
                        &merged_sha,
                        &mut pr,
                    );
                    Ok(pr)
                }
            }
        }
    }

    /// Post the push comment for a write made in
    /// [`Self::create_pr_branch`] or [`Self::create_pr_agit`]. A no-op if the
    /// PR has no number (an adopted lookup can race the actual create and
    /// return an unopened placeholder; nothing here ever happens on that
    /// path since every caller already has a number by the time it calls
    /// this). `salvage` overrides `event` to `TimeoutSalvagePush` regardless
    /// of which git leg triggered the push, since the timeout-salvage
    /// caller's intent is what the comment should name, not the git
    /// mechanics that got the branch there. This used to be keyed off
    /// `draft`, but every successful run's first PR is now a draft
    /// (pending its post-success review), not just a timeout salvage, so the
    /// caller now passes the salvage signal explicitly instead. The failure,
    /// if any, is recorded on `pr` rather than propagated: a failed comment
    /// must never fail, retry, or roll back the push it reports on.
    /// SPEC-8.8.1 through SPEC-8.8.2: the shared push-comment call every runner write to a PR
    /// branch makes.
    #[allow(clippy::too_many_arguments)]
    fn post_branch_push_comment(
        &self,
        workdir: &Path,
        host: &str,
        repo: &str,
        branch: &str,
        draft: bool,
        salvage: bool,
        event: crate::push_comment::PushEvent,
        old_sha: Option<&str>,
        new_sha: &str,
        pr: &mut PullRequest,
    ) {
        let Some(pr_number) = pr.number else {
            return;
        };
        let event = if salvage {
            crate::push_comment::PushEvent::TimeoutSalvagePush
        } else {
            event
        };
        let issue_key = match self.system_refs() {
            crate::provider::SystemRefs::Managed { issue_key, .. } => issue_key,
            crate::provider::SystemRefs::Unmanaged => self.tip_issue_key(workdir, branch),
        };
        let subjects = self.commit_subjects_since(workdir, old_sha, new_sha);
        let public_url = crate::run_footer::resolved_public_url();
        let scratch = match self.git_dir_scratch(workdir) {
            Ok(dir) => dir,
            Err(e) => {
                tracing::error!(
                    pr_number,
                    event = event.label(),
                    error = %e,
                    "resolving the push comment scratch directory failed"
                );
                pr.push_comment_failure = Some(format!(
                    "PR comment for {} failed: resolving the scratch directory failed: {e}",
                    event.label()
                ));
                return;
            }
        };
        // SPEC-3.15.7, SPEC-8.8.1 through SPEC-8.8.2: the list is rendered from stored rows.
        let progress = crate::progress_list::render_push(&issue_key, event);
        let ctx = crate::push_comment::PushCommentContext {
            event,
            issue_key: &issue_key,
            draft,
            old_sha,
            new_sha: Some(new_sha),
            subjects,
            public_url: public_url.as_deref(),
            run_id: None,
            started: None,
            progress: Some(&progress),
            system_references: self.writes_system_refs(),
        };
        pr.push_comment_failure =
            crate::push_comment::post(self, host, repo, pr_number, &scratch, &ctx);
    }

    /// SPEC-3.3.29: a snapshot of this job's system-reference mode.
    fn system_refs(&self) -> crate::provider::SystemRefs {
        self.system_refs
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    /// Whether PR comments carry the issue key and the run footer: always for
    /// an unmanaged backend, `include_system_references` for a managed one.
    fn writes_system_refs(&self) -> bool {
        match self.system_refs() {
            crate::provider::SystemRefs::Unmanaged => true,
            crate::provider::SystemRefs::Managed { write, .. } => write,
        }
    }

    /// SPEC-3.3.30 and SPEC-8.7.6: `body` with the runner-owned checklist and key blocks this job writes.
    fn with_key_block(&self, body: String, workdir: &Path) -> String {
        crate::provider::with_runner_blocks(&self.system_refs(), body, workdir)
    }

    /// The bare `#<KEY>-N` issue reference out of `rev`'s tip
    /// commit body, for a push comment's `Issue:` line. Falls back to `rev`
    /// itself (the branch name) on a tip that carries none, or on a `git log`
    /// failure, rather than failing the push comment outright: this is a
    /// best-effort label, not load-bearing for the push or PR-create it
    /// reports on.
    fn tip_issue_key(&self, workdir: &Path, rev: &str) -> String {
        let args = ["log", "-1", "--format=%B", rev];
        match self
            .runner
            .run_in_env(Some(workdir), "git", &args, &[])
            .and_then(|out| Self::checked("git", out, &args))
        {
            Ok(body) => crate::provider::bare_issue_key(&body).unwrap_or_else(|| rev.to_string()),
            Err(_) => rev.to_string(),
        }
    }

    /// Commit subjects in `old_sha..new_sha`, newest first, for a push
    /// comment's body. `old_sha` of `None` (a brand-new branch) reads from
    /// `origin/HEAD` instead, so the comment lists the branch's own commits
    /// rather than an empty range. A `git log` failure degrades to
    /// [`crate::push_comment::CommitSubjects::Unavailable`] rather than
    /// failing the push comment outright: this is a best-effort listing, not
    /// load-bearing for the push or PR-create it reports on.
    fn commit_subjects_since(
        &self,
        workdir: &Path,
        old_sha: Option<&str>,
        new_sha: &str,
    ) -> crate::push_comment::CommitSubjects {
        let bound = match old_sha {
            Some(old) => old.to_string(),
            None => {
                let args = ["rev-parse", "--abbrev-ref", "origin/HEAD"];
                match self
                    .runner
                    .run_in_env(Some(workdir), "git", &args, &[])
                    .and_then(|out| Self::checked("git", out, &args))
                {
                    Ok(base) => base.trim().to_string(),
                    Err(_) => return crate::push_comment::CommitSubjects::Unavailable,
                }
            }
        };
        let range = format!("{bound}..{new_sha}");
        let args = ["log", "--format=%s", range.as_str()];
        match self
            .runner
            .run_in_env(Some(workdir), "git", &args, &[])
            .and_then(|out| Self::checked("git", out, &args))
        {
            Ok(stdout) => crate::push_comment::CommitSubjects::Listed(
                stdout.lines().map(str::to_string).collect(),
            ),
            Err(_) => crate::push_comment::CommitSubjects::Unavailable,
        }
    }

    /// The `owner/repo` path of the workdir's `origin` remote, for
    /// the open-PR lookup (`list_open_prs`). Errors loudly if the remote URL is
    /// unparseable so the caller never silently skips the idempotency reconcile.
    fn origin_repo_path(&self, workdir: &Path) -> Result<String> {
        let url_args = ["remote", "get-url", "origin"];
        let out = self
            .runner
            .run_in_env(Some(workdir), "git", &url_args, &[])?;
        let url = Self::checked("git", out, &url_args)?;
        repo_path_from_remote_url(url.trim()).ok_or_else(|| {
            Error::Other(anyhow::anyhow!(
                "could not parse an `owner/repo` path from the origin remote URL `{}`",
                url.trim()
            ))
        })
    }

    /// The one-line subject of a revision's tip commit (`git log -1
    /// --format=%s`), read for the [`validate_pr_subject`] guard.
    fn tip_subject(&self, workdir: &Path, rev: &str) -> Result<String> {
        let args = ["log", "-1", "--format=%s", rev];
        let out = self.runner.run_in_env(Some(workdir), "git", &args, &[])?;
        Ok(Self::checked("git", out, &args)?.trim().to_string())
    }

    /// The body of a revision's tip commit (`git log -1 --format=%b`), read
    /// for the [`crate::provider::validate_pr_body`] guard.
    fn tip_body(&self, workdir: &Path, rev: &str) -> Result<String> {
        let args = ["log", "-1", "--format=%b", rev];
        let out = self.runner.run_in_env(Some(workdir), "git", &args, &[])?;
        Ok(Self::checked("git", out, &args)?.trim().to_string())
    }

    /// The commit SHA a git revision (e.g. a branch name) resolves to
    /// in the workdir.
    fn rev_parse(&self, workdir: &Path, rev: &str) -> Result<String> {
        let args = ["rev-parse", rev];
        let out = self.runner.run_in_env(Some(workdir), "git", &args, &[])?;
        Ok(Self::checked("git", out, &args)?.trim().to_string())
    }

    /// The run's scratch directory INSIDE the clone's own git
    /// directory (`git rev-parse --absolute-git-dir`, never a hard-coded
    /// `.git`, which is a FILE rather than a directory in a worktree or
    /// submodule checkout), joined with `claude-run` and created if missing.
    /// Git never tracks, stages, or commits anything under the git directory,
    /// so a scratch file written here can never reach a commit.
    fn git_dir_scratch(&self, workdir: &Path) -> Result<PathBuf> {
        let args = ["rev-parse", "--absolute-git-dir"];
        let out = self.runner.run_in_env(Some(workdir), "git", &args, &[])?;
        let git_dir = Self::checked("git", out, &args)?.trim().to_string();
        let dir = PathBuf::from(git_dir).join("claude-run");
        std::fs::create_dir_all(&dir)?;
        Ok(dir)
    }

    /// The SHA of `origin/<branch>` if the branch exists on the
    /// remote, else `None`. `git ls-remote --heads origin <branch>` prints one
    /// `"<sha>\t<ref>"` line per matching head and nothing (exit 0) when the
    /// branch is absent, so no branch existence is inferred from an exit code.
    ///
    /// Authenticated per invocation via `token_url`: `origin`
    /// itself carries no credential after the post-clone scrub, so this reads
    /// the remote through the inline credential helper rather than relying on
    /// a token baked into the remote URL. `None` runs unauthenticated (any
    /// host git credential helper still applies).
    fn remote_branch_sha(
        &self,
        workdir: &Path,
        branch: &str,
        token_url: Option<&str>,
    ) -> Result<Option<String>> {
        let args = ["ls-remote", "--heads", "origin", branch];
        let secrets = token_url_secrets(token_url);
        let out = crate::provider::retry_git_network(
            "ls-remote",
            &secrets,
            &self.git_retry_waits,
            || {
                crate::provider::run_authed_git(
                    self.runner.as_ref(),
                    Some(workdir),
                    &args,
                    token_url,
                )
            },
        )?;
        let stdout = Self::checked_redacting("git", out, &args, &secrets)?;
        Ok(stdout
            .lines()
            .next()
            .and_then(|l| l.split_whitespace().next())
            .filter(|s| !s.is_empty())
            .map(|s| s.to_string()))
    }

    /// `true` iff `ancestor` is an ancestor of `descendant` (i.e. a
    /// fast-forward from `ancestor` to `descendant` is possible).
    /// `git merge-base --is-ancestor` signals the answer via exit status (0 =
    /// yes, 1 = no), so a bare `checked` would misread the legitimate "no" as an
    /// error; the exit code is inspected directly and any OTHER code propagates.
    fn is_ancestor(&self, workdir: &Path, ancestor: &str, descendant: &str) -> Result<bool> {
        let args = ["merge-base", "--is-ancestor", ancestor, descendant];
        let out = self.runner.run_in_env(Some(workdir), "git", &args, &[])?;
        match out.exit_code {
            0 => Ok(true),
            1 => Ok(false),
            // Any other exit is a real failure (bad object, not a repo, ...).
            _ => Self::checked("git", out, &args).map(|_| unreachable!()),
        }
    }

    /// Fetch `branch` from `origin`, read-only and
    /// authenticated the same way as every other git subprocess here
    /// (`self.runner.run_in_env`). Called before `is_ancestor`
    /// touches the remote tip, so the remote's objects exist in the local
    /// clone: a resumed run's clone predates any commit the runner pushed
    /// onto the branch while the run was working, and without this fetch
    /// `git merge-base` fails with exit 128 ("not a valid commit name")
    /// rather than resolving ancestry. Authenticated per invocation via
    /// `token_url`, same as [`Self::remote_branch_sha`].
    ///
    /// The refspec names the tracking ref explicitly: the
    /// runner's workdir is a `--single-branch` shallow clone
    /// (`shallow_clone` in `src/provider/mod.rs`), whose configured refspec
    /// covers only the cloned branch, so a bare `git fetch origin <branch>`
    /// writes `FETCH_HEAD` only and creates no `refs/remotes/origin/<branch>`;
    /// [`Self::merge_remote_branch`] then fails to resolve `origin/<branch>`.
    /// No leading `+`: the ref never exists yet in a fresh workdir, so the
    /// create succeeds without forcing it, and a rejected update (which can
    /// only happen on a later call reusing the same workdir) is a real signal
    /// worth surfacing rather than overwriting.
    /// SPEC-8.5.1 through SPEC-8.5.3: a retried, per-invocation-authenticated git network call.
    fn fetch_branch(&self, workdir: &Path, branch: &str, token_url: Option<&str>) -> Result<()> {
        let refspec = format!("refs/heads/{branch}:refs/remotes/origin/{branch}");
        let args = ["fetch", "origin", refspec.as_str()];
        let secrets = token_url_secrets(token_url);
        let out =
            crate::provider::retry_git_network("fetch", &secrets, &self.git_retry_waits, || {
                crate::provider::run_authed_git(
                    self.runner.as_ref(),
                    Some(workdir),
                    &args,
                    token_url,
                )
            })?;
        Self::checked_redacting("git", out, &args, &secrets)?;
        Ok(())
    }

    /// `MERGE_HEAD` exists only while a merge is in progress, which is
    /// exactly the state that makes `git merge --abort` meaningful; checking
    /// it before running the abort is what lets
    /// [`Self::merge_remote_branch`] tell a real conflict, where aborting is
    /// correct, apart from a merge that never started (a dirty tree, an
    /// unrelated history, a rejecting hook, ...), where `git merge --abort`
    /// itself would fail with "fatal: There is no merge to abort" and bury
    /// the original cause. Same exit-code convention as `is_ancestor`: 0
    /// means present, 1 means absent, anything else is a real failure that
    /// propagates.
    fn merge_head_present(&self, workdir: &Path) -> Result<bool> {
        let args = ["rev-parse", "--verify", "--quiet", "MERGE_HEAD"];
        let out = self.runner.run_in_env(Some(workdir), "git", &args, &[])?;
        match out.exit_code {
            0 => Ok(true),
            1 => Ok(false),
            _ => Self::checked("git", out, &args).map(|_| unreachable!()),
        }
    }

    /// SPEC-3.12.5: the files `git` still lists as unmerged while a
    /// merge conflict is open, named in the `Needs Review` comment when the
    /// conflict-resolution pass does not clear them, and used to
    /// independently verify a resolver's claimed success rather than
    /// trusting its bare `Ok(())`.
    fn conflicted_paths(&self, workdir: &Path) -> Result<Vec<String>> {
        let args = ["diff", "--name-only", "--diff-filter=U"];
        let out = self.runner.run_in_env(Some(workdir), "git", &args, &[])?;
        let stdout = Self::checked("git", out, &args)?;
        Ok(stdout
            .lines()
            .map(str::trim)
            .filter(|l| !l.is_empty())
            .map(str::to_string)
            .collect())
    }

    /// Merge `origin/<branch>` into the local branch,
    /// called only once `is_ancestor` has ruled out a plain fast-forward: the
    /// remote gained commits (typically the runner's own "branch was behind
    /// its base" update) while the local branch carries the agent's own, so
    /// neither is an ancestor of the other. A clean merge leaves the local
    /// branch with the remote tip as an ancestor, so the caller's subsequent
    /// push stays a fast-forward; `--force` is never used anywhere in this
    /// path. A failed merge is only ever a conflict if `MERGE_HEAD` is
    /// present: only then is `git merge --abort` run, never
    /// otherwise, since a merge that never started leaves nothing to abort
    /// and `git merge --abort` would fail with its own unrelated error,
    /// hiding the real cause. Either way the merge's own stderr reaches the
    /// returned error, naming both SHAs and the workdir.
    fn merge_remote_branch(
        &self,
        workdir: &Path,
        branch: &str,
        local_sha: &str,
        remote_sha: &str,
    ) -> Result<()> {
        let remote_ref = format!("origin/{branch}");
        let args = ["merge", "--no-edit", remote_ref.as_str()];
        let out = self.runner.run_in_env(Some(workdir), "git", &args, &[])?;
        if out.ok {
            return Ok(());
        }
        // `git merge` prints its CONFLICT lines on stdout, not stderr.
        let merge_stderr = crate::provider::append_stdout_tail(out.stderr.trim(), &out.stdout, &[]);
        let merge_exit_code = out.exit_code;
        if !self.merge_head_present(workdir)? {
            error!(
                branch = %branch,
                local_sha = %local_sha,
                remote_sha = %remote_sha,
                workdir = %workdir.display(),
                exit_code = merge_exit_code,
                stderr = %merge_stderr,
                "merging the remote branch into the local work failed before a merge started"
            );
            return Err(Error::Other(anyhow::anyhow!(
                "remote branch `{branch}` has diverged from the local work (local {local_sha}, \
                 remote {remote_sha}) and merging origin/{branch} into it failed before a \
                 merge started (exit {merge_exit_code}, workdir `{}`): {merge_stderr}",
                workdir.display()
            )));
        }
        error!(
            branch = %branch,
            local_sha = %local_sha,
            remote_sha = %remote_sha,
            workdir = %workdir.display(),
            stderr = %merge_stderr,
            "merging the remote branch into the local work conflicted"
        );

        // SPEC-3.12.5: before aborting, give the configured resolver
        // one bounded pass per `CliBackend` instance (i.e. per attempt).
        // With no resolver configured, or the cap already spent (a second
        // divergence in this same clone), this falls straight through to
        // the abort-as-before path below, byte-identical to the pre-feature
        // behavior.
        let mut resolve_failure: Option<String> = None;
        let mut conflicting_files: Vec<String> = Vec::new();
        if let Some(resolver) = self.conflict_resolver.as_ref() {
            if !self
                .conflict_resolve_spent
                .swap(true, std::sync::atomic::Ordering::SeqCst)
            {
                let files = self.conflicted_paths(workdir)?;
                conflicting_files = files.clone();
                info!(
                    branch = %branch,
                    files = %files.join(", "),
                    "dispatching the bounded conflict-resolution pass (SPEC-3.12.5)"
                );
                let outcome = resolver
                    .resolve(workdir, branch, local_sha, remote_sha)
                    .and_then(|()| {
                        // Never trust a resolver's bare `Ok(())`: an
                        // unconcluded merge (or one it merely claims to
                        // have cleared without committing) must still be
                        // treated as a failed pass.
                        if self.merge_head_present(workdir)? {
                            return Err(Error::Other(anyhow::anyhow!(
                                "the pass reported success but never concluded the merge"
                            )));
                        }
                        let remaining = self.conflicted_paths(workdir)?;
                        if !remaining.is_empty() {
                            return Err(Error::Other(anyhow::anyhow!(
                                "the pass reported success but left unresolved paths: {}",
                                remaining.join(", ")
                            )));
                        }
                        Ok(())
                    });
                match outcome {
                    Ok(()) => {
                        info!(branch = %branch, "conflict-resolution pass resolved the conflict; proceeding with the push");
                        return Ok(());
                    }
                    Err(e) => {
                        error!(branch = %branch, error = %e, "conflict-resolution pass failed; falling back to aborting the merge");
                        resolve_failure =
                            Some(format!("{e} (conflicting files: {})", files.join(", ")));
                    }
                }
            }
        }

        // The resolver may have left the merge mid-flight (a failed pass
        // that never concluded it) or already concluded it one way or
        // another (only abort a merge that is actually still in
        // progress).
        if self.merge_head_present(workdir)? {
            let abort_args = ["merge", "--abort"];
            let abort_out = self
                .runner
                .run_in_env(Some(workdir), "git", &abort_args, &[])?;
            if !abort_out.ok {
                let abort_stderr = abort_out.stderr.trim();
                return Err(Error::Other(anyhow::anyhow!(
                    "remote branch `{branch}` has diverged from the local work (local {local_sha}, \
                     remote {remote_sha}) and merging origin/{branch} into it conflicted \
                     ({merge_stderr}); aborting that merge then also failed (exit {}, \
                     {abort_stderr}). The workdir `{}` may be left mid-merge.",
                    abort_out.exit_code,
                    workdir.display()
                )));
            }
        }
        if let Some(detail) = resolve_failure {
            return Err(Error::ConflictResolutionFailed {
                branch: branch.to_string(),
                local_sha: local_sha.to_string(),
                remote_sha: remote_sha.to_string(),
                files: conflicting_files.join(", "),
                detail,
            });
        }
        Err(Error::Other(anyhow::anyhow!(
            "remote branch `{branch}` has diverged from the local work (local {local_sha}, \
             remote {remote_sha}) and merging origin/{branch} into it conflicted ({merge_stderr}); \
             the merge was aborted. Refusing to force-push over it. Any unpushed work in the \
             workdir `{}` is preserved only if the cleanup check finds it there; branches \
             already pushed remain on the remote regardless.",
            workdir.display()
        )))
    }

    /// Push the resolved branch BY NAME (`<branch>:<branch>`), not
    /// `HEAD`, so the server branch carries the feature name regardless of the
    /// current checkout. Never forced: a rejected non-fast-forward push is a
    /// real-divergence signal the caller has already ruled out before calling.
    /// Always `--no-verify`: the runner never runs the repo's `pre-push` hook
    /// on any push of an agent's feature branch, since the SPEC-3.3.20 through SPEC-3.3.25
    /// verification gate is the only post-agent full-suite run.
    /// SPEC-8.5.1 through SPEC-8.5.3: a retried, per-invocation-authenticated git network call.
    fn push_branch(&self, workdir: &Path, branch: &str, token_url: Option<&str>) -> Result<()> {
        let refspec = format!("{branch}:{branch}");
        let push_args = [
            "push",
            "--no-verify",
            "--set-upstream",
            "origin",
            refspec.as_str(),
        ];
        let secrets = token_url_secrets(token_url);
        let out =
            crate::provider::retry_git_network("push", &secrets, &self.git_retry_waits, || {
                crate::provider::run_authed_git(
                    self.runner.as_ref(),
                    Some(workdir),
                    &push_args,
                    token_url,
                )
            })?;
        Self::checked_redacting("git", out, &push_args, &secrets)?;
        Ok(())
    }

    /// An already-open PR whose head branch is `branch`, matched by
    /// `head_ref` against `list_open_prs` (`fj pr search --repo <repo> --state
    /// open --json`). Returns the first match (a repo has at most one open PR per
    /// head branch) as an adoptable [`PullRequest`], else `None`.
    fn find_open_pr(&self, host: &str, repo: &str, branch: &str) -> Result<Option<PullRequest>> {
        let prs = self.list_open_prs(host, repo)?;
        Ok(prs
            .into_iter()
            .find(|p| p.head_ref == branch)
            .map(|p| PullRequest {
                number: Some(p.number),
                url: p.html_url,
                head_branch: Some(branch.to_string()),
                push_comment_failure: None,
                push_ended_at: None,
            }))
    }

    /// Adopt an already-open PR for `branch` if one exists, else
    /// create it. The title/body derivation from the branch tip and the
    /// `fj pr create` call run ONLY on the create path, so adopting an existing
    /// PR issues no `pr create`.
    ///
    /// A FAILED lookup is not fatal here. The lookup is an
    /// optimization (`fj pr search` is an issue-category call, `pr create` a
    /// repository-category one, so they fail independently), and the create
    /// below is what delivers the work; a failure degrades to "unknown, assume
    /// none" with a warn plus an operator-visible notice. The degraded path can
    /// race a PR that already exists, so a create rejected as already-existing
    /// retries the lookup exactly once and adopts what it finds.
    /// SPEC-8.10.1 through SPEC-8.10.2: adopt an open PR when the lookup resolves one, degrade to
    /// create on a failed lookup, and retry the lookup once on "already exists".
    fn find_or_create_pr(
        &self,
        workdir: &Path,
        host: &str,
        repo: &str,
        branch: &str,
        draft: bool,
        body: Option<&str>,
    ) -> Result<PullRequest> {
        let lookup_err = match self.find_open_pr(host, repo, branch) {
            Ok(Some(pr)) => return Ok(pr),
            Ok(None) => None,
            Err(e) => {
                self.note_degraded_lookup(host, repo, branch, &e);
                Some(e)
            }
        };

        // Title/body derive from the feature branch tip, not `HEAD`. A draft
        // open (timeout salvage) is forced to carry fj's `WIP: `
        // title-prefix convention regardless of the tip commit's own subject,
        // so the draft status holds even when the tip is a pre-existing agent
        // commit rather than the salvage's own `WIP: ...` commit.
        let mut title = self.tip_subject(workdir, branch)?;
        if draft && !title.starts_with("WIP: ") {
            title = format!("WIP: {title}");
        }

        // A caller-supplied body (the timeout-salvage draft body)
        // overrides the tip commit's own body, which for a killed run is
        // often only the bare `#<KEY>` line.
        let body = match body {
            Some(b) => b.to_string(),
            None => {
                let body_args = ["log", "-1", "--format=%b", branch];
                let out = self
                    .runner
                    .run_in_env(Some(workdir), "git", &body_args, &[])?;
                self.with_key_block(
                    unwrap_prose(Self::checked("git", out, &body_args)?.trim()),
                    workdir,
                )
            }
        };

        const BODY_FILE: &str = ".claude-run-pr-body.md";
        // Written into the clone's git-directory scratch space,
        // never its work tree, so it can never be staged or committed; an
        // absolute path is passed to `--body-file` since it no longer sits
        // under `workdir`, the `fj` child's own cwd.
        let scratch = self.git_dir_scratch(workdir)?;
        let body_path = scratch.join(BODY_FILE);
        std::fs::write(&body_path, &body)?;
        let body_path_arg = body_path.to_string_lossy().to_string();
        let create_args = [
            "--host",
            host,
            "pr",
            "create",
            title.as_str(),
            "--body-file",
            body_path_arg.as_str(),
            "--head",
            branch,
            "--json",
        ];
        let res = self
            .runner
            .run_in_env(Some(workdir), &self.fj, &create_args, &self.fj_envs())
            .and_then(|out| Self::checked(&self.fj, out, &create_args));
        if let Err(e) = std::fs::remove_file(&body_path) {
            if e.kind() != std::io::ErrorKind::NotFound {
                tracing::error!(
                    path = %body_path.display(),
                    error = %e,
                    "removing the PR body file failed"
                );
            }
        }
        // The branch-backed create just pushed this exact server
        // branch (`self.push_branch` / the fast-forward arm above), so it is
        // always the resulting PR's head, whatever `fj pr create --json` itself
        // reports.
        let stdout = match res {
            Ok(stdout) => stdout,
            // The forge says a PR for this head already exists (a
            // concurrent run, or one the degraded lookup could not see). Retry
            // the lookup exactly once and adopt what it returns.
            Err(e) if is_pr_already_exists(&e) => {
                let retry = self.find_open_pr(host, repo, branch);
                let retry_err = match retry {
                    Ok(Some(pr)) => return Ok(pr),
                    Ok(None) => None,
                    Err(re) => Some(re),
                };
                return Err(Error::Other(anyhow::anyhow!(
                    "`{} pr create` for `{repo}` on {host} (head branch `{branch}`) reports that \
                     a pull request for that head already exists ({e}), but the open-PR lookup \
                     cannot return it, so there is nothing to adopt: the first lookup {}, the \
                     retry {}. The branch is already pushed; fix the lookup (a token missing \
                     `read:issue` 403s `fj pr search` while `pr create` still works) and re-run.",
                    self.fj,
                    lookup_outcome(lookup_err.as_ref()),
                    lookup_outcome(retry_err.as_ref()),
                )));
            }
            Err(e) => {
                return Err(pr_create_error_with_lookup(
                    &self.fj, repo, host, branch, e, lookup_err,
                ));
            }
        };
        self.created_pr(&stdout).map(|mut pr| {
            pr.head_branch = Some(branch.to_string());
            pr
        })
    }

    /// Record a lookup failure that was degraded to a create, in the
    /// daemon journal and as a notice the run surfaces on the action page.
    fn note_degraded_lookup(&self, host: &str, repo: &str, branch: &str, e: &Error) {
        warn!(
            repo = %repo,
            branch = %branch,
            error = %e,
            "open-PR lookup failed; assuming no open PR and creating one"
        );
        self.notices.lock().unwrap().push(format!(
            "open-PR lookup for `{repo}` on {host} failed ({e}); assumed no open PR exists for \
             `{branch}` and created one. `fj pr search` is an issue-category call while \
             `pr create` is repository-category, so a token missing `read:issue` fails only the \
             lookup (actions/SCHEMA.md, \"Forgejo token scopes\")."
        ));
    }

    /// Opt-in AGit + autofill (`fj --host <host> pr create -aA`).
    /// fj pushes the local commits to `refs/for/<base>` and opens a branchless
    /// PR (head at `refs/pull/<N>/head`), deriving the title/body from the
    /// commit messages. No server branch is produced. A failure errors loudly;
    /// there is no silent switch to the branch path.
    ///
    /// Reached only after [`Forge::create_pr`] resolved exactly one
    /// branch ahead of base. Without that guard a run with no commits still
    /// succeeded here (`-aA` pushes the base tip and autofills from an unrelated
    /// commit), and the issue was moved to `AI Agent = Code Review`.
    /// SPEC-8.7.1 through SPEC-8.7.5: validates the tip subject before AGit pushes anything;
    /// SPEC-8.8.1 through SPEC-8.8.2: posts the push comment on success.
    fn create_pr_agit(&self, workdir: &Path, host: &str) -> Result<PullRequest> {
        // The subject guard runs before `fj` pushes anything.
        // The body guard runs alongside it.
        let subject = self.tip_subject(workdir, "HEAD")?;
        crate::provider::validate_pr_subject(&subject, "HEAD")?;
        crate::provider::validate_pr_body(&self.tip_body(workdir, "HEAD")?, "HEAD")?;

        let args = ["--host", host, "pr", "create", "-aA", "--json"];
        let stdout = self
            .runner
            .run_in_env(Some(workdir), &self.fj, &args, &self.fj_envs())
            .and_then(|out| Self::checked(&self.fj, out, &args))
            // Same restatement as the branch path; the repo is read
            // from `origin` only on this failure path.
            .map_err(|e| {
                let repo = self
                    .origin_repo_path(workdir)
                    .unwrap_or_else(|_| "<unparseable origin remote>".to_string());
                pr_create_error(&self.fj, &repo, host, None, e)
            })?;
        let mut pr = self.created_pr(&stdout)?;
        // AGit pushes `HEAD`'s local commits to `refs/for/<base>` with no
        // server branch, so there is no previous tip to report (`old_sha:
        // None`) and no `branch` name to resolve commit subjects against;
        // `"HEAD"` stands in for both.
        if let (Ok(repo), Ok(new_sha)) = (
            self.origin_repo_path(workdir),
            self.rev_parse(workdir, "HEAD"),
        ) {
            self.post_branch_push_comment(
                workdir,
                host,
                &repo,
                "HEAD",
                false,
                false,
                crate::push_comment::PushEvent::InitialPush,
                None,
                &new_sha,
                &mut pr,
            );
        }
        Ok(pr)
    }

    /// Probe that both CLIs are invokable (`<bin> --version`). Used by the
    /// factory to decide whether this backend is usable. A missing binary
    /// surfaces as [`Error::CliNotFound`].
    /// SPEC-8.2.1 through SPEC-8.2.4: the probe [`super::resolve`] uses to decide this backend is usable.
    pub fn probe(&self) -> Result<()> {
        self.runner.run(&self.yt, &["--version"])?;
        self.runner.run(&self.fj, &["--version"])?;
        Ok(())
    }

    /// The value of the injected `YOUTRACK_CLI_CONFIG`, if any. The
    /// PATH only is returned, never the file contents (which hold the token).
    /// `None` means host-auth fallback (no injected config).
    fn yt_config_path(&self) -> Option<String> {
        if let Some((_, v)) = self
            .yt_env
            .iter()
            .find(|(k, _)| k == crate::service_auth::YT_CONFIG_ENV)
        {
            return Some(v.clone());
        }
        // No per-job credential: the child still inherits the daemon's own
        // `YOUTRACK_CLI_CONFIG` (Settings -> Auth). Reading it here keeps the
        // failure diagnostics honest; before, a run using the daemon credential
        // logged `youtrack_cli_config_present: false` and `<host-auth or
        // unknown>`, which pointed at the wrong cause.
        std::env::var(crate::service_auth::YT_CONFIG_ENV)
            .ok()
            .filter(|v| !v.is_empty())
    }

    /// The YouTrack base URL the injected config targets, read from
    /// the single-file `yt` config's `url:` line (see
    /// [`crate::secrets::JobCredentials::materialize`], which writes
    /// `url: <url>\ntoken: <token>\n`). The `token:` line is never read or
    /// returned. Returns `None` on host-auth fallback (no injected config) or if
    /// the file is unreadable / has no `url:` line, so the base URL can be logged
    /// in a diagnostic without ever exposing the secret.
    fn yt_base_url(&self) -> Option<String> {
        let path = self.yt_config_path()?;
        let contents = std::fs::read_to_string(&path).ok()?;
        contents
            .lines()
            .find_map(|l| l.trim().strip_prefix("url:"))
            .map(|v| v.trim().to_string())
    }

    /// Run `yt args...`, returning trimmed stdout on success or
    /// [`Error::CliFailed`] on a non-zero exit.
    ///
    /// Logs the non-secret execution context at `debug` for every
    /// call (resolved binary, injected env KEY names, whether
    /// `YOUTRACK_CLI_CONFIG` is set vs host-auth fallback) and, on a non-zero
    /// exit, a `warn` carrying the config presence and the YouTrack base URL in
    /// effect, so a failure's auth/config context is in the journal. No secret
    /// value (token, decrypted config contents) is ever logged.
    fn yt_ok(&self, args: &[&str]) -> Result<String> {
        let env_keys: Vec<&str> = self.yt_env.iter().map(|(k, _)| k.as_str()).collect();
        let config_present = self.yt_config_path().is_some();
        debug!(
            binary = %self.yt,
            args = %args.join(" "),
            env_keys = ?env_keys,
            youtrack_cli_config_present = config_present,
            "invoking yt"
        );
        let out = self
            .runner
            .run_in_env(None, &self.yt, args, &self.yt_envs())?;
        if !out.ok {
            // Name the likeliest cause when the configured credential file is
            // simply absent: that is an unconfigured instance, not a broken
            // token, and the fix is one page away.
            let hint = match self.yt_config_path() {
                Some(p) if !std::path::Path::new(&p).exists() => {
                    " (no YouTrack credential yet: Settings -> Auth)"
                }
                _ => "",
            };
            warn!(
                binary = %self.yt,
                args = %args.join(" "),
                exit_code = out.exit_code,
                youtrack_cli_config_present = config_present,
                base_url = %self.yt_base_url().as_deref().unwrap_or("<host-auth or unknown>"),
                "yt invocation failed{hint}"
            );
        }
        Self::checked(&self.yt, out, args)
    }

    /// One-shot identity probe run when a VCS probe (`yt project vcs
    /// list <PROJECT>`) fails. Re-runs `yt` with the SAME injected env as the
    /// failing call to log the authenticated identity (`yt user me`, the
    /// current-user subcommand the installed `yt` exposes) and the project keys
    /// that token can read (`yt project list --json`). Together these separate a
    /// permissions gap (target project absent from the visible list) from a
    /// wrong instance (unexpected base URL) from a host-auth fallback (no
    /// injected config) directly from the journal, without reproducing by hand.
    /// Best-effort: each sub-probe failing is itself logged, never propagated.
    /// No REST (Tooling Gap Discipline) and no secret is ever logged.
    fn log_vcs_probe_identity(&self, project_key: &str) {
        let config_present = self.yt_config_path().is_some();
        let base_url = self.yt_base_url();
        let base = base_url.as_deref().unwrap_or("<host-auth or unknown>");

        match self
            .runner
            .run_in_env(None, &self.yt, &["user", "me"], &self.yt_envs())
        {
            Ok(out) if out.ok => warn!(
                project = %project_key,
                identity = %out.stdout.trim(),
                youtrack_cli_config_present = config_present,
                base_url = %base,
                "VCS probe failed: daemon's yt authenticated identity"
            ),
            Ok(out) => warn!(
                project = %project_key,
                exit_code = out.exit_code,
                stderr = %out.stderr.trim(),
                youtrack_cli_config_present = config_present,
                base_url = %base,
                "VCS probe failed: `yt user me` also failed (cannot determine identity)"
            ),
            Err(e) => warn!(
                project = %project_key,
                error = %e,
                "VCS probe failed: `yt user me` could not run"
            ),
        }

        match self.runner.run_in_env(
            None,
            &self.yt,
            &["project", "list", "--json"],
            &self.yt_envs(),
        ) {
            Ok(out) if out.ok => {
                match Self::parse_json::<Vec<ProjectListEntry>>(
                    &self.yt,
                    "yt project list --json",
                    out.stdout.trim(),
                ) {
                    Ok(projects) => {
                        let keys: Vec<&str> =
                            projects.iter().map(|p| p.short_name.as_str()).collect();
                        let target_visible = keys.contains(&project_key);
                        warn!(
                            project = %project_key,
                            target_visible,
                            visible_projects = ?keys,
                            "VCS probe failed: project keys this yt token can read"
                        );
                    }
                    Err(e) => warn!(
                        project = %project_key,
                        error = %e,
                        "VCS probe failed: `yt project list --json` returned unparseable JSON"
                    ),
                }
            }
            Ok(out) => warn!(
                project = %project_key,
                exit_code = out.exit_code,
                stderr = %out.stderr.trim(),
                "VCS probe failed: `yt project list --json` also failed (cannot list visible projects)"
            ),
            Err(e) => warn!(
                project = %project_key,
                error = %e,
                "VCS probe failed: `yt project list --json` could not run"
            ),
        }
    }

    /// Convert a [`CmdOutput`] into trimmed stdout or a typed [`Error::CliFailed`].
    fn checked(binary: &str, out: CmdOutput, args: &[&str]) -> Result<String> {
        Self::checked_redacting(binary, out, args, &[])
    }

    /// SPEC-8.6.1 through SPEC-8.6.5: [`Self::checked`] for a call that ran with credentials: `secrets` are
    /// masked out of the failure text. A failure carries the tail of stdout after
    /// stderr, because a `pre-push` hook writes its test report there.
    fn checked_redacting(
        binary: &str,
        out: CmdOutput,
        args: &[&str],
        secrets: &[String],
    ) -> Result<String> {
        if out.ok {
            Ok(out.stdout)
        } else {
            Err(Error::CliFailed {
                binary: binary.to_string(),
                args: args.join(" "),
                exit_code: out.exit_code,
                stderr: crate::provider::append_stdout_tail(
                    out.stderr.trim(),
                    &out.stdout,
                    secrets,
                ),
            })
        }
    }

    /// Parse `json` (the stdout of `binary`) into `T`, mapping a parse failure
    /// to the typed [`Error::CliParse`] with `context`.
    fn parse_json<T: serde::de::DeserializeOwned>(
        binary: &str,
        context: &str,
        json: &str,
    ) -> Result<T> {
        serde_json::from_str(json).map_err(|source| Error::CliParse {
            binary: binary.to_string(),
            context: context.to_string(),
            source,
        })
    }
}

impl IssueTracker for CliBackend {
    fn list_queued(&self, query: &str) -> Result<Vec<serde_json::Value>> {
        // `--query=VAL` (not `--query VAL`): the YouTrack query can start with
        // `-Resolved`, which clap would otherwise read as an unknown short flag.
        let query_arg = format!("--query={query}");
        let stdout = self.yt_ok(&["list", &query_arg, "--json"])?;
        Self::parse_json(&self.yt, "yt list --json", &stdout)
    }

    fn get_field(&self, key: &str, field: &str) -> Result<String> {
        let stdout = self.yt_ok(&["issue", "get-field", key, field])?;
        Ok(stdout.trim().to_string())
    }

    fn set_field(&self, key: &str, field: &str, value: &str) -> Result<()> {
        self.yt_ok(&["issue", "set-field", key, field, value])?;
        Ok(())
    }

    fn set_state(&self, key: &str, state: &str) -> Result<()> {
        self.yt_ok(&["issue", "set-state", key, state])?;
        Ok(())
    }

    fn set_assignee(&self, key: &str, login: &str) -> Result<()> {
        // `yt issue update <key> --assignee <login>` is the purpose-built write
        // for the user-type Assignee field; `login` may be a login,
        // `me`, or `unassigned`.
        self.yt_ok(&["issue", "update", key, "--assignee", login])?;
        Ok(())
    }

    fn comment(&self, key: &str, body: &str) -> Result<()> {
        self.yt_ok(&["issue", "comment", key, body])?;
        Ok(())
    }

    fn issue_links(&self, key: &str) -> Result<Vec<super::IssueLink>> {
        let stdout = self.yt_ok(&["issue", "inspect", key, "--json"])?;
        let parsed: InspectLinks = Self::parse_json(&self.yt, "yt issue inspect --json", &stdout)?;
        // Flatten each `links[]` entry into one row per linked target, carrying the
        // entry's direction/verb onto every target it lists.
        let mut out = Vec::new();
        for link in parsed.links {
            for issue in link.issues {
                out.push(super::IssueLink {
                    direction: super::LinkDirection::from_yt(&link.direction),
                    verb: link.verb.clone(),
                    target: issue.id_readable,
                    resolved: issue.resolved,
                });
            }
        }
        Ok(out)
    }

    fn inspect_issue(&self, key: &str) -> Result<super::IssueInspect> {
        let stdout = self.yt_ok(&["issue", "inspect", key, "--json"])?;
        let parsed: InspectBody = Self::parse_json(&self.yt, "yt issue inspect --json", &stdout)?;
        Ok(super::IssueInspect {
            description: parsed.issue.description,
            comments: parsed.comments.into_iter().map(|c| c.text).collect(),
        })
    }

    fn auth_verify(&self) -> Result<String> {
        let stdout = self.yt_ok(&["auth", "verify", "--json"])?;
        let parsed: AuthVerify = Self::parse_json(&self.yt, "yt auth verify --json", &stdout)?;
        Ok(parsed.user.login)
    }

    fn list_query_top(&self, query: &str, top: u32) -> Result<Vec<serde_json::Value>> {
        let query_arg = format!("--query={query}");
        let top_arg = top.to_string();
        let stdout = self.yt_ok(&["list", &query_arg, "--top", &top_arg, "--json"])?;
        Self::parse_json(&self.yt, "yt list --json", &stdout)
    }

    fn project_show(&self, project_key: &str) -> Result<String> {
        let stdout = self.yt_ok(&["project", "show", project_key, "--json"])?;
        let parsed: ProjectShow = Self::parse_json(&self.yt, "yt project show --json", &stdout)?;
        Ok(parsed.name)
    }

    /// SPEC-3.12.8: the `Estimation` read backing the pickup-time
    /// estimate-vs-session-timeout check.
    fn get_estimation_minutes(&self, key: &str) -> Result<Option<i64>> {
        let stdout = self.yt_ok(&["issue", "get-field", key, "Estimation", "--json"])?;
        let parsed: EstimationField =
            Self::parse_json(&self.yt, "yt issue get-field --json", &stdout)?;
        Ok(parsed.raw.map(|r| r.minutes))
    }

    /// The stuck-Working sweep's owner-window check. Reads
    /// `yt issue history --json --category CustomFieldCategory` and returns
    /// the newest entry that changed `field` to `value`, or `None` when none
    /// did. A parse failure or an unrepresentable timestamp is an error, never
    /// `None`, so a read that could not be understood never reads as "no such
    /// change".
    fn field_changed_at(
        &self,
        key: &str,
        field: &str,
        value: &str,
    ) -> Result<Option<chrono::DateTime<chrono::Utc>>> {
        let stdout = self.yt_ok(&[
            "issue",
            "history",
            key,
            "--json",
            "--category",
            "CustomFieldCategory",
        ])?;
        let entries: Vec<HistoryEntry> =
            Self::parse_json(&self.yt, "yt issue history --json", &stdout)?;
        let latest = entries
            .iter()
            .filter(|e| e.field.name == field && history_added_names(&e.added, value))
            .max_by_key(|e| e.timestamp);
        let Some(entry) = latest else {
            return Ok(None);
        };
        let dt = chrono::DateTime::<chrono::Utc>::from_timestamp_millis(entry.timestamp)
            .ok_or_else(|| {
                Error::Other(anyhow::anyhow!(
                    "yt issue history --json: entry timestamp {} for `{key}` is not a valid \
                     millisecond epoch",
                    entry.timestamp
                ))
            })?;
        Ok(Some(dt))
    }

    fn resolve_vcs(&self, project_key: &str) -> Result<VcsRepo> {
        // `vcs` is a command group; `list` is the subcommand that takes the
        // project short-name positional. Omitting it makes the project land in
        // the `<COMMAND>` slot and `yt` exits 2.
        // On a probe tool failure (e.g. `project 'VS' not found`,
        // which YouTrack also returns for a project the token cannot READ), run
        // the one-shot identity probe before propagating, so the journal records
        // which yt user/instance the daemon used and whether the project was
        // visible to that token. The error is unchanged; only diagnostics are
        // added.
        let stdout = match self.yt_ok(&[
            "project",
            "vcs",
            "list",
            project_key,
            "--enabled-only",
            "--json",
        ]) {
            Ok(s) => s,
            Err(e) => {
                self.log_vcs_probe_identity(project_key);
                return Err(e);
            }
        };
        let procs: Vec<VcsProcessor> =
            Self::parse_json(&self.yt, "yt project vcs list --json", &stdout)?;
        let first = procs
            .into_iter()
            .next()
            .ok_or_else(|| Error::NoVcsIntegration(project_key.to_string()))?;
        let host = first.server_url.trim_end_matches('/').to_string();
        let clone_url = format!("{host}/{}.git", first.path);
        Ok(VcsRepo {
            repo_host: host,
            repo_path: first.path,
            clone_url,
        })
    }

    fn vcs_repo_map(&self) -> Result<Vec<VcsMapEntry>> {
        let stdout = self.yt_ok(&["project", "list", "--json"])?;
        let projects: Vec<ProjectListEntry> =
            Self::parse_json(&self.yt, "yt project list --json", &stdout)?;
        let mut entries = Vec::new();
        for project in projects {
            // Archived projects never own live routing; skip without a `vcs` call.
            if project.archived {
                continue;
            }
            // A single project's `vcs` call failing (or emitting malformed JSON)
            // must not disable routing for every other project: log and skip it.
            let raw = match self.yt_ok(&[
                "project",
                "vcs",
                "list",
                &project.short_name,
                "--enabled-only",
                "--json",
            ]) {
                Ok(s) => s,
                Err(e) => {
                    warn!(project = %project.short_name, error = %e, "yt project vcs list failed; skipping project for mint routing");
                    continue;
                }
            };
            let procs: Vec<VcsProcessor> = match Self::parse_json(
                &self.yt,
                "yt project vcs list --json",
                &raw,
            ) {
                Ok(p) => p,
                Err(e) => {
                    warn!(project = %project.short_name, error = %e, "yt project vcs returned unparseable JSON; skipping project for mint routing");
                    continue;
                }
            };
            for proc in procs {
                entries.push(VcsMapEntry {
                    server_url: proc.server_url,
                    path: proc.path,
                    project_key: project.short_name.clone(),
                });
            }
        }
        Ok(entries)
    }

    fn create_issue(
        &self,
        project: &str,
        summary: &str,
        description: &str,
        assignee: Option<&str>,
    ) -> Result<String> {
        // `--description` (not `--description-file`): std::process passes the
        // body as a single argv entry, so embedded newlines / Markdown need no
        // shell escaping and no temp file. `--json` makes the new id parseable.
        let mut args: Vec<&str> = vec![
            "issue",
            "create",
            "--project",
            project,
            "--summary",
            summary,
            "--description",
            description,
        ];
        if let Some(login) = assignee {
            args.push("--assignee");
            args.push(login);
        }
        args.push("--json");
        let stdout = self.yt_ok(&args)?;
        // `yt issue create --json` emits the created issue; pull its idReadable.
        let value: serde_json::Value =
            Self::parse_json(&self.yt, "yt issue create --json", &stdout)?;
        value
            .get("idReadable")
            .and_then(|v| v.as_str())
            .map(|s| s.to_string())
            .ok_or_else(|| {
                Error::Other(anyhow::anyhow!(
                    "yt issue create --json returned no idReadable: {value}"
                ))
            })
    }

    fn attach_file(&self, key: &str, file: &Path) -> Result<()> {
        let file_arg = file.to_string_lossy();
        self.yt_ok(&["issue", "attachment", "add", key, &file_arg])?;
        Ok(())
    }

    fn link_issue(&self, key: &str, link_type: &str, target: &str) -> Result<()> {
        // `yt issue link <source> <target> --type <link-type>`; the type is a
        // flag with a `relates` default, so it is always passed explicitly.
        self.yt_ok(&["issue", "link", key, target, "--type", link_type])?;
        Ok(())
    }

    fn add_tag(&self, key: &str, tag: &str) -> Result<()> {
        // `--create` so a Needs-Info tag not yet present on the instance is
        // created rather than failing the write.
        self.yt_ok(&["issue", "tag", "add", key, tag, "--create"])?;
        Ok(())
    }

    fn issue_tags(&self, key: &str) -> Result<Vec<String>> {
        #[derive(Deserialize)]
        struct TagRow {
            name: String,
        }
        let stdout = self.yt_ok(&["issue", "tag", "list", key, "--json"])?;
        let rows: Vec<TagRow> = Self::parse_json(&self.yt, "yt issue tag list --json", &stdout)?;
        Ok(rows.into_iter().map(|r| r.name).collect())
    }
}

impl Forge for CliBackend {
    fn create_pr(
        &self,
        workdir: &Path,
        host: &str,
        strategy: crate::action::PrStrategy,
    ) -> Result<PullRequest> {
        use crate::action::PrStrategy;
        // The ahead check runs BEFORE the dispatch, so
        // both strategies reject a run that produced no commits (zero
        // candidates) or an ambiguous workdir (multiple candidates) with the
        // same loud, workdir-naming error, before `fj` is invoked.
        let branch = self.resolve_feature_branch(workdir)?;
        match strategy {
            // Default: push a real server branch with the git CLI
            // (proven https-capable, it performed the clone) and open the PR
            // over the API. The resulting head is `refs/heads/<branch>`, so
            // Forgejo can always "Update Branch" and the PR stays mergeable.
            // The selected strategy is authoritative: a failure errors loudly
            // (the finalize step preserves the workdir) rather than silently
            // emitting a branchless AGit PR.
            PrStrategy::Branch => self.create_pr_branch(workdir, host, &branch, false, None),
            // Opt-in AGit + autofill: fj derives the title/body from the local
            // commit messages, which already carry the bare #<KEY>-N reference.
            // No server branch (head lives only at `refs/pull/<N>/head`).
            PrStrategy::Agit => self.create_pr_agit(workdir, host),
        }
    }

    /// Draft support is implemented only for the branch-backed
    /// strategy, which is the one the timeout salvage path uses (AGit produces
    /// no server branch, so it cannot be resumed and is never used there);
    /// `PrStrategy::Agit` falls back to the plain create, unprefixed, ignoring
    /// `body` (AGit derives title/body from the commit messages only).
    fn create_pr_with_draft(
        &self,
        workdir: &Path,
        host: &str,
        strategy: crate::action::PrStrategy,
        draft: bool,
        body: Option<&str>,
    ) -> Result<PullRequest> {
        use crate::action::PrStrategy;
        let branch = self.resolve_feature_branch(workdir)?;
        match strategy {
            PrStrategy::Branch => self.create_pr_branch(workdir, host, &branch, draft, body),
            PrStrategy::Agit => self.create_pr_agit(workdir, host),
        }
    }

    /// Push the current tip with hooks bypassed, opening or
    /// adopting a draft PR on the first push that lands anything new.
    /// Strategy is always branch-backed here: AGit has no server branch to
    /// push between-commit, so checkpointing only applies to the default
    /// branch strategy's workdir layout.
    ///
    /// No feature branch yet (no commit ahead of the default branch) is
    /// "nothing to checkpoint", not a failure: it degrades to `Ok(None)`
    /// exactly like an unchanged tip, so an early tick (before the agent's
    /// first local commit) never counts as a rejected push and never stops
    /// checkpointing for the rest of the run. This also means the default
    /// branch itself is never a push target: `resolve_feature_branch` only
    /// ever resolves to a branch strictly ahead of it.
    /// SPEC-8.8.1 through SPEC-8.8.2: posts the push comment after the checkpoint push lands.
    fn checkpoint_push(
        &self,
        workdir: &Path,
        host: &str,
        body: Option<&str>,
        issue_key: &str,
        run_id: Option<i64>,
        run_started: Option<chrono::DateTime<chrono::Utc>>,
    ) -> Result<Option<PullRequest>> {
        let branch = match self.resolve_feature_branch(workdir) {
            Ok(b) => b,
            // Only the deliberate "no branch is ahead of base" finding is
            // "nothing to checkpoint"; a real git failure must propagate
            // instead of silently stopping checkpoints for the rest of the
            // run (same bug class as `final_push`, see `is_no_commits_ahead`).
            Err(e) if is_no_commits_ahead(&e) => return Ok(None),
            Err(e) => return Err(e),
        };
        let repo = self.origin_repo_path(workdir)?;
        let token_url = self.clone_url(host, &repo).ok();
        let token_url = token_url.as_deref();
        let local_sha = self.rev_parse(workdir, &branch)?;
        let remote_sha = self.remote_branch_sha(workdir, &branch, token_url)?;
        if remote_sha.as_deref() == Some(local_sha.as_str()) {
            return Ok(None);
        }
        self.push_branch(workdir, &branch, token_url)?;
        let mut pr = self.find_or_create_pr(workdir, host, &repo, &branch, true, body)?;
        if let Some(pr_number) = pr.number {
            let subjects = self.commit_subjects_since(workdir, remote_sha.as_deref(), &local_sha);
            let public_url = crate::run_footer::resolved_public_url();
            match self.git_dir_scratch(workdir) {
                Ok(scratch) => {
                    // SPEC-3.15.7, SPEC-8.8.1 through SPEC-8.8.2: the watcher stashed the stored
                    // rows for this key just before the push.
                    let progress = crate::progress_list::render_push(
                        issue_key,
                        crate::push_comment::PushEvent::CheckpointPush,
                    );
                    let ctx = crate::push_comment::PushCommentContext {
                        event: crate::push_comment::PushEvent::CheckpointPush,
                        issue_key,
                        draft: true,
                        old_sha: remote_sha.as_deref(),
                        new_sha: Some(&local_sha),
                        subjects,
                        public_url: public_url.as_deref(),
                        run_id,
                        started: run_started,
                        progress: Some(&progress),
                        system_references: self.writes_system_refs(),
                    };
                    pr.push_comment_failure =
                        crate::push_comment::post(self, host, &repo, pr_number, &scratch, &ctx);
                }
                Err(e) => {
                    tracing::error!(pr_number, error = %e, "resolving the checkpoint push comment scratch directory failed");
                    pr.push_comment_failure = Some(format!(
                        "PR comment for checkpoint push failed: resolving the scratch directory failed: {e}"
                    ));
                }
            }
        }
        Ok(Some(pr))
    }

    /// SPEC-3.3.8 through SPEC-3.3.19's final push: see [`Forge::final_push`]. Shares
    /// [`Self::resolve_feature_branch`] / [`Self::remote_branch_sha`] with
    /// [`Self::checkpoint_push`] for the "nothing to push" degrade. Opens no
    /// PR. Like every other runner push of the agent branch, this never runs
    /// the repo's `pre-push` hook: the SPEC-3.3.20 through SPEC-3.3.25 verification
    /// gate is the only post-agent full-suite run.
    fn final_push(
        &self,
        workdir: &Path,
        host: &str,
    ) -> Result<Option<crate::provider::FinalPushReport>> {
        let branch = match self.resolve_feature_branch(workdir) {
            Ok(b) => b,
            // Only `resolve_feature_branch`'s deliberate "no branch is ahead
            // of base" finding degrades to "nothing to push"; a real git
            // failure (a lost clone, a missing `origin/HEAD`, ...) must
            // propagate instead of reading the same as a clean no-op.
            Err(e) if is_no_commits_ahead(&e) => return Ok(None),
            Err(e) => return Err(e),
        };
        let repo = self.origin_repo_path(workdir)?;
        let token_url = self.clone_url(host, &repo).ok();
        let token_url = token_url.as_deref();
        let local_sha = self.rev_parse(workdir, &branch)?;
        let remote_sha = self.remote_branch_sha(workdir, &branch, token_url)?;
        if remote_sha.as_deref() == Some(local_sha.as_str()) {
            return Ok(None);
        }
        self.push_branch(workdir, &branch, token_url)?;
        Ok(Some(crate::provider::FinalPushReport { branch }))
    }

    /// See [`crate::provider::Forge::scan_tracker_refs`]. No
    /// feature branch yet (the very first checkpoint tick, before any
    /// commit) means nothing to scan, same as [`Self::final_push`]
    /// degrading to `Ok(None)` in that case.
    fn scan_tracker_refs(&self, workdir: &Path, pr: Option<(&str, &str)>) -> Result<Vec<String>> {
        let branch = match self.resolve_feature_branch(workdir) {
            Ok(b) => b,
            // Only the deliberate "no branch is ahead of base" finding means
            // nothing to scan yet; a real git failure must propagate instead
            // of bypassing the fail-closed tracker-key safety gate (same bug
            // class as `final_push`, see `is_no_commits_ahead`).
            Err(e) if is_no_commits_ahead(&e) => return Ok(Vec::new()),
            Err(e) => return Err(e),
        };
        let mut hits = crate::provider::scan_tracker_keys(&branch);

        let base_args = ["rev-parse", "--abbrev-ref", "origin/HEAD"];
        let out = self
            .runner
            .run_in_env(Some(workdir), "git", &base_args, &[])?;
        let base_ref = Self::checked("git", out, &base_args)?.trim().to_string();
        let range = format!("{base_ref}..{branch}");
        let log_args = ["log", "--format=%B", range.as_str()];
        let out = self
            .runner
            .run_in_env(Some(workdir), "git", &log_args, &[])?;
        let log = Self::checked("git", out, &log_args)?;
        for key in crate::provider::scan_tracker_keys(&log) {
            if !hits.contains(&key) {
                hits.push(key);
            }
        }

        if let Some((title, body)) = pr {
            for key in crate::provider::scan_tracker_keys(title)
                .into_iter()
                .chain(crate::provider::scan_tracker_keys(body))
            {
                if !hits.contains(&key) {
                    hits.push(key);
                }
            }
        }
        Ok(hits)
    }

    /// Strip the `WIP: ` title prefix a timeout-salvaged draft PR
    /// carries, when a re-queued run resumes onto it and now succeeds. A PR
    /// whose title already lacks the prefix (not a salvaged draft, or already
    /// stripped) is left untouched; returns whether the prefix was present.
    fn mark_pr_ready(&self, host: &str, repo: &str, pr_number: u64) -> Result<bool> {
        let prs = self.list_open_prs(host, repo)?;
        let title = prs
            .into_iter()
            .find(|p| p.number == pr_number)
            .map(|p| p.title)
            .ok_or_else(|| {
                Error::Other(anyhow::anyhow!(
                    "PR #{pr_number} in `{repo}` on {host} is not open; cannot read its title \
                     to strip the draft prefix"
                ))
            })?;
        let Some(stripped) = title.strip_prefix("WIP: ") else {
            return Ok(false);
        };
        let id = format!("{repo}#{pr_number}");
        let args = ["--host", host, "pr", "edit", &id, "title", stripped];
        let out = self
            .runner
            .run_in_env(None, &self.fj, &args, &self.fj_envs())?;
        Self::checked(&self.fj, out, &args)?;
        // The one auditable record that this PR was undrafted,
        // naming the PR, the old/new draft state and the title change.
        info!(
            host, repo, pr_number, old_title = %title, new_title = %stripped,
            old_draft = true, new_draft = false,
            "mark_pr_ready: stripped the WIP: prefix"
        );
        Ok(true)
    }

    /// A no-op on a PR whose title lacks the `WIP: ` draft prefix (the same
    /// signal [`Self::mark_pr_ready`] reads): a non-draft adopted PR is left
    /// untouched. Otherwise reads the resolved feature branch's current tip
    /// subject/body, runs them through
    /// [`crate::provider::validate_pr_subject`], and overwrites the PR with
    /// `fj pr edit <id> title` then `fj pr edit <id> body` (/// `fj` has no `--title`/`--body-file` flags on `pr edit`).
    /// A failed body edit after a successful title edit names the body step.
    /// SPEC-8.7.1 through SPEC-8.7.5: re-derives title/body from the branch's current tip.
    fn refresh_pr_text(
        &self,
        workdir: &Path,
        host: &str,
        repo: &str,
        pr_number: u64,
    ) -> Result<()> {
        let prs = self.list_open_prs(host, repo)?;
        let is_draft = prs
            .into_iter()
            .find(|p| p.number == pr_number)
            .is_some_and(|p| p.title.starts_with("WIP: "));
        if !is_draft {
            return Ok(());
        }

        let branch = self.resolve_feature_branch(workdir)?;
        let title = self.tip_subject(workdir, &branch)?;
        crate::provider::validate_pr_subject(&title, &branch)?;
        let raw_body = self.tip_body(workdir, &branch)?;
        crate::provider::validate_pr_body(&raw_body, &branch)?;
        let body = self.with_key_block(unwrap_prose(&raw_body), workdir);

        let id = format!("{repo}#{pr_number}");
        let title_args = ["--host", host, "pr", "edit", &id, "title", title.as_str()];
        let out = self
            .runner
            .run_in_env(None, &self.fj, &title_args, &self.fj_envs())?;
        Self::checked(&self.fj, out, &title_args)?;
        let body_args = ["--host", host, "pr", "edit", &id, "body", body.as_str()];
        self.runner
            .run_in_env(None, &self.fj, &body_args, &self.fj_envs())
            .and_then(|out| Self::checked(&self.fj, out, &body_args))
            .map_err(|e| {
                Error::Other(anyhow::anyhow!(
                    "PR #{pr_number} body edit failed after the title was updated: {e}"
                ))
            })?;
        Ok(())
    }

    fn take_notices(&self) -> Vec<String> {
        std::mem::take(&mut *self.notices.lock().unwrap())
    }

    fn note(&self, message: String) {
        self.notices.lock().unwrap().push(message);
    }

    /// SPEC-8.9.1 through SPEC-8.9.2: two probes, one per scope category the PR path
    /// crosses (`actions/SCHEMA.md`, "Forgejo token scopes").
    ///
    /// 1. `fj --host <host> repo view <owner/repo> --json` (repository read). A
    ///    readable repo answers with the repo object; one the token cannot see
    ///    answers 404 `not found`, the same way `fj pr create` does, so this probe
    ///    carries the signal `pr search` lacks (an invisible repo and a repo with
    ///    no open PRs both search as an empty array, exit 0).
    /// 2. `fj --host <host> pr search --repo <repo> --state open --json` (issue
    ///    read), the exact call [`Forge::list_open_prs`] makes on the PR path. It
    ///    is what a repository-only token 403s on after the run is paid for, so
    ///    the preflight has to exercise it. An empty result is a pass.
    fn repo_access(&self, host: &str, repo: &str) -> Result<()> {
        let envs = self.fj_envs();
        let args = ["--host", host, "repo", "view", repo, "--json"];
        let out = self.run_fj_read(None, &args, &envs)?;
        if !out.ok {
            return Err(super::probe_denied(
                "forge token",
                &self.fj,
                "repo view",
                "read:repository",
                host,
                repo,
                &out,
            ));
        }
        let args = [
            "--host", host, "pr", "search", "--repo", repo, "--state", "open", "--json",
        ];
        let out = self.run_fj_read(None, &args, &envs)?;
        if !out.ok {
            return Err(super::probe_denied(
                "forge token",
                &self.fj,
                "pr search",
                "read:issue",
                host,
                repo,
                &out,
            ));
        }
        Ok(())
    }

    /// SPEC-3.3.27: `fj --host <host> repo view <repo> --json`, whose `private`
    /// flag decides the visibility.
    fn repo_visibility(&self, host: &str, repo: &str) -> Result<crate::action::RepoVisibility> {
        let args = ["--host", host, "repo", "view", repo, "--json"];
        let out = self.run_fj_read(None, &args, &self.fj_envs())?;
        let stdout = Self::checked(&self.fj, out, &args)?;
        let value: serde_json::Value = serde_json::from_str(stdout.trim()).map_err(|e| {
            Error::Other(anyhow::anyhow!(
                "`fj repo view` for {repo} on {host} returned unreadable JSON: {e}"
            ))
        })?;
        match value.get("private").and_then(serde_json::Value::as_bool) {
            Some(true) => Ok(crate::action::RepoVisibility::Private),
            Some(false) => Ok(crate::action::RepoVisibility::Public),
            None => Err(Error::Other(anyhow::anyhow!(
                "`fj repo view` for {repo} on {host} has no boolean `private` field"
            ))),
        }
    }

    fn set_system_references(&self, refs: crate::provider::SystemRefs) {
        *self
            .system_refs
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = refs;
    }

    fn set_ac_criteria(&self, criteria: Option<Vec<String>>) {
        let mut refs = self
            .system_refs
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let crate::provider::SystemRefs::Managed { ac_criteria, .. } = &mut *refs {
            *ac_criteria = criteria;
        }
    }

    /// `fj --host <host> whoami`. `fj` wraps each name in Unicode
    /// bidi isolates (U+2066..U+2069), stripped so the row renders as plain text.
    fn identity(&self, host: &str) -> Result<String> {
        let args = ["--host", host, "whoami"];
        let out = self.run_fj_read(None, &args, &self.fj_envs())?;
        let stdout = Self::checked(&self.fj, out, &args)?;
        Ok(stdout
            .chars()
            .filter(|c| !matches!(c, '\u{2066}'..='\u{2069}'))
            .collect::<String>()
            .trim()
            .to_string())
    }

    fn list_open_prs(&self, host: &str, repo: &str) -> Result<Vec<super::ForgePullRequest>> {
        let args = [
            "--host", host, "pr", "search", "--repo", repo, "--state", "open", "--json",
        ];
        let out = self.run_fj_read(None, &args, &self.fj_envs())?;
        let stdout = Self::checked(&self.fj, out, &args)?;
        // `fj` 0.17.1 wraps the results in `{"total_count": N, "pull_requests":
        // [...]}` rather than emitting the bare array older versions did.
        let response: PrSearchResponse =
            Self::parse_json(&self.fj, "fj pr search --json", &stdout)?;
        Ok(response.pull_requests)
    }

    fn pr_detail(&self, host: &str, repo: &str, pr_number: u64) -> Result<super::ForgePrDetail> {
        let num = pr_number.to_string();
        let args = [
            "--host", host, "pr", "view", &num, "--repo", repo, "--json",
        ];
        let out = self.run_fj_read(None, &args, &self.fj_envs())?;
        let stdout = Self::checked(&self.fj, out, &args)?;
        #[derive(Deserialize)]
        struct View {
            number: u64,
            #[serde(default)]
            title: String,
            #[serde(default)]
            body: String,
            #[serde(default)]
            state: String,
            #[serde(default)]
            merged: bool,
            // The actual branch name; `head_ref` in this command's JSON is the
            // synthetic `refs/pull/<n>/head` ref, not a branch.
            #[serde(default)]
            head_branch: Option<String>,
            #[serde(default)]
            base_ref: String,
            #[serde(default)]
            html_url: String,
        }
        let view: View = Self::parse_json(&self.fj, "fj pr view --json", &stdout)?;
        Ok(super::ForgePrDetail {
            number: view.number,
            title: view.title,
            body: view.body,
            state: view.state.to_lowercase(),
            merged: view.merged,
            head_ref: view.head_branch.unwrap_or_default(),
            base_ref: view.base_ref,
            html_url: view.html_url,
        })
    }

    fn pr_diff(&self, host: &str, repo: &str, pr_number: u64) -> Result<String> {
        let num = pr_number.to_string();
        let args = [
            "--host", host, "pr", "view", &num, "--repo", repo, "diff",
        ];
        let out = self.run_fj_read(None, &args, &self.fj_envs())?;
        Self::checked(&self.fj, out, &args)
    }

    fn pr_ci_state(&self, host: &str, repo: &str, pr_number: u64) -> Result<String> {
        // Combined CI status is one field of the full status snapshot.
        Ok(self.pr_status(host, repo, pr_number)?.state)
    }

    fn pr_status(&self, host: &str, repo: &str, pr_number: u64) -> Result<super::PrStatus> {
        // Address the PR as `owner/repo#n` so `fj` resolves the repo without a
        // local checkout (gather runs before any clone).
        let id = format!("{repo}#{pr_number}");
        let args = ["--host", host, "pr", "status", &id, "--json"];
        let out = self.run_fj_read(None, &args, &self.fj_envs())?;
        let stdout = Self::checked(&self.fj, out, &args)?;
        #[derive(Deserialize)]
        struct Status {
            state: String,
            // Absent or `null` (a merged PR, or no verdict yet) is unknown and
            // never merges: only `Some(true)` does.
            #[serde(default)]
            mergeable: Option<bool>,
            // Absent (an `fj` predating this field) or explicit `null` both parse to
            // `None`: unknown, never collapsed to `false`.
            #[serde(default)]
            behind_base: Option<bool>,
            // Absent (an older `fj` without the field) or explicit `null` parse to
            // `None`: unknown, never `false`.
            #[serde(default)]
            conflicted: Option<bool>,
            // Absent (an `fj` predating this field) or explicit `null` (a merged
            // PR) both parse to `None`.
            #[serde(default)]
            head_sha: Option<String>,
        }
        let status: Status = Self::parse_json(&self.fj, "fj pr status --json", &stdout)?;
        Ok(super::PrStatus {
            state: status.state,
            mergeable: status.mergeable,
            behind_base: status.behind_base,
            conflicted: status.conflicted,
            head_sha: status.head_sha,
        })
    }

    fn pr_status_within(
        &self,
        host: &str,
        repo: &str,
        pr_number: u64,
        timeout: Duration,
    ) -> Result<super::PrStatus> {
        super::pr_status_on_thread(self.status_probe(), host, repo, pr_number, timeout)
    }

    fn merge_pr(&self, host: &str, repo: &str, pr_number: u64) -> Result<()> {
        // Merge-commit (`--method merge`), never squash/rebase: every PR from
        // the native action is a single commit carrying the bare `#<KEY>`
        // reference, and only a merge-commit preserves it in history.
        let id = format!("{repo}#{pr_number}");
        // `--delete` removes the PR head branch after merge, matching the
        // Forgejo web UI's "Delete branch after merge" behavior so automerged
        // PRs don't leave stale merged branches behind. It is a
        // no-op when the branch is already gone or is a protected base.
        let args = [
            "--host", host, "pr", "merge", &id, "--method", "merge", "--delete",
        ];
        let out = self
            .runner
            .run_in_env(None, &self.fj, &args, &self.fj_envs())?;
        Self::checked(&self.fj, out, &args)?;
        Ok(())
    }

    fn update_pr_branch(&self, host: &str, repo: &str, pr_number: u64) -> Result<()> {
        // Forgejo's Update-branch endpoint. `--update-style
        // merge` matches the merge-commit policy above and never rewrites
        // the agent's branch. Renamed from `--style` in a later Forgejo
        // release, which collided with the global output-styling flag of the
        // same name and caused a clap panic.
        let id = format!("{repo}#{pr_number}");
        let args = [
            "--host",
            host,
            "pr",
            "update",
            &id,
            "--update-style",
            "merge",
        ];
        let out = self
            .runner
            .run_in_env(None, &self.fj, &args, &self.fj_envs())?;
        Self::checked(&self.fj, out, &args)?;
        Ok(())
    }

    fn branch_requires_up_to_date(
        &self,
        host: &str,
        repo: &str,
        base_ref: &str,
    ) -> Result<Option<bool>> {
        let args = [
            "--host",
            host,
            "repo",
            "branch-protection",
            repo,
            "list",
            "--json",
        ];
        let out = self.run_fj_read(None, &args, &self.fj_envs()).map_err(|e| {
            Error::Other(anyhow::anyhow!(
                "reading branch-protection rules for `{repo}` (base `{base_ref}`) at {host} failed: {e}"
            ))
        })?;
        let stdout = Self::checked(&self.fj, out, &args).map_err(|e| {
            Error::Other(anyhow::anyhow!(
                "reading branch-protection rules for `{repo}` (base `{base_ref}`) at {host} failed: {e}"
            ))
        })?;
        #[derive(Deserialize)]
        struct BranchProtectionRule {
            rule_name: String,
            #[serde(default)]
            block_on_outdated_branch: bool,
        }
        let rules: Vec<BranchProtectionRule> = Self::parse_json(
            &self.fj,
            "fj repo branch-protection list --json",
            &stdout,
        )
        .map_err(|e| {
            Error::Other(anyhow::anyhow!(
                "parsing branch-protection rules for `{repo}` (base `{base_ref}`) at {host} failed: {e}"
            ))
        })?;
        let rule = rules
            .iter()
            .find(|r| r.rule_name == base_ref)
            .or_else(|| rules.iter().find(|r| glob_match(&r.rule_name, base_ref)));
        Ok(Some(
            rule.map(|r| r.block_on_outdated_branch).unwrap_or(false),
        ))
    }

    fn repo_permission(&self, host: &str, repo: &str, username: &str) -> Result<String> {
        // `fj repo collaborator <owner>/<repo> permission <user>
        // --format json` answers `{"username":..,"permission":..,"role_name":..}`.
        // Only `permission` is consumed; the finer-grained `role_name` is left
        // for a future allow-list without changing this call.
        let args = [
            "--host",
            host,
            "repo",
            "collaborator",
            repo,
            "permission",
            username,
            "--format",
            "json",
        ];
        let out = self.run_fj_read(None, &args, &self.fj_envs())?;
        let stdout = Self::checked(&self.fj, out, &args)?;
        #[derive(Deserialize)]
        struct Collaborator {
            #[serde(default)]
            permission: String,
        }
        let parsed: Collaborator = Self::parse_json(
            &self.fj,
            "fj repo collaborator permission --format json",
            stdout.trim(),
        )?;
        if parsed.permission.trim().is_empty() {
            return Err(Error::Other(anyhow::anyhow!(
                "`{} repo collaborator {repo} permission {username}` returned no `permission` field",
                self.fj
            )));
        }
        Ok(parsed.permission.trim().to_string())
    }

    fn pr_comment(&self, host: &str, repo: &str, pr_number: u64, body_file: &Path) -> Result<()> {
        let id = format!("{repo}#{pr_number}");
        let body = body_file.to_string_lossy();
        let args = ["--host", host, "pr", "comment", &id, "--body-file", &body];
        let out = self
            .runner
            .run_in_env(None, &self.fj, &args, &self.fj_envs())?;
        Self::checked(&self.fj, out, &args)?;
        Ok(())
    }

    fn issue_comment(
        &self,
        host: &str,
        repo: &str,
        issue_number: u64,
        body_file: &Path,
    ) -> Result<()> {
        // `fj issue comment <repo>#<n> --body-file <path>`, the same
        // `owner/repo#n` addressing (no local checkout) and body-through-a-file
        // handling `pr_comment` uses.
        let id = format!("{repo}#{issue_number}");
        let body = body_file.to_string_lossy();
        let args = [
            "--host",
            host,
            "issue",
            "comment",
            &id,
            "--body-file",
            &body,
        ];
        let out = self
            .runner
            .run_in_env(None, &self.fj, &args, &self.fj_envs())?;
        Self::checked(&self.fj, out, &args)?;
        Ok(())
    }

    fn pr_add_labels(
        &self,
        host: &str,
        repo: &str,
        pr_number: u64,
        labels: &[String],
    ) -> Result<()> {
        // `fj pr edit <repo>#<n> labels --add <label>`. fj's `--add`
        // takes one label, so add each in its own call; addressing the PR as
        // `owner/repo#n` resolves the repo with no local checkout.
        let id = format!("{repo}#{pr_number}");
        for label in labels {
            let args = ["--host", host, "pr", "edit", &id, "labels", "--add", label];
            let out = self
                .runner
                .run_in_env(None, &self.fj, &args, &self.fj_envs())?;
            Self::checked(&self.fj, out, &args)?;
        }
        Ok(())
    }

    fn clone_url(&self, host: &str, repo: &str) -> Result<String> {
        // fj exposes no command to emit an authenticated clone URL, so read its
        // own key store (the same store `fj` writes). No token in YAML or env.
        let raw = std::fs::read_to_string(&self.keys_path)?;
        let keys: ForgeKeys = serde_json::from_str(&raw).map_err(|source| Error::CliParse {
            binary: "fj".to_string(),
            context: format!("keys.json at {}", self.keys_path.display()),
            source,
        })?;
        let token = keys
            .hosts
            .get(host)
            .map(|h| h.token.as_str())
            .ok_or_else(|| {
                Error::Other(anyhow::anyhow!(
                    "no forge credentials for host `{host}` in {}",
                    self.keys_path.display()
                ))
            })?;
        Ok(format!("https://oauth2:{token}@{host}/{repo}.git"))
    }
}

impl Backend for CliBackend {
    fn name(&self) -> &'static str {
        "cli"
    }
}

/// SPEC-3.5.1 through SPEC-3.5.18: every forge read the CI-failure actions make, all
/// through `fj`, so each action holds ONE client:
///
/// - [`ActionLogClient`] -> `fj actions logs`, the ONE path a run's logs are read
///   through for public and private repos alike: `fj` resolves the per-repo run
///   number to the internal run id, enumerates the run's jobs, and returns each
///   job's log, so nothing here guesses a job index.
/// - [`crate::forge_log::ActionRunsClient`] -> `fj actions runs`, paged.
/// - [`crate::forge_log::RepoFileClient`] -> `fj repo file`.
///
/// A resolved `log_token_ref` is injected the same way the per-job forge
/// credentials are: a temp `$XDG_DATA_HOME` holding a single-host
/// `keys.json` that carries that one secret and nothing else, removed when the
/// call returns. The token is never a process argument and never logged.
pub struct FjForgeReads {
    runner: Arc<dyn CommandRunner>,
    fj: String,
    /// Wait schedule for a retried read; see
    /// [`DEFAULT_READ_RETRY_WAITS`].
    fj_read_retry_waits: [Duration; 3],
}

impl FjForgeReads {
    /// Client using the default `fj` binary name.
    pub fn new(runner: Arc<dyn CommandRunner>) -> Self {
        Self {
            runner,
            fj: "fj".to_string(),
            fj_read_retry_waits: DEFAULT_READ_RETRY_WAITS,
        }
    }

    /// Override the binary name (tests point this at a stub on `PATH`).
    pub fn with_binary(mut self, fj: impl Into<String>) -> Self {
        self.fj = fj.into();
        self
    }

    /// Override the read-retry wait schedule (tests set this to all-zero).
    pub fn with_fj_read_retry_waits(mut self, waits: [Duration; 3]) -> Self {
        self.fj_read_retry_waits = waits;
        self
    }

    /// Every call this client makes is a read: actions logs,
    /// actions runs, and repo file fetches never change forge state.
    fn run_fj_read(&self, args: &[&str], envs: &[(&str, &str)]) -> Result<CmdOutput> {
        run_read_retrying(
            self.runner.as_ref(),
            &self.fj,
            None,
            args,
            envs,
            &self.fj_read_retry_waits,
        )
    }
}

/// The temp single-host `keys.json` a `fj` read runs against, plus the env that
/// points the child at it. Held for the whole call (a paged scan reuses one
/// store) and removed on drop.
struct FjCreds {
    /// Held only so the store outlives the call and is removed on drop.
    _keys: Option<crate::secrets::TempFjKeys>,
    xdg: Option<String>,
}

impl FjCreds {
    /// Write the store for `token`, or nothing at all when there is no token (a
    /// public repo reads unauthenticated).
    fn create(host: &str, token: Option<&str>) -> std::result::Result<Self, String> {
        let keys = match token {
            Some(t) => Some(
                crate::secrets::TempFjKeys::create(host, t)
                    .map_err(|e| format!("writing the temp fj key store failed: {e}"))?,
            ),
            None => None,
        };
        let xdg = keys.as_ref().map(|k| k.xdg_data_home());
        Ok(Self { _keys: keys, xdg })
    }

    /// The child env: the key-store override only, or nothing.
    fn envs(&self) -> Vec<(&str, &str)> {
        match &self.xdg {
            Some(v) => vec![("XDG_DATA_HOME", v.as_str())],
            None => Vec::new(),
        }
    }
}

/// Map a failed `fj actions logs` invocation onto an outcome. `fj` reports a run
/// it cannot resolve as `no action run #<n> on <repo>` and everything else as
/// `unexpected status code <code> <reason>`, so the code is the discriminator:
/// 401/403 is a rejected or under-scoped token (terminal), 404 is "not visible"
/// (a private repo read without a token, or a pruned run), and anything else is
/// a fault. Only `fj`'s own stderr is quoted; it carries no token.
fn classify_fj_log_error(stderr: &str, exit_code: i32) -> crate::forge_log::RunLogsOutcome {
    use crate::forge_log::RunLogsOutcome;
    let lower = stderr.to_ascii_lowercase();
    let detail = stderr
        .lines()
        .map(str::trim)
        .find(|l| !l.is_empty())
        .unwrap_or("no stderr")
        .to_string();
    if lower.contains("no action run") {
        return RunLogsOutcome::NotFound(detail);
    }
    if lower.contains("status code 401") {
        return RunLogsOutcome::AuthDenied(
            "HTTP 401: the log token is not a valid Forgejo user PAT (wrong value, expired, or not a token-scheme PAT)"
                .to_string(),
        );
    }
    if lower.contains("status code 403") {
        return RunLogsOutcome::AuthDenied(
            "HTTP 403: the log token is valid but lacks read:repository scope or Actions read access on this repo"
                .to_string(),
        );
    }
    if lower.contains("status code 404") {
        return RunLogsOutcome::NotFound(format!(
            "HTTP 404: the run is not visible (private repo without a log token, or pruned): {detail}"
        ));
    }
    RunLogsOutcome::Failed(format!("fj actions logs exited {exit_code}: {detail}"))
}

impl crate::forge_log::ActionLogClient for FjForgeReads {
    fn run_logs(
        &self,
        host: &str,
        repo: &str,
        run_number: i64,
        token: Option<&str>,
    ) -> crate::forge_log::RunLogsOutcome {
        use crate::forge_log::RunLogsOutcome;
        let creds = match FjCreds::create(host, token) {
            Ok(c) => c,
            Err(e) => return RunLogsOutcome::Failed(e),
        };
        let run = run_number.to_string();
        let args = [
            "--host", host, "actions", "logs", "--repo", repo, "--json", &run,
        ];
        match self.run_fj_read(&args, &creds.envs()) {
            Ok(out) if out.ok => match crate::forge_log::parse_run_logs(&out.stdout) {
                Ok(jobs) => RunLogsOutcome::Fetched(jobs),
                Err(e) => RunLogsOutcome::Failed(format!("parsing fj actions logs --json: {e}")),
            },
            Ok(out) => classify_fj_log_error(&out.stderr, out.exit_code),
            Err(e) => RunLogsOutcome::Failed(format!("running {} actions logs: {e}", self.fj)),
        }
    }
}

/// Runs requested per `fj actions runs` page. With the reconciler's page ceiling
/// (`RECONCILE_MAX_PAGES`) this scans the `50 * 40 = 2000` most-recent runs,
/// enough to reach a recently-minted "CI failure" issue's run; an older run is
/// simply not in the scan and its issue stays open.
const RUNS_PAGE_LIMIT: u32 = 50;

/// Map a failed `fj actions runs` invocation onto a runs-list outcome, on the
/// same discriminator [`classify_fj_log_error`] uses: `fj` reports an HTTP
/// failure as `unexpected status code <code> <reason>`. Only `fj`'s own stderr
/// is quoted; it carries no token.
fn classify_fj_runs_error(stderr: &str, exit_code: i32) -> crate::forge_log::RunsListOutcome {
    use crate::forge_log::RunsListOutcome;
    let lower = stderr.to_ascii_lowercase();
    let detail = stderr
        .lines()
        .map(str::trim)
        .find(|l| !l.is_empty())
        .unwrap_or("no stderr")
        .to_string();
    if lower.contains("status code 401") {
        return RunsListOutcome::AuthDenied(401);
    }
    if lower.contains("status code 403") {
        return RunsListOutcome::AuthDenied(403);
    }
    if lower.contains("status code 404") || lower.contains("not found") {
        return RunsListOutcome::NotFound;
    }
    RunsListOutcome::Failed(format!("fj actions runs exited {exit_code}: {detail}"))
}

impl crate::forge_log::ActionRunsClient for FjForgeReads {
    fn list_runs(
        &self,
        host: &str,
        repo: &str,
        max_pages: u32,
        token: Option<&str>,
    ) -> crate::forge_log::RunsListOutcome {
        use crate::forge_log::RunsListOutcome;
        // One store for the whole scan; removed when this call returns.
        let creds = match FjCreds::create(host, token) {
            Ok(c) => c,
            Err(e) => return RunsListOutcome::Failed(e),
        };
        let envs = creds.envs();
        let limit = RUNS_PAGE_LIMIT.to_string();

        // Page until a short page (the last one) or the ceiling. An error or an
        // unparseable page is terminal only before anything was collected; once
        // some entries are in hand, paging stops and returns them (partial
        // coverage beats none for a poll).
        let mut all = Vec::new();
        for page in 1..=max_pages {
            let page = page.to_string();
            let args = [
                "--host", host, "actions", "runs", "--repo", repo, "--json", "--page", &page,
                "--limit", &limit,
            ];
            let out = match self.run_fj_read(&args, &envs) {
                Ok(out) => out,
                Err(e) => {
                    if !all.is_empty() {
                        break;
                    }
                    return RunsListOutcome::Failed(format!(
                        "running {} actions runs: {e}",
                        self.fj
                    ));
                }
            };
            if !out.ok {
                if !all.is_empty() {
                    break;
                }
                return classify_fj_runs_error(&out.stderr, out.exit_code);
            }
            let entries = match crate::forge_log::parse_runs_list_entries(&out.stdout) {
                Ok(e) => e,
                Err(e) => {
                    if !all.is_empty() {
                        break;
                    }
                    return RunsListOutcome::Failed(format!("parsing fj actions runs --json: {e}"));
                }
            };
            let short = entries.len() < RUNS_PAGE_LIMIT as usize;
            all.extend(entries);
            if short {
                break;
            }
        }
        RunsListOutcome::Resolved(all)
    }

    fn run_timing(
        &self,
        host: &str,
        repo: &str,
        run_number: i64,
        token: Option<&str>,
    ) -> std::result::Result<crate::forge_log::RunTiming, String> {
        let creds = FjCreds::create(host, token)?;
        // `--run-number` returns the ONE run, so this never pages.
        let run = run_number.to_string();
        let args = [
            "--host",
            host,
            "actions",
            "runs",
            "--repo",
            repo,
            "--json",
            "--run-number",
            &run,
        ];
        match self.run_fj_read(&args, &creds.envs()) {
            Ok(out) if out.ok => crate::forge_log::parse_run_timing(&out.stdout, run_number),
            Ok(out) => Err(format!(
                "fj actions runs exited {}: {}",
                out.exit_code,
                out.stderr
                    .lines()
                    .map(str::trim)
                    .find(|l| !l.is_empty())
                    .unwrap_or("no stderr")
            )),
            Err(e) => Err(format!("running {} actions runs: {e}", self.fj)),
        }
    }
}

impl crate::forge_log::RepoFileClient for FjForgeReads {
    fn read_file(
        &self,
        host: &str,
        repo: &str,
        path: &str,
        git_ref: &str,
        token: Option<&str>,
    ) -> std::result::Result<String, String> {
        let creds = FjCreds::create(host, token)?;
        // No `--json`: `fj repo file` writes the file's bytes to stdout
        // unchanged, so the YAML arrives as it is in the repo.
        let args = [
            "--host", host, "repo", "file", path, "--ref", git_ref, "--repo", repo,
        ];
        match self.run_fj_read(&args, &creds.envs()) {
            Ok(out) if out.ok => Ok(out.stdout),
            Ok(out) => Err(format!(
                "fj repo file exited {}: {}",
                out.exit_code,
                out.stderr
                    .lines()
                    .map(str::trim)
                    .find(|l| !l.is_empty())
                    .unwrap_or("no stderr")
            )),
            Err(e) => Err(format!("running {} repo file: {e}", self.fj)),
        }
    }
}

/// Test helper: a [`CommandRunner`] returning canned outcomes keyed by
/// `(binary, args)`, or a missing-binary error for configured binaries.
#[cfg(test)]
pub mod testutil {
    use super::*;
    use std::collections::{HashMap, VecDeque};
    use std::sync::Mutex;

    /// One recorded env injection: `(binary, [(name, value), ...])`.
    pub type EnvCall = (String, Vec<(String, String)>);

    #[derive(Default)]
    pub struct StubRunner {
        /// (binary, joined-args) -> outcome.
        responses: HashMap<String, CmdOutput>,
        /// (binary, joined-args) -> a queue of outcomes consumed in order, one
        /// per matching call, before falling through to `responses`.
        once: Mutex<HashMap<String, VecDeque<CmdOutput>>>,
        /// Binaries that should report as absent from PATH.
        missing: Vec<String>,
        /// (binary, joined-args prefix) -> outcome, matched when no exact
        /// `responses` entry does. For a call whose args end in dynamic text
        /// (the run-footer timestamp) that a test cannot predict
        /// exactly.
        prefix_responses: Vec<(String, CmdOutput)>,
        /// Records every (binary, args) invocation for assertions.
        pub calls: Mutex<Vec<String>>,
        /// Records the injected child env per invocation for assertions.
        pub envs: Mutex<Vec<EnvCall>>,
    }

    impl StubRunner {
        pub fn new() -> Self {
            Self::default()
        }

        fn key(binary: &str, args: &[&str]) -> String {
            format!("{binary} {}", args.join(" "))
        }

        /// Register a successful (exit 0) response for `binary args...`.
        pub fn ok(mut self, binary: &str, args: &[&str], stdout: &str) -> Self {
            self.responses.insert(
                Self::key(binary, args),
                CmdOutput {
                    ok: true,
                    stdout: stdout.to_string(),
                    stderr: String::new(),
                    exit_code: 0,
                },
            );
            self
        }

        /// Register a failing response (non-zero exit) for `binary args...`.
        pub fn fail(mut self, binary: &str, args: &[&str], exit_code: i32, stderr: &str) -> Self {
            self.responses.insert(
                Self::key(binary, args),
                CmdOutput {
                    ok: false,
                    stdout: String::new(),
                    stderr: stderr.to_string(),
                    exit_code,
                },
            );
            self
        }

        /// Register a failing response (non-zero exit) that wrote to BOTH streams,
        /// as a failing `pre-push` hook does: its test report on stdout, git's
        /// own banner on stderr.
        pub fn fail_with_stdout(
            mut self,
            binary: &str,
            args: &[&str],
            exit_code: i32,
            stdout: &str,
            stderr: &str,
        ) -> Self {
            self.responses.insert(
                Self::key(binary, args),
                CmdOutput {
                    ok: false,
                    stdout: stdout.to_string(),
                    stderr: stderr.to_string(),
                    exit_code,
                },
            );
            self
        }

        /// Register a failing response consumed by the FIRST call to
        /// `binary args...` only, so a test can model a call that fails once and
        /// succeeds on the retry (pair it with `ok` for the standing response).
        pub fn fail_once(self, binary: &str, args: &[&str], exit_code: i32, stderr: &str) -> Self {
            self.fail_times(binary, args, exit_code, stderr, 1)
        }

        /// Register a failing response consumed by the first `times` calls to
        /// `binary args...`, so a test can model a call that fails N times before
        /// succeeding on the retry that follows (pair it with `ok` for the
        /// standing response).
        pub fn fail_times(
            self,
            binary: &str,
            args: &[&str],
            exit_code: i32,
            stderr: &str,
            times: usize,
        ) -> Self {
            let out = CmdOutput {
                ok: false,
                stdout: String::new(),
                stderr: stderr.to_string(),
                exit_code,
            };
            self.once
                .lock()
                .unwrap()
                .entry(Self::key(binary, args))
                .or_default()
                .extend(std::iter::repeat_n(out, times));
            self
        }

        /// Mark `binary` as absent from PATH (every call to it -> CliNotFound).
        pub fn missing(mut self, binary: &str) -> Self {
            self.missing.push(binary.to_string());
            self
        }

        /// Register a successful (exit 0) response for any call whose
        /// `binary args...` starts with `prefix`, for a call whose trailing
        /// args carry dynamic text (e.g. a run-footer timestamp) a test
        /// cannot predict exactly. Checked only after an exact `ok`/`fail`
        /// match misses.
        pub fn ok_prefix(mut self, prefix: &str, stdout: &str) -> Self {
            self.prefix_responses.push((
                prefix.to_string(),
                CmdOutput {
                    ok: true,
                    stdout: stdout.to_string(),
                    stderr: String::new(),
                    exit_code: 0,
                },
            ));
            self
        }

        /// Register a failing response (non-zero exit) for any call whose
        /// `binary args...` starts with `prefix`. The `ok_prefix` counterpart
        /// for a call that must fail but whose trailing args carry dynamic
        /// text (randomized scratch-file names) a test cannot
        /// predict exactly. Checked only after an exact `ok`/`fail` match
        /// misses.
        pub fn fail_prefix(mut self, prefix: &str, exit_code: i32, stderr: &str) -> Self {
            self.prefix_responses.push((
                prefix.to_string(),
                CmdOutput {
                    ok: false,
                    stdout: String::new(),
                    stderr: stderr.to_string(),
                    exit_code,
                },
            ));
            self
        }

        fn lookup(&self, binary: &str, args: &[&str]) -> Result<CmdOutput> {
            let key = Self::key(binary, args);
            self.calls.lock().unwrap().push(key.clone());
            if self.missing.iter().any(|b| b == binary) {
                return Err(Error::CliNotFound {
                    binary: binary.to_string(),
                });
            }
            if let Some(out) = self
                .once
                .lock()
                .unwrap()
                .get_mut(&key)
                .and_then(VecDeque::pop_front)
            {
                return Ok(out);
            }
            if let Some(out) = self.responses.get(&key).cloned() {
                return Ok(out);
            }
            if let Some((_, out)) = self
                .prefix_responses
                .iter()
                .find(|(p, _)| key.starts_with(p))
            {
                return Ok(out.clone());
            }
            Err(Error::Other(anyhow::anyhow!(
                "StubRunner: no canned response for `{key}`"
            )))
        }
    }

    impl CommandRunner for StubRunner {
        fn run_in_env(
            &self,
            _dir: Option<&Path>,
            binary: &str,
            args: &[&str],
            envs: &[(&str, &str)],
        ) -> Result<CmdOutput> {
            self.envs.lock().unwrap().push((
                binary.to_string(),
                envs.iter()
                    .map(|(k, v)| (k.to_string(), v.to_string()))
                    .collect(),
            ));
            self.lookup(binary, args)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::testutil::StubRunner;
    use super::*;
    use crate::action::PrStrategy;
    use std::sync::Mutex;

    fn backend(runner: StubRunner) -> CliBackend {
        CliBackend::new(Arc::new(runner))
    }

    /// A real git failure inside `resolve_feature_branch` (not the
    /// deliberate "no branch ahead of base" finding) must propagate as
    /// `Err` from `final_push` instead of degrading to `Ok(None)`: SPEC-3.3.10.
    #[test]
    fn final_push_propagates_a_real_git_failure_instead_of_degrading_to_noop() {
        let runner = StubRunner::new().fail(
            "git",
            &["rev-parse", "--abbrev-ref", "origin/HEAD"],
            128,
            "fatal: not a git repository",
        );
        let b = backend(runner);
        let err = b
            .final_push(Path::new("/tmp/wd"), "dev.a8n.run")
            .unwrap_err();
        assert!(format!("{err}").contains("not a git repository"));
    }

    /// Same bug class as `final_push_propagates_a_real_git_failure_instead_of_degrading_to_noop`:
    /// a real git failure inside `resolve_feature_branch` must propagate as
    /// `Err` from `checkpoint_push` instead of degrading to `Ok(None)`.
    #[test]
    fn checkpoint_push_propagates_a_real_git_failure_instead_of_degrading_to_noop() {
        let runner = StubRunner::new().fail(
            "git",
            &["rev-parse", "--abbrev-ref", "origin/HEAD"],
            128,
            "fatal: not a git repository",
        );
        let b = backend(runner);
        let err = b
            .checkpoint_push(
                Path::new("/tmp/wd"),
                "dev.a8n.run",
                None,
                "MX-16",
                None,
                None,
            )
            .unwrap_err();
        assert!(format!("{err}").contains("not a git repository"));
    }

    /// Same bug class as `final_push_propagates_a_real_git_failure_instead_of_degrading_to_noop`:
    /// a real git failure inside `resolve_feature_branch` must propagate as
    /// `Err` from `scan_tracker_refs` instead of degrading to `Ok(Vec::new())`,
    /// bypassing the fail-closed tracker-key safety gate.
    #[test]
    fn scan_tracker_refs_propagates_a_real_git_failure_instead_of_degrading_to_empty() {
        let runner = StubRunner::new().fail(
            "git",
            &["rev-parse", "--abbrev-ref", "origin/HEAD"],
            128,
            "fatal: not a git repository",
        );
        let b = backend(runner);
        let err = b.scan_tracker_refs(Path::new("/tmp/wd"), None).unwrap_err();
        assert!(format!("{err}").contains("not a git repository"));
    }

    /// No local branch is ahead of base: `final_push` degrades to a clean
    /// no-op without attempting a push.
    #[test]
    fn final_push_is_a_noop_when_no_branch_is_ahead_of_base() {
        let runner = StubRunner::new()
            .ok(
                "git",
                &["rev-parse", "--abbrev-ref", "origin/HEAD"],
                "origin/main",
            )
            .ok(
                "git",
                &["for-each-ref", "--format=%(refname:short)", "refs/heads/"],
                "main\n",
            );
        let b = backend(runner);
        let report = b.final_push(Path::new("/tmp/wd"), "dev.a8n.run").unwrap();
        assert!(report.is_none());
    }

    #[test]
    fn glob_match_exact_and_wildcards() {
        assert!(glob_match("main", "main"));
        assert!(!glob_match("main", "develop"));
        assert!(glob_match("release/*", "release/1.0"));
        assert!(!glob_match("release/*", "main"));
        assert!(glob_match("*-stable", "v2-stable"));
        assert!(glob_match("rel-?-x", "rel-1-x"));
        assert!(!glob_match("rel-?-x", "rel-12-x"));
        assert!(glob_match("*", "anything"));
        assert!(glob_match("*", ""));
    }

    #[test]
    fn branch_requires_up_to_date_matches_exact_then_glob_then_default_false() {
        let json = r#"[
            {"rule_name": "release/*", "block_on_outdated_branch": true},
            {"rule_name": "main", "block_on_outdated_branch": false}
        ]"#;
        let args = [
            "--host",
            "dev.example.org",
            "repo",
            "branch-protection",
            "acme/widgets",
            "list",
            "--json",
        ];
        let b = CliBackend::new(Arc::new(StubRunner::new().ok("fj", &args, json)));
        assert_eq!(
            b.branch_requires_up_to_date("dev.example.org", "acme/widgets", "main")
                .unwrap(),
            Some(false),
            "exact match wins"
        );
        assert_eq!(
            b.branch_requires_up_to_date("dev.example.org", "acme/widgets", "release/1.0")
                .unwrap(),
            Some(true),
            "glob match used when no exact rule"
        );
        assert_eq!(
            b.branch_requires_up_to_date("dev.example.org", "acme/widgets", "develop")
                .unwrap(),
            Some(false),
            "no matching rule defaults to false"
        );
    }

    #[test]
    fn branch_requires_up_to_date_surfaces_read_failures() {
        let b = CliBackend::new(Arc::new(StubRunner::new()));
        let err = b
            .branch_requires_up_to_date("dev.example.org", "acme/widgets", "main")
            .unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("acme/widgets"));
        assert!(msg.contains("main"));
    }

    #[test]
    fn list_queued_parses_json_array() {
        let json = r#"[{"idReadable":"MX-16","summary":"x"},{"idReadable":"MX-17"}]"#;
        let b = backend(StubRunner::new().ok(
            "yt",
            &["list", "--query=AI Agent: Queued", "--json"],
            json,
        ));
        let issues = b.list_queued("AI Agent: Queued").unwrap();
        assert_eq!(issues.len(), 2);
        assert_eq!(issues[0]["idReadable"], "MX-16");
    }

    /// `issue_links` flattens the `yt issue inspect --json` `links`
    /// array into one row per linked target, carrying each entry's resolved
    /// `direction` / `verb` and each target's nullable `resolved`. A
    /// resolved target keeps its epoch-ms timestamp; an unresolved one (the key
    /// omitted) maps to `None`. Empty `issues` arrays contribute no rows.
    #[test]
    fn issue_links_parses_direction_verb_resolved() {
        let json = r#"{
          "issue": {"idReadable": "PROJ-31"},
          "links": [
            {"direction": "BOTH", "verb": "relates to", "issues": []},
            {"direction": "INWARD", "verb": "depends on",
             "issues": [{"idReadable": "PROJ-30", "summary": "x"}]},
            {"direction": "OUTWARD", "verb": "is required for",
             "issues": [{"idReadable": "PROJ-32", "resolved": 1780049281523}]},
            {"direction": "OUTWARD", "verb": "parent for",
             "issues": [{"idReadable": "PROJ-40"}]}
          ]
        }"#;
        let b =
            backend(StubRunner::new().ok("yt", &["issue", "inspect", "PROJ-31", "--json"], json));
        let links = b.issue_links("PROJ-31").unwrap();
        assert_eq!(links.len(), 3, "empty issues array contributes no row");

        let dep = links.iter().find(|l| l.target == "PROJ-30").unwrap();
        assert_eq!(dep.direction, crate::provider::LinkDirection::Inward);
        assert_eq!(dep.verb, "depends on");
        assert_eq!(dep.resolved, None, "resolved key omitted => unmet");

        let req = links.iter().find(|l| l.target == "PROJ-32").unwrap();
        assert_eq!(req.direction, crate::provider::LinkDirection::Outward);
        assert_eq!(req.verb, "is required for");
        assert_eq!(req.resolved, Some(1780049281523));

        let child = links.iter().find(|l| l.target == "PROJ-40").unwrap();
        assert_eq!(child.verb, "parent for");
        assert_eq!(child.resolved, None);
    }

    #[test]
    fn list_queued_malformed_json_is_typed_parse_error() {
        let b = backend(StubRunner::new().ok("yt", &["list", "--query=q", "--json"], "not json"));
        match b.list_queued("q").unwrap_err() {
            Error::CliParse {
                binary, context, ..
            } => {
                assert_eq!(binary, "yt");
                assert!(context.contains("yt list"), "got {context}");
            }
            other => panic!("expected CliParse, got {other:?}"),
        }
    }

    /// The link is source-first and the type is always passed
    /// explicitly, since `yt issue link` defaults `--type` to `relates`.
    #[test]
    fn link_issue_passes_the_type_explicitly() {
        let b = backend(StubRunner::new().ok(
            "yt",
            &[
                "issue",
                "link",
                "PROJ-230",
                "PROJ-100",
                "--type",
                "subtask of",
            ],
            "",
        ));
        b.link_issue("PROJ-230", "subtask of", "PROJ-100").unwrap();
    }

    /// `--create` so a tag not yet present on the instance is created rather
    /// than failing the write.
    #[test]
    fn add_tag_creates_a_missing_tag() {
        let b = backend(StubRunner::new().ok(
            "yt",
            &["issue", "tag", "add", "PROJ-373", "Needs-Info", "--create"],
            "",
        ));
        b.add_tag("PROJ-373", "Needs-Info").unwrap();
    }

    #[test]
    fn issue_tags_parses_tag_names() {
        let b = backend(StubRunner::new().ok(
            "yt",
            &["issue", "tag", "list", "AUD-7", "--json"],
            r#"[{"id": "6-1", "name": "Audit-Rust"}, {"id": "6-2", "name": "Needs-Info"}]"#,
        ));
        assert_eq!(
            b.issue_tags("AUD-7").unwrap(),
            vec!["Audit-Rust".to_string(), "Needs-Info".to_string()]
        );
    }

    #[test]
    fn get_field_trims_stdout() {
        let b = backend(StubRunner::new().ok(
            "yt",
            &["issue", "get-field", "MX-16", "AI Agent"],
            "Queued\n",
        ));
        assert_eq!(b.get_field("MX-16", "AI Agent").unwrap(), "Queued");
    }

    #[test]
    fn get_estimation_minutes_parses_raw_minutes() {
        let b = backend(StubRunner::new().ok(
            "yt",
            &["issue", "get-field", "MX-16", "Estimation", "--json"],
            r#"{"field":"Estimation","value":"2h","type":"PeriodValue","raw":{"presentation":"2h","minutes":120,"$type":"PeriodValue"}}"#,
        ));
        assert_eq!(b.get_estimation_minutes("MX-16").unwrap(), Some(120));
    }

    #[test]
    fn get_estimation_minutes_is_none_when_unset() {
        let b = backend(StubRunner::new().ok(
            "yt",
            &["issue", "get-field", "MX-16", "Estimation", "--json"],
            r#"{"field":"Estimation","value":null,"type":"","raw":null}"#,
        ));
        assert_eq!(b.get_estimation_minutes("MX-16").unwrap(), None);
    }

    /// A captured `yt issue history --json --category CustomFieldCategory`
    /// sample: an `Estimation` change (a bare number, not an
    /// enum array, so it must never match), two `AI Agent` changes TO
    /// `Working` at different timestamps, and a later `AI Agent` change away
    /// from `Working`. `field_changed_at` must pick the NEWER of the two
    /// matching entries, not the first or last in the array.
    const HISTORY_SAMPLE: &str = r#"[
        {
            "id": "0-0.9-1",
            "timestamp": 1000,
            "field": { "name": "Estimation" },
            "added": 60,
            "removed": null
        },
        {
            "id": "0-0.9-2",
            "timestamp": 2000,
            "field": { "name": "AI Agent" },
            "added": [{ "name": "Working", "id": "92-82" }],
            "removed": [{ "name": "Queued", "id": "92-81" }]
        },
        {
            "id": "0-0.9-3",
            "timestamp": 5000,
            "field": { "name": "AI Agent" },
            "added": [{ "name": "Queued", "id": "92-81" }],
            "removed": [{ "name": "Working", "id": "92-82" }]
        },
        {
            "id": "0-0.9-4",
            "timestamp": 4000,
            "field": { "name": "AI Agent" },
            "added": [{ "name": "Working", "id": "92-82" }],
            "removed": [{ "name": "Queued", "id": "92-81" }]
        }
    ]"#;

    #[test]
    fn field_changed_at_picks_the_newest_matching_entry() {
        let b = backend(StubRunner::new().ok(
            "yt",
            &[
                "issue",
                "history",
                "MX-16",
                "--json",
                "--category",
                "CustomFieldCategory",
            ],
            HISTORY_SAMPLE,
        ));
        let got = b
            .field_changed_at("MX-16", "AI Agent", "Working")
            .unwrap()
            .expect("a matching entry exists");
        assert_eq!(
            got.timestamp_millis(),
            4000,
            "must pick timestamp 4000, not 2000 (older) or 5000 (a different value)"
        );
    }

    #[test]
    fn field_changed_at_is_none_with_no_matching_entry() {
        let b = backend(StubRunner::new().ok(
            "yt",
            &[
                "issue",
                "history",
                "MX-16",
                "--json",
                "--category",
                "CustomFieldCategory",
            ],
            HISTORY_SAMPLE,
        ));
        assert_eq!(
            b.field_changed_at("MX-16", "AI Agent", "Needs Review")
                .unwrap(),
            None
        );
    }

    #[test]
    fn nonzero_exit_is_typed_cli_failure() {
        let b = backend(StubRunner::new().fail(
            "yt",
            &["issue", "set-field", "MX-16", "AI Agent", "Working"],
            2,
            "boom",
        ));
        match b.set_field("MX-16", "AI Agent", "Working").unwrap_err() {
            Error::CliFailed {
                binary,
                exit_code,
                stderr,
                ..
            } => {
                assert_eq!(binary, "yt");
                assert_eq!(exit_code, 2);
                assert_eq!(stderr, "boom");
            }
            other => panic!("expected CliFailed, got {other:?}"),
        }
    }

    #[test]
    fn missing_binary_is_typed_not_found() {
        let b = backend(StubRunner::new().missing("yt"));
        match b.get_field("MX-16", "State").unwrap_err() {
            Error::CliNotFound { binary } => assert_eq!(binary, "yt"),
            other => panic!("expected CliNotFound, got {other:?}"),
        }
    }

    #[test]
    fn resolve_vcs_builds_repo() {
        let json = r#"[{"serverUrl":"https://dev.a8n.run/","path":"contoso/claude-run"}]"#;
        let b = backend(StubRunner::new().ok(
            "yt",
            &["project", "vcs", "list", "MX", "--enabled-only", "--json"],
            json,
        ));
        let repo = b.resolve_vcs("MX").unwrap();
        assert_eq!(repo.repo_host, "https://dev.a8n.run");
        assert_eq!(repo.repo_path, "contoso/claude-run");
        assert_eq!(repo.clone_url, "https://dev.a8n.run/contoso/claude-run.git");
    }

    #[test]
    fn resolve_vcs_empty_is_no_integration() {
        let b = backend(StubRunner::new().ok(
            "yt",
            &["project", "vcs", "list", "MX", "--enabled-only", "--json"],
            "[]",
        ));
        match b.resolve_vcs("MX").unwrap_err() {
            Error::NoVcsIntegration(key) => assert_eq!(key, "MX"),
            other => panic!("expected NoVcsIntegration, got {other:?}"),
        }
    }

    #[test]
    fn resolve_vcs_failure_runs_identity_diagnostics() {
        // A VCS probe failure (the `project 'VS' not found` shape)
        // triggers the one-shot identity probe: `yt user me` and `yt project
        // list --json`, both with the same injected env, so the journal can
        // separate a permissions gap from a wrong instance. The original
        // CliFailed is still propagated unchanged.
        let runner = Arc::new(
            StubRunner::new()
                .fail(
                    "yt",
                    &["project", "vcs", "list", "VS", "--enabled-only", "--json"],
                    1,
                    "project 'VS' not found",
                )
                .ok("yt", &["user", "me"], "minted-bot @ https://yt.example.com")
                .ok(
                    "yt",
                    &["project", "list", "--json"],
                    r#"[{"shortName":"CLAUDE","archived":false},{"shortName":"FJ","archived":false}]"#,
                ),
        );
        let b = CliBackend::new(runner.clone());
        match b.resolve_vcs("VS").unwrap_err() {
            Error::CliFailed { binary, stderr, .. } => {
                assert_eq!(binary, "yt");
                assert!(stderr.contains("not found"), "{stderr}");
            }
            other => panic!("expected CliFailed, got {other:?}"),
        }
        let calls = runner.calls.lock().unwrap();
        assert!(
            calls.iter().any(|c| c == "yt user me"),
            "identity probe must run `yt user me`: {calls:?}"
        );
        assert!(
            calls.iter().any(|c| c == "yt project list --json"),
            "identity probe must list visible projects: {calls:?}"
        );
    }

    #[test]
    fn resolve_vcs_success_skips_identity_diagnostics() {
        // The identity probe is a failure-only diagnostic: a successful probe
        // must not spend two extra `yt` calls.
        let json = r#"[{"serverUrl":"https://dev.a8n.run/","path":"contoso/claude-run"}]"#;
        let runner = Arc::new(StubRunner::new().ok(
            "yt",
            &["project", "vcs", "list", "MX", "--enabled-only", "--json"],
            json,
        ));
        let b = CliBackend::new(runner.clone());
        b.resolve_vcs("MX").unwrap();
        let calls = runner.calls.lock().unwrap();
        assert!(
            !calls.iter().any(|c| c == "yt user me"),
            "no identity probe on success: {calls:?}"
        );
        assert!(
            !calls.iter().any(|c| c == "yt project list --json"),
            "no identity probe on success: {calls:?}"
        );
    }

    #[test]
    fn identity_probe_reuses_injected_yt_env() {
        // The diagnostic sub-probes must carry the SAME injected env
        // as the failing call, so the logged identity belongs to the daemon's
        // minted token, not host auth.
        let runner = Arc::new(
            StubRunner::new()
                .fail(
                    "yt",
                    &["project", "vcs", "list", "VS", "--enabled-only", "--json"],
                    1,
                    "project 'VS' not found",
                )
                .ok("yt", &["user", "me"], "bot")
                .ok("yt", &["project", "list", "--json"], "[]"),
        );
        let b = CliBackend::new(runner.clone()).with_yt_env(vec![(
            "YOUTRACK_CLI_CONFIG".to_string(),
            "/tmp/creds/yt-config.yml".to_string(),
        )]);
        let _ = b.resolve_vcs("VS").unwrap_err();
        let envs = runner.envs.lock().unwrap();
        // Every recorded yt invocation (probe + both sub-probes) saw the config.
        let yt_calls: Vec<_> = envs.iter().filter(|(bin, _)| bin == "yt").collect();
        assert_eq!(yt_calls.len(), 3, "{yt_calls:?}");
        for (_, env) in yt_calls {
            assert!(
                env.iter()
                    .any(|(k, v)| k == "YOUTRACK_CLI_CONFIG" && v == "/tmp/creds/yt-config.yml"),
                "sub-probe lost the injected env: {env:?}"
            );
        }
    }

    #[test]
    fn yt_base_url_reads_url_never_token() {
        // Base URL is extracted from the config's `url:` line only;
        // the `token:` line is never read into the returned value, so the
        // failure-path log can carry the base URL without exposing the secret.
        let dir = tempfile::tempdir().unwrap();
        let cfg = dir.path().join("yt-config.yml");
        std::fs::write(
            &cfg,
            "url: https://yt.example.com\ntoken: perm:SUPER-SECRET\n",
        )
        .unwrap();
        let b = CliBackend::new(Arc::new(StubRunner::new())).with_yt_env(vec![(
            "YOUTRACK_CLI_CONFIG".to_string(),
            cfg.to_string_lossy().into_owned(),
        )]);
        assert_eq!(b.yt_base_url().as_deref(), Some("https://yt.example.com"));
        assert_eq!(
            b.yt_config_path().as_deref(),
            Some(cfg.to_string_lossy().as_ref())
        );
        // Host-auth fallback (no injected config) yields no base URL. This
        // reads the AMBIENT `YOUTRACK_CLI_CONFIG` env var (see
        // `yt_config_path`), which a host or container running the daemon's
        // own service login (`service_auth::export_yt_config_env`) may have
        // set for the whole test process, so save and restore it
        // around the assertion rather than trusting the ambient env is clean.
        let prior = std::env::var(crate::service_auth::YT_CONFIG_ENV).ok();
        std::env::remove_var(crate::service_auth::YT_CONFIG_ENV);
        let host_auth = CliBackend::new(Arc::new(StubRunner::new()));
        assert_eq!(host_auth.yt_base_url(), None);
        assert_eq!(host_auth.yt_config_path(), None);
        match prior {
            Some(v) => std::env::set_var(crate::service_auth::YT_CONFIG_ENV, v),
            None => std::env::remove_var(crate::service_auth::YT_CONFIG_ENV),
        }
    }

    #[test]
    fn vcs_repo_map_flattens_skips_archived_and_tolerates_a_failing_project() {
        // List projects, skip the archived one, flatten each live
        // project's enabled processors, and degrade a failing per-project `vcs`
        // call to a skip (not a hard error).
        let projects = r#"[
            {"shortName":"CLAUDE","archived":false},
            {"shortName":"OLD","archived":true},
            {"shortName":"FJ","archived":false},
            {"shortName":"BROKEN","archived":false}
        ]"#;
        let runner = StubRunner::new()
            .ok("yt", &["project", "list", "--json"], projects)
            .ok(
                "yt",
                &[
                    "project",
                    "vcs",
                    "list",
                    "CLAUDE",
                    "--enabled-only",
                    "--json",
                ],
                r#"[{"serverUrl":"https://dev.a8n.run","path":"contoso/claude-run"}]"#,
            )
            .ok(
                "yt",
                &["project", "vcs", "list", "FJ", "--enabled-only", "--json"],
                r#"[{"serverUrl":"https://dev.a8n.run","path":"fabrikam/forgejo-cli"}]"#,
            )
            .fail(
                "yt",
                &[
                    "project",
                    "vcs",
                    "list",
                    "BROKEN",
                    "--enabled-only",
                    "--json",
                ],
                1,
                "boom",
            );
        let b = backend(runner);
        let map = b.vcs_repo_map().unwrap();
        // The archived project is never queried; the broken one is skipped.
        assert_eq!(map.len(), 2, "{map:?}");
        assert!(map.iter().any(|e| e.project_key == "CLAUDE"
            && e.path == "contoso/claude-run"
            && e.server_url == "https://dev.a8n.run"));
        assert!(map
            .iter()
            .any(|e| e.project_key == "FJ" && e.path == "fabrikam/forgejo-cli"));
        assert!(!map.iter().any(|e| e.project_key == "BROKEN"));
    }

    #[test]
    fn create_pr_agit_strategy_parses_number() {
        // `pr_strategy: agit` invokes `fj pr create -aA` as before.
        // With exactly one branch ahead of base the guard passes and
        // the AGit call is unchanged.
        let runner = Arc::new(with_branch_resolution(
            StubRunner::new()
                .ok(
                    "fj",
                    &["--host", "dev.a8n.run", "pr", "create", "-aA", "--json"],
                    r#"{"number":42,"html_url":"https://dev.a8n.run/n/c/pulls/42"}"#,
                )
                .ok("git", &["log", "-1", "--format=%s", "HEAD"], "fix: x\n")
                .ok(
                    "git",
                    &["log", "-1", "--format=%b", "HEAD"],
                    "work\n\n#PROJ-1\n",
                ),
            "origin/main",
            &["main", "fix/x"],
            &[("fix/x", "aaa\n")],
        ));
        let b = CliBackend::new(runner.clone());
        let pr = b
            .create_pr(Path::new("/tmp/x"), "dev.a8n.run", PrStrategy::Agit)
            .unwrap();
        assert_eq!(pr.number, Some(42));
        assert_eq!(pr.url, "https://dev.a8n.run/n/c/pulls/42");
        // The AGit path issues exactly `-aA --json` and never pushes a branch.
        let calls = runner.calls.lock().unwrap();
        let fj_calls: Vec<&String> = calls.iter().filter(|c| c.starts_with("fj ")).collect();
        assert_eq!(
            fj_calls,
            vec!["fj --host dev.a8n.run pr create -aA --json"],
            "{calls:?}"
        );
        assert!(
            !calls.iter().any(|c| c.starts_with("git push")),
            "agit must not push a branch: {calls:?}"
        );
    }

    /// Register the git plumbing calls the resolve-by-name step performs
    /// before the push: `origin/HEAD` -> base, `for-each-ref` lists local
    /// branches, and one `rev-list <base>..<branch>` per non-base branch. The
    /// caller passes the branch listing and, per branch, whether it is ahead.
    fn with_branch_resolution(
        runner: StubRunner,
        base_ref: &str,
        branches: &[&str],
        ahead: &[(&str, &str)],
    ) -> StubRunner {
        let base_branch = base_ref.strip_prefix("origin/").unwrap_or(base_ref);
        let listing = branches.join("\n");
        let mut r = runner
            .ok(
                "git",
                &["rev-parse", "--abbrev-ref", "origin/HEAD"],
                base_ref,
            )
            .ok(
                "git",
                &["for-each-ref", "--format=%(refname:short)", "refs/heads/"],
                &listing,
            );
        for b in branches {
            if *b == base_branch {
                continue;
            }
            let range = format!("{base_ref}..{b}");
            let out = ahead
                .iter()
                .find(|(name, _)| name == b)
                .map(|(_, sha)| *sha)
                .unwrap_or("");
            r = r.ok("git", &["rev-list", range.as_str()], out);
        }
        r
    }

    /// Register the pre-push idempotency plumbing `create_pr_branch`
    /// runs after resolving the branch: the origin remote URL (parsed to
    /// `owner/repo`), the local branch SHA, and the remote branch state.
    /// `ls_remote` is the `git ls-remote --heads` stdout to return (empty string
    /// = branch absent on the remote; a `"<sha>\tref"` line = present at `<sha>`).
    fn with_remote_state(
        runner: StubRunner,
        branch: &str,
        local_sha: &str,
        ls_remote: &str,
    ) -> StubRunner {
        runner
            .ok(
                "git",
                &["remote", "get-url", "origin"],
                "https://dev.a8n.run/contoso/claude-run.git",
            )
            .ok("git", &["rev-parse", branch], local_sha)
            .ok(
                "git",
                &["ls-remote", "--heads", "origin", branch],
                ls_remote,
            )
    }

    /// The argv of the open-PR lookup the branch path issues against
    /// `contoso/claude-run` (the repo `with_remote_state`'s origin URL parses
    /// to).
    const OPEN_PR_SEARCH: [&str; 9] = [
        "--host",
        "dev.a8n.run",
        "pr",
        "search",
        "--repo",
        "contoso/claude-run",
        "--state",
        "open",
        "--json",
    ];

    /// The `fj pr search` open-PR lookup the branch path issues.
    /// `prs_json` is the bare JSON array of PRs to return (`"[]"` = no open
    /// PRs); this wraps it in the `{"total_count", "pull_requests"}` envelope
    /// `fj` 0.17.1 actually emits.
    fn with_open_pr_search(runner: StubRunner, prs_json: &str) -> StubRunner {
        let wrapped = format!(r#"{{"total_count":0,"pull_requests":{prs_json}}}"#);
        runner.ok("fj", &OPEN_PR_SEARCH, &wrapped)
    }

    /// The same lookup, failing the way a token without the issue
    /// scope does (`fj pr search` 403s while `pr create` still works).
    fn with_failed_open_pr_search(runner: StubRunner) -> StubRunner {
        runner.fail(
            "fj",
            &OPEN_PR_SEARCH,
            1,
            "Error: unexpected status code 403 Forbidden",
        )
    }

    /// Register the `git rev-parse --absolute-git-dir` lookup
    /// `find_or_create_pr` issues before writing the PR body scratch file, and
    /// return the scratch directory (`<git-dir>/claude-run`) the body file
    /// lands in, so a test can compute the exact `--body-file` argument and
    /// existence check.
    fn with_git_dir_scratch(runner: StubRunner, wd: &std::path::Path) -> (StubRunner, PathBuf) {
        let git_dir = wd.join(".git");
        let r = runner.ok(
            "git",
            &["rev-parse", "--absolute-git-dir"],
            &git_dir.to_string_lossy(),
        );
        (r, git_dir.join("claude-run"))
    }

    #[test]
    fn create_pr_branch_strategy_pushes_branch_and_creates_via_api() {
        // Default strategy: `pr_strategy: branch` pushes a real server branch
        // with the git CLI and opens the PR over the API, deriving title/body
        // from the head commit. `-aA` is never invoked. The branch is
        // resolved by name and pushed as `<branch>:<branch>` with an explicit
        // `--head`.
        let wd = tempfile::tempdir().unwrap();
        let runner = with_branch_resolution(
            StubRunner::new(),
            "origin/main",
            &["main", "feat/x"],
            &[("feat/x", "abc123\n")],
        );
        // Remote branch absent -> unchanged happy path (push +
        // create). No open PR yet, so find-or-create falls through to create.
        let runner = with_remote_state(runner, "feat/x", "abc123", "");
        let runner = with_open_pr_search(runner, "[]")
            .ok(
                "git",
                &[
                    "push",
                    "--no-verify",
                    "--set-upstream",
                    "origin",
                    "feat/x:feat/x",
                ],
                "",
            )
            .ok(
                "git",
                &["log", "-1", "--format=%s", "feat/x"],
                "feat(x): do the thing\n",
            )
            .ok(
                "git",
                &["log", "-1", "--format=%b", "feat/x"],
                "Body of the commit.\n\n#MX-16\n",
            );
        let (runner, scratch) = with_git_dir_scratch(runner, wd.path());
        let body_path = scratch.join(".claude-run-pr-body.md");
        let body_path_str = body_path.to_string_lossy().to_string();
        let runner = runner.ok(
            "fj",
            &[
                "--host",
                "dev.a8n.run",
                "pr",
                "create",
                "feat(x): do the thing",
                "--body-file",
                body_path_str.as_str(),
                "--head",
                "feat/x",
                "--json",
            ],
            r#"{"number":77,"html_url":"https://dev.a8n.run/n/c/pulls/77"}"#,
        );
        let runner = Arc::new(runner);
        let b = CliBackend::new(runner.clone());
        let pr = b
            .create_pr(wd.path(), "dev.a8n.run", PrStrategy::Branch)
            .unwrap();
        assert_eq!(pr.number, Some(77));
        assert_eq!(pr.url, "https://dev.a8n.run/n/c/pulls/77");
        // The body file is cleaned up after the create.
        assert!(!body_path.exists());
        let calls = runner.calls.lock().unwrap();
        assert!(
            calls
                .iter()
                .any(|c| c == "git push --no-verify --set-upstream origin feat/x:feat/x"),
            "{calls:?}"
        );
        // Never push the ambient HEAD; always the resolved branch by name.
        assert!(
            !calls
                .iter()
                .any(|c| c == "git push --set-upstream origin HEAD"),
            "must not push HEAD: {calls:?}"
        );
        assert!(
            !calls.iter().any(|c| c.contains("-aA")),
            "branch strategy must never invoke -aA: {calls:?}"
        );
    }

    #[test]
    fn create_pr_branch_absent_posts_initial_push_comment() {
        // A brand-new branch (remote absent) posts an
        // `initial push (PR opened)` comment naming the issue key and the
        // commit range, after the push and PR create both succeed.
        let wd = tempfile::tempdir().unwrap();
        let runner = with_branch_resolution(
            StubRunner::new(),
            "origin/main",
            &["main", "feat/x"],
            &[("feat/x", "abc123\n")],
        );
        let runner = with_remote_state(runner, "feat/x", "abc123", "");
        let runner = with_open_pr_search(runner, "[]")
            .ok(
                "git",
                &[
                    "push",
                    "--no-verify",
                    "--set-upstream",
                    "origin",
                    "feat/x:feat/x",
                ],
                "",
            )
            .ok(
                "git",
                &["log", "-1", "--format=%s", "feat/x"],
                "feat(x): do the thing\n",
            )
            .ok(
                "git",
                &["log", "-1", "--format=%b", "feat/x"],
                "Body of the commit.\n\n#MX-16\n",
            )
            .ok(
                "git",
                &["log", "-1", "--format=%B", "feat/x"],
                "feat(x): do the thing\n\nBody of the commit.\n\n#MX-16\n",
            )
            .ok(
                "git",
                &["log", "--format=%s", "origin/main..abc123"],
                "feat(x): do the thing\n",
            );
        let (runner, scratch) = with_git_dir_scratch(runner, wd.path());
        let body_path_str = scratch
            .join(".claude-run-pr-body.md")
            .to_string_lossy()
            .to_string();
        let runner = runner
            .ok(
                "fj",
                &[
                    "--host",
                    "dev.a8n.run",
                    "pr",
                    "create",
                    "feat(x): do the thing",
                    "--body-file",
                    body_path_str.as_str(),
                    "--head",
                    "feat/x",
                    "--json",
                ],
                r#"{"number":77,"html_url":"https://dev.a8n.run/n/c/pulls/77"}"#,
            )
            .ok_prefix(
                "fj --host dev.a8n.run pr comment contoso/claude-run#77 --body-file",
                "",
            );
        let runner = Arc::new(runner);
        let b = CliBackend::new(runner.clone());
        let pr = b
            .create_pr(wd.path(), "dev.a8n.run", PrStrategy::Branch)
            .unwrap();
        assert_eq!(pr.number, Some(77));
        assert_eq!(pr.push_comment_failure, None);
        let calls = runner.calls.lock().unwrap();
        assert!(
            calls
                .iter()
                .any(|c| c.starts_with("fj --host dev.a8n.run pr comment contoso/claude-run#77")),
            "must post a push comment on the newly created PR: {calls:?}"
        );
    }

    #[test]
    fn create_pr_branch_fast_forward_posts_resumed_run_push_comment() {
        // A fast-forward push onto an already-remote branch
        // posts a `resumed-run push` comment, not `initial push`.
        let wd = tempfile::tempdir().unwrap();
        let runner = with_branch_resolution(
            StubRunner::new(),
            "origin/main",
            &["main", "feat/x"],
            &[("feat/x", "newsha\n")],
        );
        let runner = with_remote_state(runner, "feat/x", "newsha", "oldsha\trefs/heads/feat/x\n");
        let runner = with_open_pr_search(runner, "[]")
            .ok(
                "git",
                &[
                    "fetch",
                    "origin",
                    "refs/heads/feat/x:refs/remotes/origin/feat/x",
                ],
                "",
            )
            .ok(
                "git",
                &["merge-base", "--is-ancestor", "oldsha", "newsha"],
                "",
            )
            .ok(
                "git",
                &[
                    "push",
                    "--no-verify",
                    "--set-upstream",
                    "origin",
                    "feat/x:feat/x",
                ],
                "",
            )
            .ok(
                "git",
                &["log", "-1", "--format=%s", "feat/x"],
                "feat(x): more work\n",
            )
            .ok(
                "git",
                &["log", "-1", "--format=%b", "feat/x"],
                "#PROJ-170\n",
            )
            .ok(
                "git",
                &["log", "-1", "--format=%B", "feat/x"],
                "#PROJ-170\n",
            )
            .ok(
                "git",
                &["log", "--format=%s", "oldsha..newsha"],
                "feat(x): more work\n",
            );
        let (runner, scratch) = with_git_dir_scratch(runner, wd.path());
        let body_path_str = scratch
            .join(".claude-run-pr-body.md")
            .to_string_lossy()
            .to_string();
        let runner = runner
            .ok(
                "fj",
                &[
                    "--host",
                    "dev.a8n.run",
                    "pr",
                    "create",
                    "feat(x): more work",
                    "--body-file",
                    body_path_str.as_str(),
                    "--head",
                    "feat/x",
                    "--json",
                ],
                r#"{"number":90,"html_url":"https://dev.a8n.run/n/c/pulls/90"}"#,
            )
            .ok_prefix(
                "fj --host dev.a8n.run pr comment contoso/claude-run#90 --body-file",
                "",
            );
        let runner = Arc::new(runner);
        let b = CliBackend::new(runner.clone());
        let pr = b
            .create_pr(wd.path(), "dev.a8n.run", PrStrategy::Branch)
            .unwrap();
        assert_eq!(pr.number, Some(90));
        assert_eq!(pr.push_comment_failure, None);
        let calls = runner.calls.lock().unwrap();
        assert!(
            calls
                .iter()
                .any(|c| c.starts_with("fj --host dev.a8n.run pr comment contoso/claude-run#90")),
            "must post a resumed-run push comment: {calls:?}"
        );
    }

    #[test]
    fn create_pr_branch_diverged_posts_merged_remote_branch_comment() {
        // The diverged (merge-then-push) leg posts a
        // `merged remote branch before push` comment on the adopted PR.
        let wd = tempfile::tempdir().unwrap();
        let runner = with_branch_resolution(
            StubRunner::new(),
            "origin/main",
            &["main", "feat/yotun-96"],
            &[("feat/yotun-96", "localsha\n")],
        );
        let runner = with_remote_state(
            runner,
            "feat/yotun-96",
            "localsha",
            "remotesha\trefs/heads/feat/yotun-96\n",
        );
        let runner = with_open_pr_search(
            runner,
            r#"[{"number":165,"head_ref":"feat/yotun-96","html_url":"https://dev.a8n.run/a/y/pulls/165"}]"#,
        )
        .ok(
                "git",
                &["fetch", "origin", "refs/heads/feat/yotun-96:refs/remotes/origin/feat/yotun-96"],
                "",
            )
        .fail(
            "git",
            &["merge-base", "--is-ancestor", "remotesha", "localsha"],
            1,
            "",
        )
        .ok(
            "git",
            &["log", "-1", "--format=%s", "feat/yotun-96"],
            "feat: yotun\n",
        )
        .ok(
            "git",
            &["log", "-1", "--format=%b", "feat/yotun-96"],
            "#PROJ-96\n",
        )
        .ok("git", &["merge", "--no-edit", "origin/feat/yotun-96"], "")
        .ok(
            "git",
            &[
                "push",
                "--no-verify",
                "--set-upstream",
                "origin",
                "feat/yotun-96:feat/yotun-96",
            ],
            "",
        )
        .ok(
            "git",
            &["log", "-1", "--format=%B", "feat/yotun-96"],
            "feat: yotun\n\n#PROJ-96\n",
        )
        .ok(
            "git",
            &["log", "--format=%s", "remotesha..localsha"],
            "feat: yotun\n",
        );
        let (runner, _scratch) = with_git_dir_scratch(runner, wd.path());
        let runner = runner.ok_prefix(
            "fj --host dev.a8n.run pr comment contoso/claude-run#165 --body-file",
            "",
        );
        let runner = Arc::new(runner);
        let b = CliBackend::new(runner.clone());
        let pr = b
            .create_pr(wd.path(), "dev.a8n.run", PrStrategy::Branch)
            .unwrap();
        assert_eq!(pr.number, Some(165));
        assert_eq!(pr.push_comment_failure, None);
        let calls = runner.calls.lock().unwrap();
        assert!(
            calls
                .iter()
                .any(|c| c.starts_with("fj --host dev.a8n.run pr comment contoso/claude-run#165")),
            "must post a merged-remote-branch push comment: {calls:?}"
        );
    }

    #[test]
    fn create_pr_branch_draft_overrides_event_to_timeout_salvage() {
        // A draft create (timeout salvage) posts a
        // `timeout salvage push` comment regardless of which git leg
        // actually performed the write.
        let wd = tempfile::tempdir().unwrap();
        let runner = with_branch_resolution(
            StubRunner::new(),
            "origin/main",
            &["main", "feat/x"],
            &[("feat/x", "abc123\n")],
        );
        let runner = with_remote_state(runner, "feat/x", "abc123", "");
        let runner = with_open_pr_search(runner, "[]")
            .ok(
                "git",
                &[
                    "push",
                    "--no-verify",
                    "--set-upstream",
                    "origin",
                    "feat/x:feat/x",
                ],
                "",
            )
            .ok(
                "git",
                &["log", "-1", "--format=%s", "feat/x"],
                "WIP: feat(x): do the thing\n",
            )
            .ok(
                "git",
                &["log", "-1", "--format=%B", "feat/x"],
                "WIP: feat(x): do the thing\n\n#MX-16\n",
            )
            .ok(
                "git",
                &["log", "--format=%s", "origin/main..abc123"],
                "feat(x): do the thing\n",
            );
        let (runner, scratch) = with_git_dir_scratch(runner, wd.path());
        let body_path_str = scratch
            .join(".claude-run-pr-body.md")
            .to_string_lossy()
            .to_string();
        let runner = runner
            .ok(
                "fj",
                &[
                    "--host",
                    "dev.a8n.run",
                    "pr",
                    "create",
                    "WIP: feat(x): do the thing",
                    "--body-file",
                    body_path_str.as_str(),
                    "--head",
                    "feat/x",
                    "--json",
                ],
                r#"{"number":77,"html_url":"https://dev.a8n.run/n/c/pulls/77"}"#,
            )
            .ok_prefix(
                "fj --host dev.a8n.run pr comment contoso/claude-run#77 --body-file",
                "",
            );
        let runner = Arc::new(runner);
        let b = CliBackend::new(runner.clone());
        let pr = b
            .create_pr_with_draft(
                wd.path(),
                "dev.a8n.run",
                PrStrategy::Branch,
                true,
                Some("salvage body\n\n#MX-16\n"),
            )
            .unwrap();
        assert_eq!(pr.number, Some(77));
        assert_eq!(pr.push_comment_failure, None);
        let calls = runner.calls.lock().unwrap();
        assert!(
            calls
                .iter()
                .any(|c| c.starts_with("fj --host dev.a8n.run pr comment contoso/claude-run#77")),
            "a draft create must still post a push comment: {calls:?}"
        );
    }

    #[test]
    fn create_pr_branch_failed_push_comment_is_recorded_but_never_fails_the_create() {
        // A `pr_comment` failure is never allowed to fail, retry,
        // or roll back the push/create it reports on; it is
        // recorded on the returned PR for the caller's own outcome comment.
        let wd = tempfile::tempdir().unwrap();
        let runner = with_branch_resolution(
            StubRunner::new(),
            "origin/main",
            &["main", "feat/x"],
            &[("feat/x", "abc123\n")],
        );
        let runner = with_remote_state(runner, "feat/x", "abc123", "");
        let runner = with_open_pr_search(runner, "[]")
            .ok(
                "git",
                &[
                    "push",
                    "--no-verify",
                    "--set-upstream",
                    "origin",
                    "feat/x:feat/x",
                ],
                "",
            )
            .ok(
                "git",
                &["log", "-1", "--format=%s", "feat/x"],
                "feat(x): do the thing\n",
            )
            .ok(
                "git",
                &["log", "-1", "--format=%b", "feat/x"],
                "Body of the commit.\n\n#MX-16\n",
            )
            .ok(
                "git",
                &["log", "-1", "--format=%B", "feat/x"],
                "feat(x): do the thing\n\nBody of the commit.\n\n#MX-16\n",
            )
            .ok(
                "git",
                &["log", "--format=%s", "origin/main..abc123"],
                "feat(x): do the thing\n",
            );
        let (runner, scratch) = with_git_dir_scratch(runner, wd.path());
        let body_path_str = scratch
            .join(".claude-run-pr-body.md")
            .to_string_lossy()
            .to_string();
        let runner = runner
            .ok(
                "fj",
                &[
                    "--host",
                    "dev.a8n.run",
                    "pr",
                    "create",
                    "feat(x): do the thing",
                    "--body-file",
                    body_path_str.as_str(),
                    "--head",
                    "feat/x",
                    "--json",
                ],
                r#"{"number":77,"html_url":"https://dev.a8n.run/n/c/pulls/77"}"#,
            )
            .fail(
                "fj",
                &[
                    "--host",
                    "dev.a8n.run",
                    "pr",
                    "comment",
                    "contoso/claude-run#77",
                    "--body-file",
                    scratch
                        .join("claude-run-push-comment-77-initial_push__PR_opened_.md")
                        .to_string_lossy()
                        .as_ref(),
                ],
                1,
                "Error: unexpected status code 500",
            );
        let runner = Arc::new(runner);
        let b = CliBackend::new(runner.clone());
        let pr = b
            .create_pr(wd.path(), "dev.a8n.run", PrStrategy::Branch)
            .unwrap();
        // The push and the PR create both succeeded despite the comment
        // failure: this assertion is the whole point of the test.
        assert_eq!(pr.number, Some(77));
        let failure = pr
            .push_comment_failure
            .expect("a failed pr_comment call must be recorded on the PR");
        assert!(failure.starts_with("PR comment for initial push (PR opened) failed:"));
        assert!(failure.contains("500"));
    }

    #[test]
    fn create_pr_with_draft_writes_the_caller_supplied_body_ignoring_the_tips_own() {
        // The timeout-salvage caller passes a runner-written
        // body; it must land in the `--body-file` scratch file verbatim, and
        // the tip commit's own body (`%b`) must never be read at all.
        let wd = tempfile::tempdir().unwrap();
        let runner = with_branch_resolution(
            StubRunner::new(),
            "origin/main",
            &["main", "feat/x"],
            &[("feat/x", "abc123\n")],
        );
        let runner = with_remote_state(runner, "feat/x", "abc123", "");
        let runner = with_open_pr_search(runner, "[]").ok(
            "git",
            &[
                "push",
                "--no-verify",
                "--set-upstream",
                "origin",
                "feat/x:feat/x",
            ],
            "",
        );
        let runner = runner.ok(
            "git",
            &["log", "-1", "--format=%s", "feat/x"],
            "feat(x): do the thing\n",
        );
        let (runner, scratch) = with_git_dir_scratch(runner, wd.path());
        let body_path = scratch.join(".claude-run-pr-body.md");
        let body_path_str = body_path.to_string_lossy().to_string();
        let runner = runner.ok(
            "fj",
            &[
                "--host",
                "dev.a8n.run",
                "pr",
                "create",
                "WIP: feat(x): do the thing",
                "--body-file",
                body_path_str.as_str(),
                "--head",
                "feat/x",
                "--json",
            ],
            r#"{"number":77,"html_url":"https://dev.a8n.run/n/c/pulls/77"}"#,
        );
        let captured = Arc::new(Mutex::new(None));
        let capturing = BodyCapturingRunner {
            inner: runner,
            body_path,
            captured: captured.clone(),
        };
        let runner_calls = Arc::new(capturing);
        let b = CliBackend::new(runner_calls.clone());
        let pr = b
            .create_pr_with_draft(
                wd.path(),
                "dev.a8n.run",
                PrStrategy::Branch,
                true,
                Some("## Summary\n\nRunner-written.\n\n#MX-16"),
            )
            .unwrap();
        assert_eq!(pr.number, Some(77));
        assert_eq!(
            captured.lock().unwrap().as_deref(),
            Some("## Summary\n\nRunner-written.\n\n#MX-16"),
            "the caller-supplied body must land in the --body-file scratch file verbatim"
        );
        let calls = runner_calls.inner.calls.lock().unwrap();
        assert!(
            !calls.iter().any(|c| c == "git log -1 --format=%b feat/x"),
            "the tip commit's own body must never be read when a body override is supplied: {calls:?}"
        );
    }

    #[test]
    fn checkpoint_push_no_feature_branch_yet_degrades_to_ok_none() {
        // Before the agent's first local commit, there is no branch ahead of
        // the base yet; this is "nothing to checkpoint", not a rejected
        // push, so it must not error and must touch neither the remote nor
        // the PR.
        let wd = tempfile::tempdir().unwrap();
        let runner = with_branch_resolution(StubRunner::new(), "origin/main", &["main"], &[]);
        let runner = Arc::new(runner);
        let b = CliBackend::new(runner.clone());
        let result = b
            .checkpoint_push(
                wd.path(),
                "dev.a8n.run",
                Some("## Summary\n\n#MX-16"),
                "MX-16",
                None,
                None,
            )
            .unwrap();
        assert!(result.is_none());
        let calls = runner.calls.lock().unwrap();
        assert!(
            !calls.iter().any(|c| c.starts_with("git push")),
            "no feature branch yet must not push: {calls:?}"
        );
    }

    #[test]
    fn checkpoint_push_unchanged_tip_pushes_nothing() {
        // When the local branch tip already matches the remote's, there is
        // nothing new to checkpoint: no push, no PR lookup/create, no
        // comment.
        let wd = tempfile::tempdir().unwrap();
        let runner = with_branch_resolution(
            StubRunner::new(),
            "origin/main",
            &["main", "feat/x"],
            &[("feat/x", "abc123\n")],
        );
        let runner = with_remote_state(runner, "feat/x", "abc123", "abc123\trefs/heads/feat/x\n");
        let runner = Arc::new(runner);
        let b = CliBackend::new(runner.clone());
        let result = b
            .checkpoint_push(
                wd.path(),
                "dev.a8n.run",
                Some("## Summary\n\n#MX-16"),
                "MX-16",
                None,
                None,
            )
            .unwrap();
        assert!(result.is_none());
        let calls = runner.calls.lock().unwrap();
        assert!(
            !calls.iter().any(|c| c.starts_with("git push")),
            "an unchanged tip must not push: {calls:?}"
        );
        assert!(
            !calls
                .iter()
                .any(|c| c.contains("pr search") || c.contains("pr create")),
            "an unchanged tip must not touch the PR at all: {calls:?}"
        );
    }

    #[test]
    fn checkpoint_push_sequential_ticks_use_no_verify_and_open_draft_once() {
        // The first tick that lands new commits pushes with
        // `--no-verify` and opens a draft PR; a second tick with further new
        // commits pushes again with `--no-verify` but adopts the
        // already-open PR (no second `pr create`), and both ticks post their
        // own `checkpoint push` comment.
        let wd = tempfile::tempdir().unwrap();
        let runner = with_branch_resolution(
            StubRunner::new(),
            "origin/main",
            &["main", "feat/x"],
            &[("feat/x", "sha1\n")],
        );
        let runner = with_remote_state(runner, "feat/x", "sha1", "");
        let runner = with_open_pr_search(runner, "[]").ok(
            "git",
            &[
                "push",
                "--no-verify",
                "--set-upstream",
                "origin",
                "feat/x:feat/x",
            ],
            "",
        );
        let (runner, scratch) = with_git_dir_scratch(runner, wd.path());
        let body_path_str = scratch
            .join(".claude-run-pr-body.md")
            .to_string_lossy()
            .to_string();
        let runner = runner
            .ok(
                "git",
                &["log", "-1", "--format=%s", "feat/x"],
                "feat(x): wip\n",
            )
            .ok(
                "fj",
                &[
                    "--host",
                    "dev.a8n.run",
                    "pr",
                    "create",
                    "WIP: feat(x): wip",
                    "--body-file",
                    body_path_str.as_str(),
                    "--head",
                    "feat/x",
                    "--json",
                ],
                r#"{"number":77,"html_url":"https://dev.a8n.run/n/c/pulls/77"}"#,
            )
            .ok(
                "git",
                &["log", "-1", "--format=%B", "feat/x"],
                "feat(x): wip\n\n#MX-16\n",
            )
            .ok(
                "git",
                &["log", "--format=%s", "origin/main..sha1"],
                "feat(x): wip\n",
            )
            .ok_prefix(
                "fj --host dev.a8n.run pr comment contoso/claude-run#77 --body-file",
                "",
            );
        let runner = Arc::new(runner);
        let b = CliBackend::new(runner.clone());

        let first = b
            .checkpoint_push(
                wd.path(),
                "dev.a8n.run",
                Some("## Summary\n\n#MX-16"),
                "MX-16",
                None,
                None,
            )
            .unwrap()
            .expect("first tick landed new commits and must push");
        assert_eq!(first.number, Some(77));

        // Second tick: the branch has moved to sha2, already open PR #77
        // adopted instead of recreated.
        *runner.calls.lock().unwrap() = Vec::new();
        let runner2 = with_branch_resolution(
            StubRunner::new(),
            "origin/main",
            &["main", "feat/x"],
            &[("feat/x", "sha2\n")],
        );
        let runner2 = with_remote_state(runner2, "feat/x", "sha2", "sha1\trefs/heads/feat/x\n");
        let runner2 = with_open_pr_search(
            runner2,
            r#"[{"number":77,"title":"WIP: feat(x): wip","head_ref":"feat/x"}]"#,
        );
        let (runner2, _scratch2) = with_git_dir_scratch(runner2, wd.path());
        let runner2 = runner2
            .ok(
                "git",
                &[
                    "push",
                    "--no-verify",
                    "--set-upstream",
                    "origin",
                    "feat/x:feat/x",
                ],
                "",
            )
            .ok(
                "git",
                &["log", "-1", "--format=%B", "feat/x"],
                "feat(x): more wip\n\n#MX-16\n",
            )
            .ok(
                "git",
                &["log", "--format=%s", "sha1..sha2"],
                "feat(x): more wip\n",
            )
            .ok_prefix(
                "fj --host dev.a8n.run pr comment contoso/claude-run#77 --body-file",
                "",
            );
        let runner2 = Arc::new(runner2);
        let b2 = CliBackend::new(runner2.clone());
        let second = b2
            .checkpoint_push(
                wd.path(),
                "dev.a8n.run",
                Some("## Summary\n\n#MX-16"),
                "MX-16",
                None,
                None,
            )
            .unwrap()
            .expect("second tick landed further new commits and must push");
        assert_eq!(
            second.number,
            Some(77),
            "the second tick must adopt the already-open draft PR, not create a second one"
        );

        let second_calls = runner2.calls.lock().unwrap();
        assert!(
            !second_calls.iter().any(|c| c.contains("pr create")),
            "the second tick must not create a second PR: {second_calls:?}"
        );
        assert!(
            second_calls
                .iter()
                .any(|c| c.starts_with("git push --no-verify")),
            "the second tick must push with hooks bypassed too: {second_calls:?}"
        );
        assert_eq!(
            second_calls
                .iter()
                .filter(|c| c.starts_with("fj --host dev.a8n.run pr comment"))
                .count(),
            1,
            "the second tick must post its own checkpoint-push comment: {second_calls:?}"
        );
    }

    #[test]
    fn refresh_pr_text_is_a_no_op_on_a_non_draft_pr() {
        // A resumed-but-already-ready PR (no `WIP: ` title
        // prefix) is left untouched; no `fj pr edit` call at all, and no git
        // log reads either.
        let wd = tempfile::tempdir().unwrap();
        let runner = with_open_pr_search(
            StubRunner::new(),
            r#"[{"number":7,"title":"feat: x","head_ref":"feat/x"}]"#,
        );
        let runner = Arc::new(runner);
        let b = CliBackend::new(runner.clone());
        b.refresh_pr_text(wd.path(), "dev.a8n.run", "contoso/claude-run", 7)
            .unwrap();
        let calls = runner.calls.lock().unwrap();
        assert!(
            !calls.iter().any(|c| c.contains("pr edit")),
            "a non-draft PR must not be edited: {calls:?}"
        );
        assert!(
            !calls.iter().any(|c| c.contains("log")),
            "a non-draft PR's tip must never be read: {calls:?}"
        );
    }

    #[test]
    fn repo_visibility_reads_the_private_flag() {
        use crate::action::RepoVisibility;
        let args = [
            "--host",
            "dev.a8n.run",
            "repo",
            "view",
            "contoso/claude-run",
            "--json",
        ];
        for (json, want) in [
            (r#"{"private":true}"#, RepoVisibility::Private),
            (r#"{"private":false}"#, RepoVisibility::Public),
        ] {
            let runner = Arc::new(StubRunner::new().ok("fj", &args, json));
            let b = CliBackend::new(runner);
            assert_eq!(
                b.repo_visibility("dev.a8n.run", "contoso/claude-run")
                    .unwrap(),
                want
            );
        }
    }

    #[test]
    fn repo_visibility_errors_on_a_missing_flag_and_on_unreadable_json() {
        let args = [
            "--host",
            "dev.a8n.run",
            "repo",
            "view",
            "contoso/claude-run",
            "--json",
        ];
        for out in [r#"{"name":"x"}"#, "not json"] {
            let runner = Arc::new(StubRunner::new().ok("fj", &args, out));
            let b = CliBackend::new(runner);
            let err = b
                .repo_visibility("dev.a8n.run", "contoso/claude-run")
                .unwrap_err()
                .to_string();
            assert!(err.contains("contoso/claude-run"), "{err}");
        }
    }

    #[test]
    fn refresh_pr_text_overwrites_a_draft_prs_title_and_body() {
        // A draft (`WIP: `-prefixed) PR gets a `title` then a
        // `body` `fj pr edit` call built from the resolved feature branch's
        // current tip.
        let wd = tempfile::tempdir().unwrap();
        let runner = with_open_pr_search(
            StubRunner::new(),
            r#"[{"number":7,"title":"WIP: feat: x","head_ref":"feat/x"}]"#,
        );
        let runner = with_branch_resolution(
            runner,
            "origin/main",
            &["main", "feat/x"],
            &[("feat/x", "abc123\n")],
        );
        let runner = runner
            .ok(
                "git",
                &["log", "-1", "--format=%s", "feat/x"],
                "feat: the real thing\n",
            )
            .ok(
                "git",
                &["log", "-1", "--format=%b", "feat/x"],
                "Finished.\n\n#MX-16\n",
            );
        let runner = runner
            .ok(
                "fj",
                &[
                    "--host",
                    "dev.a8n.run",
                    "pr",
                    "edit",
                    "contoso/claude-run#7",
                    "title",
                    "feat: the real thing",
                ],
                "",
            )
            .ok(
                "fj",
                &[
                    "--host",
                    "dev.a8n.run",
                    "pr",
                    "edit",
                    "contoso/claude-run#7",
                    "body",
                    "Finished.\n\n#MX-16",
                ],
                "",
            );
        let runner = Arc::new(runner);
        let b = CliBackend::new(runner.clone());
        b.refresh_pr_text(wd.path(), "dev.a8n.run", "contoso/claude-run", 7)
            .unwrap();
        let calls = runner.calls.lock().unwrap();
        assert!(
            calls.iter().any(|c| c
                == "fj --host dev.a8n.run pr edit contoso/claude-run#7 title feat: the real thing"),
            "the draft PR's title must be overwritten with the tip's subject: {calls:?}"
        );
        assert!(
            calls.iter().any(|c| c
                .starts_with("fj --host dev.a8n.run pr edit contoso/claude-run#7 body Finished.")),
            "the draft PR's body must be overwritten with the tip's body: {calls:?}"
        );
        assert!(
            !calls
                .iter()
                .any(|c| c.contains("--title") || c.contains("pr edit contoso/claude-run#7 --")),
            "fj pr edit has no --title/--body-file flags: {calls:?}"
        );
    }

    #[test]
    fn refresh_pr_text_names_the_body_step_when_only_the_body_edit_fails() {
        // The title lands, the body edit has no canned response
        // and fails; the error says the title was already updated.
        let wd = tempfile::tempdir().unwrap();
        let runner = with_open_pr_search(
            StubRunner::new(),
            r#"[{"number":7,"title":"WIP: feat: x","head_ref":"feat/x"}]"#,
        );
        let runner = with_branch_resolution(
            runner,
            "origin/main",
            &["main", "feat/x"],
            &[("feat/x", "abc123\n")],
        );
        let runner = runner
            .ok("git", &["log", "-1", "--format=%s", "feat/x"], "feat: x\n")
            .ok(
                "git",
                &["log", "-1", "--format=%b", "feat/x"],
                "Done.\n\n#PROJ-1\n",
            )
            .ok(
                "fj",
                &[
                    "--host",
                    "dev.a8n.run",
                    "pr",
                    "edit",
                    "contoso/claude-run#7",
                    "title",
                    "feat: x",
                ],
                "",
            );
        let b = CliBackend::new(Arc::new(runner));
        let err = b
            .refresh_pr_text(wd.path(), "dev.a8n.run", "contoso/claude-run", 7)
            .unwrap_err();
        assert!(
            err.to_string()
                .contains("body edit failed after the title was updated"),
            "got {err}"
        );
    }

    #[test]
    fn refresh_pr_text_refuses_a_template_heading_subject() {
        // The same guard `create_pr` applies at create time also
        // runs here, so a tip that regressed to a bad subject refuses rather
        // than overwriting the PR with it.
        let wd = tempfile::tempdir().unwrap();
        let runner = with_open_pr_search(
            StubRunner::new(),
            r#"[{"number":7,"title":"WIP: feat: x","head_ref":"feat/x"}]"#,
        );
        let runner = with_branch_resolution(
            runner,
            "origin/main",
            &["main", "feat/x"],
            &[("feat/x", "abc123\n")],
        );
        let runner = runner.ok(
            "git",
            &["log", "-1", "--format=%s", "feat/x"],
            "## Summary\n",
        );
        let runner = Arc::new(runner);
        let b = CliBackend::new(runner.clone());
        let err = b
            .refresh_pr_text(wd.path(), "dev.a8n.run", "contoso/claude-run", 7)
            .unwrap_err();
        assert!(
            err.to_string().contains("## Summary")
                || err.to_string().to_lowercase().contains("subject")
        );
        let calls = runner.calls.lock().unwrap();
        assert!(
            !calls.iter().any(|c| c.contains("pr edit")),
            "a bad subject must never reach fj pr edit: {calls:?}"
        );
    }

    #[test]
    fn create_pr_branch_refuses_a_template_heading_subject_before_any_push() {
        // The branch strategy must reject a tip subject that is a
        // template heading before pushing anything or calling `fj`.
        let wd = tempfile::tempdir().unwrap();
        let runner = with_branch_resolution(
            StubRunner::new(),
            "origin/main",
            &["main", "feat/x"],
            &[("feat/x", "abc123\n")],
        );
        let runner = runner.ok(
            "git",
            &["log", "-1", "--format=%s", "feat/x"],
            "## Summary\n",
        );
        let runner = Arc::new(runner);
        let b = CliBackend::new(runner.clone());
        let err = b
            .create_pr(wd.path(), "dev.a8n.run", PrStrategy::Branch)
            .unwrap_err()
            .to_string();
        assert!(err.contains("feat/x"), "{err}");
        assert!(err.contains("## Summary"), "{err}");
        let calls = runner.calls.lock().unwrap();
        assert!(
            !calls.iter().any(|c| c.starts_with("git push")),
            "no push before the subject guard runs: {calls:?}"
        );
        assert!(
            !calls.iter().any(|c| c.starts_with("fj ")),
            "no fj call before the subject guard runs: {calls:?}"
        );
    }

    #[test]
    fn create_pr_agit_refuses_a_bare_issue_reference_subject_before_fj_runs() {
        // The AGit strategy must reject a tip subject that is a
        // bare issue reference before invoking `fj`.
        let runner = Arc::new(with_branch_resolution(
            StubRunner::new().ok("git", &["log", "-1", "--format=%s", "HEAD"], "#MX-16\n"),
            "origin/main",
            &["main", "fix/x"],
            &[("fix/x", "aaa\n")],
        ));
        let b = CliBackend::new(runner.clone());
        let err = b
            .create_pr(Path::new("/tmp/wd"), "dev.a8n.run", PrStrategy::Agit)
            .unwrap_err()
            .to_string();
        assert!(err.contains("#MX-16"), "{err}");
        let calls = runner.calls.lock().unwrap();
        assert!(
            !calls.iter().any(|c| c.starts_with("fj ")),
            "no fj call before the subject guard runs: {calls:?}"
        );
    }

    /// Acceptance: when a credential resolves, `ls-remote` /
    /// `fetch` / `push` against `origin` are prefixed with the credential
    /// helper's `-c` arguments and NEVER carry the token itself anywhere in
    /// argv; the token is visible only in each call's own env.
    #[test]
    fn create_pr_branch_authenticates_network_calls_without_token_in_argv() {
        let wd = tempfile::tempdir().unwrap();
        let keys_dir = tempfile::tempdir().unwrap();
        let keys = keys_dir.path().join("keys.json");
        let token = crate::testutil::random_secret();
        std::fs::write(
            &keys,
            format!(r#"{{"hosts":{{"forge.example.org":{{"token":"{token}"}}}}}}"#),
        )
        .unwrap();

        let runner = with_branch_resolution(
            StubRunner::new(),
            "origin/main",
            &["main", "feat/x"],
            &[("feat/x", "abc123\n")],
        );
        let runner = runner
            .ok(
                "git",
                &["remote", "get-url", "origin"],
                "https://forge.example.org/contoso/claude-run.git",
            )
            .ok("git", &["rev-parse", "feat/x"], "abc123")
            .ok(
                "git",
                &[
                    "-c",
                    "credential.helper=",
                    "-c",
                    crate::provider::CREDENTIAL_HELPER,
                    "ls-remote",
                    "--heads",
                    "origin",
                    "feat/x",
                ],
                "",
            );
        let runner = with_open_pr_search(runner, "[]")
            .ok(
                "git",
                &[
                    "-c",
                    "credential.helper=",
                    "-c",
                    crate::provider::CREDENTIAL_HELPER,
                    "push",
                    "--no-verify",
                    "--set-upstream",
                    "origin",
                    "feat/x:feat/x",
                ],
                "",
            )
            .ok(
                "git",
                &["log", "-1", "--format=%s", "feat/x"],
                "feat(x): do the thing\n",
            )
            .ok(
                "git",
                &["log", "-1", "--format=%b", "feat/x"],
                "Body of the commit.\n\n#MX-16\n",
            );
        let (runner, scratch) = with_git_dir_scratch(runner, wd.path());
        let body_path = scratch.join(".claude-run-pr-body.md");
        let runner = runner.ok(
            "fj",
            &[
                "--host",
                "forge.example.org",
                "pr",
                "create",
                "feat(x): do the thing",
                "--body-file",
                body_path.to_string_lossy().as_ref(),
                "--head",
                "feat/x",
                "--json",
            ],
            r#"{"number":77,"html_url":"https://forge.example.org/n/c/pulls/77"}"#,
        );
        let runner = Arc::new(runner);
        let b = CliBackend::new(runner.clone()).with_keys_path(&keys);
        b.create_pr(wd.path(), "forge.example.org", PrStrategy::Branch)
            .unwrap();

        let calls = runner.calls.lock().unwrap();
        for call in calls.iter() {
            assert!(
                !call.contains(&token),
                "the token must never appear in argv: {call}"
            );
        }
        assert!(
            calls.iter().any(|c| c.contains("credential.helper=")
                && c.contains("push")
                && c.contains("--set-upstream")),
            "the push must run through the credential helper: {calls:?}"
        );
        assert!(
            calls
                .iter()
                .any(|c| c.starts_with("git -c credential.helper= -c")
                    && c.contains("ls-remote --heads origin feat/x")),
            "ls-remote must run through the credential helper too: {calls:?}"
        );
        drop(calls);

        let envs = runner.envs.lock().unwrap();
        let git_envs_with_cred: Vec<_> = envs
            .iter()
            .filter(|(bin, env)| {
                bin == "git" && env.iter().any(|(k, _)| k == "CLAUDE_RUN_GIT_USERNAME")
            })
            .collect();
        assert!(
            !git_envs_with_cred.is_empty(),
            "the credential must reach at least one git call via env: {envs:?}"
        );
        for (_, env) in git_envs_with_cred {
            assert!(
                env.iter()
                    .any(|(k, v)| k == "CLAUDE_RUN_GIT_PASSWORD" && *v == token),
                "the token must be carried in the child's env, not argv: {env:?}"
            );
        }
    }

    #[test]
    fn create_pr_branch_resolves_by_name_when_head_is_on_main() {
        // The agent committed on a feature branch but left
        // `HEAD` on `main`. Resolution is by NAME (never `HEAD`), so the runner
        // still pushes the feature branch and opens feature -> base, rather than
        // attempting main-vs-main. The StubRunner keys on (binary, args) with no
        // notion of the current `HEAD`; the guarantee is that the runner never
        // issues a `HEAD`-derived push or a `main`-vs-`main` create.
        let wd = tempfile::tempdir().unwrap();
        // `main` (the base) is listed alongside the feature branch and is NOT a
        // candidate (`main` == base, and it has no commits ahead of itself).
        let runner = with_branch_resolution(
            StubRunner::new(),
            "origin/main",
            &["main", "fix/PROJ-166-work"],
            &[("fix/PROJ-166-work", "deadbeef\n")],
        );
        // Remote branch absent, no open PR -> push + create.
        let runner = with_remote_state(runner, "fix/PROJ-166-work", "deadbeef", "");
        let runner = with_open_pr_search(runner, "[]")
            .ok(
                "git",
                &[
                    "push",
                    "--no-verify",
                    "--set-upstream",
                    "origin",
                    "fix/PROJ-166-work:fix/PROJ-166-work",
                ],
                "",
            )
            .ok(
                "git",
                &["log", "-1", "--format=%s", "fix/PROJ-166-work"],
                "fix: harden PR creation\n",
            )
            .ok(
                "git",
                &["log", "-1", "--format=%b", "fix/PROJ-166-work"],
                "#PROJ-166\n",
            );
        let (runner, scratch) = with_git_dir_scratch(runner, wd.path());
        let body_path_str = scratch
            .join(".claude-run-pr-body.md")
            .to_string_lossy()
            .to_string();
        let runner = runner.ok(
            "fj",
            &[
                "--host",
                "dev.a8n.run",
                "pr",
                "create",
                "fix: harden PR creation",
                "--body-file",
                body_path_str.as_str(),
                "--head",
                "fix/PROJ-166-work",
                "--json",
            ],
            r#"{"number":51,"html_url":"https://dev.a8n.run/n/c/pulls/51"}"#,
        );
        let runner = Arc::new(runner);
        let b = CliBackend::new(runner.clone());
        let pr = b
            .create_pr(wd.path(), "dev.a8n.run", PrStrategy::Branch)
            .unwrap();
        assert_eq!(pr.number, Some(51));
        let calls = runner.calls.lock().unwrap();
        assert!(
            calls
                .iter()
                .any(|c| c
                    == "git push --no-verify --set-upstream origin fix/PROJ-166-work:fix/PROJ-166-work"),
            "must push the feature branch by name: {calls:?}"
        );
        assert!(
            calls.iter().any(|c| c.contains("--head fix/PROJ-166-work")),
            "fj must open feature -> base with explicit --head: {calls:?}"
        );
        // The bug's signature: a HEAD push or a `main`-vs-`main` create.
        assert!(
            !calls
                .iter()
                .any(|c| c == "git push --set-upstream origin HEAD"),
            "must not push HEAD: {calls:?}"
        );
        assert!(
            !calls.iter().any(|c| c.contains("--head main")),
            "must not open main-vs-main: {calls:?}"
        );
    }

    #[test]
    fn create_pr_branch_zero_candidates_is_distinct_actionable_error() {
        // The no-branch / no-commits case is made explicit. The
        // only local branch is the base itself, so there is no candidate; the
        // runner errors loudly (naming base and preserved workdir) instead of
        // delegating to `fj`'s opaque "no changes between head and base".
        let wd = tempfile::tempdir().unwrap();
        let runner = Arc::new(with_branch_resolution(
            StubRunner::new(),
            "origin/main",
            &["main"],
            &[],
        ));
        let b = CliBackend::new(runner.clone());
        match b
            .create_pr(wd.path(), "dev.a8n.run", PrStrategy::Branch)
            .unwrap_err()
        {
            Error::Other(e) => {
                let msg = e.to_string();
                assert!(msg.contains("no feature branch"), "{msg}");
                assert!(msg.contains("origin/main"), "{msg}");
                assert!(msg.contains("preserved"), "{msg}");
            }
            other => panic!("expected Other actionable error, got {other:?}"),
        }
        // Never reached `fj`, so no opaque validation error is surfaced.
        let calls = runner.calls.lock().unwrap();
        assert!(
            !calls.iter().any(|c| c.contains("pr create")),
            "must not delegate to fj on zero candidates: {calls:?}"
        );
    }

    #[test]
    fn create_pr_branch_multiple_candidates_names_them_and_refuses() {
        // More than one branch ahead of base -> refuse to guess,
        // naming the candidates.
        let wd = tempfile::tempdir().unwrap();
        let runner = Arc::new(with_branch_resolution(
            StubRunner::new(),
            "origin/main",
            &["main", "feat/a", "feat/b"],
            &[("feat/a", "aaa\n"), ("feat/b", "bbb\n")],
        ));
        let b = CliBackend::new(runner.clone());
        match b
            .create_pr(wd.path(), "dev.a8n.run", PrStrategy::Branch)
            .unwrap_err()
        {
            Error::Other(e) => {
                let msg = e.to_string();
                assert!(msg.contains("multiple candidate"), "{msg}");
                assert!(msg.contains("feat/a"), "{msg}");
                assert!(msg.contains("feat/b"), "{msg}");
            }
            other => panic!("expected Other actionable error, got {other:?}"),
        }
        let calls = runner.calls.lock().unwrap();
        assert!(
            !calls.iter().any(|c| c.contains("pr create")),
            "must not delegate to fj on multiple candidates: {calls:?}"
        );
    }

    #[test]
    fn create_pr_agit_zero_candidates_is_distinct_actionable_error() {
        // The guardrail is strategy-independent. With no branch ahead
        // of base, AGit gets the same loud, workdir-naming error the branch
        // strategy gives, and `fj` is never invoked (so no empty PR is opened
        // from the base tip and the run finalizes as Failed).
        let wd = tempfile::tempdir().unwrap();
        let runner = Arc::new(with_branch_resolution(
            StubRunner::new(),
            "origin/main",
            &["main"],
            &[],
        ));
        let b = CliBackend::new(runner.clone());
        match b
            .create_pr(wd.path(), "dev.a8n.run", PrStrategy::Agit)
            .unwrap_err()
        {
            Error::Other(e) => {
                let msg = e.to_string();
                assert!(msg.contains("no feature branch"), "{msg}");
                assert!(msg.contains("origin/main"), "{msg}");
                assert!(msg.contains("preserved"), "{msg}");
                assert!(msg.contains(&wd.path().display().to_string()), "{msg}");
            }
            other => panic!("expected Other actionable error, got {other:?}"),
        }
        let calls = runner.calls.lock().unwrap();
        assert!(
            !calls.iter().any(|c| c.starts_with("fj ")),
            "must not delegate to fj on zero candidates: {calls:?}"
        );
    }

    #[test]
    fn create_pr_agit_multiple_candidates_names_them_and_refuses() {
        // Two branches ahead of base would let `fj pr create -aA`
        // silently pick whatever `HEAD` happens to be; refuse and name them.
        let wd = tempfile::tempdir().unwrap();
        let runner = Arc::new(with_branch_resolution(
            StubRunner::new(),
            "origin/main",
            &["main", "feat/a", "feat/b"],
            &[("feat/a", "aaa\n"), ("feat/b", "bbb\n")],
        ));
        let b = CliBackend::new(runner.clone());
        match b
            .create_pr(wd.path(), "dev.a8n.run", PrStrategy::Agit)
            .unwrap_err()
        {
            Error::Other(e) => {
                let msg = e.to_string();
                assert!(msg.contains("multiple candidate"), "{msg}");
                assert!(msg.contains("feat/a"), "{msg}");
                assert!(msg.contains("feat/b"), "{msg}");
            }
            other => panic!("expected Other actionable error, got {other:?}"),
        }
        let calls = runner.calls.lock().unwrap();
        assert!(
            !calls.iter().any(|c| c.starts_with("fj ")),
            "must not delegate to fj on multiple candidates: {calls:?}"
        );
    }

    #[test]
    fn created_pr_falls_back_to_url_when_number_field_absent() {
        // A future fj that omits `number` from the JSON still yields
        // a number, derived from the URL's trailing `/pulls/<n>` segment, so
        // automerge keeps working rather than silently disabling.
        let b = CliBackend::new(Arc::new(StubRunner::new()));
        let pr = b
            .created_pr(r#"{"html_url":"https://dev.a8n.run/fabrikam/gizmo/pulls/26"}"#)
            .unwrap();
        assert_eq!(pr.number, Some(26));
        assert_eq!(pr.url, "https://dev.a8n.run/fabrikam/gizmo/pulls/26");
    }

    #[test]
    fn number_from_pr_url_handles_both_path_shapes() {
        // Forgejo emits `/pulls/<n>`, GitHub-style `/pull/<n>`.
        assert_eq!(
            number_from_pr_url("https://dev.a8n.run/n/c/pulls/52"),
            Some(52)
        );
        assert_eq!(number_from_pr_url("https://github.com/o/r/pull/7"), Some(7));
        assert_eq!(number_from_pr_url("https://dev.a8n.run/n/c/issues/3"), None);
    }

    #[test]
    fn create_pr_branch_strategy_errors_loudly_on_push_failure() {
        // A failure of the selected (branch) strategy surfaces the
        // underlying CLI error directly. There is NO silent switch to AGit that
        // would emit a branchless PR.
        let wd = tempfile::tempdir().unwrap();
        let runner = with_branch_resolution(
            StubRunner::new(),
            "origin/main",
            &["main", "feat/x"],
            &[("feat/x", "abc\n")],
        );
        // Remote branch absent, so the push is attempted (and fails).
        let runner = Arc::new(
            with_remote_state(runner, "feat/x", "abc", "")
                .ok("git", &["log", "-1", "--format=%s", "feat/x"], "feat: x\n")
                .ok("git", &["log", "-1", "--format=%b", "feat/x"], "#PROJ-1\n")
                .fail(
                    "git",
                    &[
                        "push",
                        "--no-verify",
                        "--set-upstream",
                        "origin",
                        "feat/x:feat/x",
                    ],
                    128,
                    "could not read Username",
                ),
        );
        let b = CliBackend::new(runner.clone());
        match b
            .create_pr(wd.path(), "dev.a8n.run", PrStrategy::Branch)
            .unwrap_err()
        {
            Error::CliFailed { binary, stderr, .. } => {
                assert_eq!(binary, "git");
                assert!(stderr.contains("could not read Username"), "{stderr}");
            }
            other => panic!("expected CliFailed, got {other:?}"),
        }
        // No fallback to AGit was attempted.
        let calls = runner.calls.lock().unwrap();
        assert!(
            !calls.iter().any(|c| c.contains("-aA")),
            "branch failure must not fall back to AGit: {calls:?}"
        );
    }

    #[test]
    fn repo_path_from_remote_url_parses_https_and_ssh_and_creds() {
        // The open-PR lookup derives `owner/repo` from the origin
        // remote. HTTPS (the runner's clone form), token-embedded HTTPS, and SSH
        // all reduce to the last two path segments with the host/creds dropped.
        assert_eq!(
            repo_path_from_remote_url("https://dev.a8n.run/contoso/claude-run.git"),
            Some("contoso/claude-run".to_string())
        );
        assert_eq!(
            repo_path_from_remote_url("https://dev.a8n.run/contoso/claude-run"),
            Some("contoso/claude-run".to_string())
        );
        assert_eq!(
            repo_path_from_remote_url("https://oauth2:tok@dev.a8n.run/contoso/claude-run.git"),
            Some("contoso/claude-run".to_string())
        );
        assert_eq!(
            repo_path_from_remote_url("git@dev.a8n.run:contoso/claude-run.git"),
            Some("contoso/claude-run".to_string())
        );
    }

    #[test]
    fn create_pr_branch_adopts_open_pr_when_remote_equals_local() {
        // The remote branch already exists at the SAME commit as
        // the local tip (a re-run of already-delivered work). No push is needed;
        // the already-open PR for the branch is adopted. No `pr create` is issued.
        let wd = tempfile::tempdir().unwrap();
        let runner = with_branch_resolution(
            StubRunner::new(),
            "origin/main",
            &["main", "feat/x"],
            &[("feat/x", "abc123\n")],
        );
        let runner = with_remote_state(runner, "feat/x", "abc123", "abc123\trefs/heads/feat/x\n")
            .ok("git", &["log", "-1", "--format=%s", "feat/x"], "feat: x\n")
            .ok("git", &["log", "-1", "--format=%b", "feat/x"], "#PROJ-1\n");
        let runner = Arc::new(with_open_pr_search(
            runner,
            r#"[{"number":88,"head_ref":"feat/x","html_url":"https://dev.a8n.run/n/c/pulls/88"}]"#,
        ));
        let b = CliBackend::new(runner.clone());
        let pr = b
            .create_pr(wd.path(), "dev.a8n.run", PrStrategy::Branch)
            .unwrap();
        assert_eq!(pr.number, Some(88));
        assert_eq!(pr.url, "https://dev.a8n.run/n/c/pulls/88");
        let calls = runner.calls.lock().unwrap();
        assert!(
            !calls.iter().any(|c| c.starts_with("git push")),
            "equal remote must not push: {calls:?}"
        );
        assert!(
            !calls.iter().any(|c| c.contains("pr create")),
            "adopting an open PR must not create a new one: {calls:?}"
        );
        assert!(
            !calls.iter().any(|c| c.contains("--force")),
            "no force anywhere: {calls:?}"
        );
    }

    #[test]
    fn contract_adopts_existing_open_pr() {
        // The shared `crate::provider::contract` assertion,
        // exercised here with a `CliBackend` double, mirrors the same
        // assertion run against `GithubForge` in `github.rs`'s own test
        // module.
        let wd = tempfile::tempdir().unwrap();
        let runner = with_branch_resolution(
            StubRunner::new(),
            "origin/main",
            &["main", "feat/x"],
            &[("feat/x", "abc123\n")],
        );
        let runner = with_remote_state(runner, "feat/x", "abc123", "abc123\trefs/heads/feat/x\n")
            .ok("git", &["log", "-1", "--format=%s", "feat/x"], "feat: x\n")
            .ok("git", &["log", "-1", "--format=%b", "feat/x"], "#PROJ-1\n");
        let runner = with_open_pr_search(
            runner,
            r#"[{"number":777,"head_ref":"feat/x","html_url":"https://dev.a8n.run/n/c/pulls/777"}]"#,
        );
        let b = backend(runner);
        crate::provider::contract::assert_adopts_existing_open_pr(
            &b,
            wd.path(),
            "dev.a8n.run",
            777,
        );
    }

    #[test]
    fn contract_creates_when_no_open_pr() {
        // The other half of the shared contract, run against
        // `CliBackend`.
        let wd = tempfile::tempdir().unwrap();
        let runner = with_branch_resolution(
            StubRunner::new(),
            "origin/main",
            &["main", "feat/x"],
            &[("feat/x", "newsha\n")],
        );
        let runner = with_remote_state(runner, "feat/x", "newsha", "oldsha\trefs/heads/feat/x\n");
        let runner = with_open_pr_search(runner, "[]")
            .ok(
                "git",
                &[
                    "fetch",
                    "origin",
                    "refs/heads/feat/x:refs/remotes/origin/feat/x",
                ],
                "",
            )
            .ok(
                "git",
                &["merge-base", "--is-ancestor", "oldsha", "newsha"],
                "",
            )
            .ok(
                "git",
                &[
                    "push",
                    "--no-verify",
                    "--set-upstream",
                    "origin",
                    "feat/x:feat/x",
                ],
                "",
            )
            .ok("git", &["log", "-1", "--format=%s", "feat/x"], "feat: x\n")
            .ok(
                "git",
                &["log", "-1", "--format=%b", "feat/x"],
                "#PROJ-469\n",
            );
        let (runner, scratch) = with_git_dir_scratch(runner, wd.path());
        let body_path_str = scratch
            .join(".claude-run-pr-body.md")
            .to_string_lossy()
            .to_string();
        let runner = runner.ok(
            "fj",
            &[
                "--host",
                "dev.a8n.run",
                "pr",
                "create",
                "feat: x",
                "--body-file",
                body_path_str.as_str(),
                "--head",
                "feat/x",
                "--json",
            ],
            r#"{"number":91,"html_url":"https://dev.a8n.run/n/c/pulls/91"}"#,
        );
        let b = backend(runner);
        crate::provider::contract::assert_creates_when_no_open_pr(&b, wd.path(), "dev.a8n.run", 91)
            .unwrap();
    }

    #[test]
    fn create_pr_branch_fast_forwards_then_creates_when_local_ahead() {
        // The remote branch exists and the local tip fast-forwards
        // it (remote is an ancestor of local). The push is an ordinary (never
        // forced) fast-forward; with no open PR yet, the PR is then created.
        let wd = tempfile::tempdir().unwrap();
        let runner = with_branch_resolution(
            StubRunner::new(),
            "origin/main",
            &["main", "feat/x"],
            &[("feat/x", "newsha\n")],
        );
        let runner = with_remote_state(runner, "feat/x", "newsha", "oldsha\trefs/heads/feat/x\n");
        let runner = with_open_pr_search(runner, "[]")
            // Fetched before the ancestry check, so the remote
            // tip's objects (oldsha) are present locally when it runs.
            .ok(
                "git",
                &[
                    "fetch",
                    "origin",
                    "refs/heads/feat/x:refs/remotes/origin/feat/x",
                ],
                "",
            )
            // remote (oldsha) IS an ancestor of local (newsha) -> fast-forward.
            .ok(
                "git",
                &["merge-base", "--is-ancestor", "oldsha", "newsha"],
                "",
            )
            .ok(
                "git",
                &[
                    "push",
                    "--no-verify",
                    "--set-upstream",
                    "origin",
                    "feat/x:feat/x",
                ],
                "",
            )
            .ok(
                "git",
                &["log", "-1", "--format=%s", "feat/x"],
                "feat(x): more work\n",
            )
            .ok(
                "git",
                &["log", "-1", "--format=%b", "feat/x"],
                "#PROJ-170\n",
            );
        let (runner, scratch) = with_git_dir_scratch(runner, wd.path());
        let body_path_str = scratch
            .join(".claude-run-pr-body.md")
            .to_string_lossy()
            .to_string();
        let runner = runner.ok(
            "fj",
            &[
                "--host",
                "dev.a8n.run",
                "pr",
                "create",
                "feat(x): more work",
                "--body-file",
                body_path_str.as_str(),
                "--head",
                "feat/x",
                "--json",
            ],
            r#"{"number":90,"html_url":"https://dev.a8n.run/n/c/pulls/90"}"#,
        );
        let runner = Arc::new(runner);
        let b = CliBackend::new(runner.clone());
        let pr = b
            .create_pr(wd.path(), "dev.a8n.run", PrStrategy::Branch)
            .unwrap();
        assert_eq!(pr.number, Some(90));
        let calls = runner.calls.lock().unwrap();
        assert!(
            calls
                .iter()
                .any(|c| c == "git push --no-verify --set-upstream origin feat/x:feat/x"),
            "fast-forward must push the branch: {calls:?}"
        );
        assert!(
            !calls.iter().any(|c| c.contains("--force")),
            "fast-forward must never force: {calls:?}"
        );
        let fetch_idx = calls
            .iter()
            .position(|c| c == "git fetch origin refs/heads/feat/x:refs/remotes/origin/feat/x")
            .expect("fetch must be called before the ancestry check");
        let ancestor_idx = calls
            .iter()
            .position(|c| c.starts_with("git merge-base --is-ancestor"))
            .expect("the ancestry check must be called");
        assert!(
            fetch_idx < ancestor_idx,
            "PROJ-382: fetch must happen before `is_ancestor` touches the remote tip, \
             else merge-base fails with exit 128 on a SHA the clone has never seen: {calls:?}"
        );
    }

    #[test]
    fn create_pr_branch_adopts_open_pr_when_diverged() {
        // The signature of a remote branch that is present
        // and NOT a fast-forward of the local tip (neither is an ancestor of the
        // other). Force is banned, so the runner fetches, merges `origin/<branch>`
        // into the local work, pushes the resulting fast-forward,
        // and adopts the already-open PR for the branch via the ordinary
        // find-or-create path: it returns the PR (finalize advances to Code
        // Review, NOT Failed) and issues no `pr create` and no force.
        let wd = tempfile::tempdir().unwrap();
        let runner = with_branch_resolution(
            StubRunner::new(),
            "origin/main",
            &["main", "feat/yotun-96"],
            &[("feat/yotun-96", "localsha\n")],
        );
        let runner = with_remote_state(
            runner,
            "feat/yotun-96",
            "localsha",
            "remotesha\trefs/heads/feat/yotun-96\n",
        );
        let runner = with_open_pr_search(
            runner,
            r#"[{"number":165,"head_ref":"feat/yotun-96","html_url":"https://dev.a8n.run/a/y/pulls/165"}]"#,
        )
        .ok(
                "git",
                &["fetch", "origin", "refs/heads/feat/yotun-96:refs/remotes/origin/feat/yotun-96"],
                "",
            )
        // Neither commit is an ancestor of the other -> diverged (exit 1).
        .fail(
            "git",
            &["merge-base", "--is-ancestor", "remotesha", "localsha"],
            1,
            "",
        )
        .ok("git", &["merge", "--no-edit", "origin/feat/yotun-96"], "")
        .ok(
            "git",
            &[
                "push",
                "--no-verify",
                "--set-upstream",
                "origin",
                "feat/yotun-96:feat/yotun-96",
            ],
            "",
        )
        .ok(
            "git",
            &["log", "-1", "--format=%s", "feat/yotun-96"],
            "feat: yotun\n",
        )
        .ok(
            "git",
            &["log", "-1", "--format=%b", "feat/yotun-96"],
            "#PROJ-96\n",
        );
        let runner = Arc::new(runner);
        let b = CliBackend::new(runner.clone());
        let pr = b
            .create_pr(wd.path(), "dev.a8n.run", PrStrategy::Branch)
            .unwrap();
        assert_eq!(pr.number, Some(165), "adopts the existing open PR");
        assert_eq!(pr.url, "https://dev.a8n.run/a/y/pulls/165");
        let calls = runner.calls.lock().unwrap();
        assert!(
            calls
                .iter()
                .any(|c| c == "git merge --no-edit origin/feat/yotun-96"),
            "diverged must merge the remote branch in: {calls:?}"
        );
        assert!(
            calls
                .iter()
                .any(|c| c
                    == "git push --no-verify --set-upstream origin feat/yotun-96:feat/yotun-96"),
            "diverged must push the merge result: {calls:?}"
        );
        assert!(
            !calls.iter().any(|c| c.contains("pr create")),
            "diverged-with-PR must adopt, not create: {calls:?}"
        );
        assert!(
            !calls.iter().any(|c| c.contains("--force")),
            "no force anywhere: {calls:?}"
        );
    }

    #[test]
    fn create_pr_branch_diverged_with_no_pr_is_loud_error() {
        // Remote branch present and diverged, and merging
        // `origin/<branch>` into the local work conflicts. The runner cannot
        // force and has nothing clean to push, so it aborts the merge and
        // returns a distinct, actionable error naming the branch, both SHAs,
        // and the preserved workdir. No push is issued and no force is
        // attempted.
        let wd = tempfile::tempdir().unwrap();
        let runner = with_branch_resolution(
            StubRunner::new(),
            "origin/main",
            &["main", "feat/x"],
            &[("feat/x", "localsha\n")],
        );
        let runner = with_remote_state(
            runner,
            "feat/x",
            "localsha",
            "remotesha\trefs/heads/feat/x\n",
        );
        let runner = with_open_pr_search(runner, "[]")
            .ok(
                "git",
                &[
                    "fetch",
                    "origin",
                    "refs/heads/feat/x:refs/remotes/origin/feat/x",
                ],
                "",
            )
            .fail(
                "git",
                &["merge-base", "--is-ancestor", "remotesha", "localsha"],
                1,
                "",
            )
            .fail(
                "git",
                &["merge", "--no-edit", "origin/feat/x"],
                1,
                "CONFLICT (content): Merge conflict in src/lib.rs",
            )
            .ok(
                "git",
                &["rev-parse", "--verify", "--quiet", "MERGE_HEAD"],
                "",
            )
            .ok("git", &["merge", "--abort"], "")
            .ok("git", &["log", "-1", "--format=%s", "feat/x"], "feat: x\n")
            .ok("git", &["log", "-1", "--format=%b", "feat/x"], "#PROJ-1\n");
        let runner = Arc::new(runner);
        let b = CliBackend::new(runner.clone());
        match b
            .create_pr(wd.path(), "dev.a8n.run", PrStrategy::Branch)
            .unwrap_err()
        {
            Error::Other(e) => {
                let msg = e.to_string();
                assert!(msg.contains("feat/x"), "names the branch: {msg}");
                assert!(msg.contains("localsha"), "names the local SHA: {msg}");
                assert!(msg.contains("remotesha"), "names the remote SHA: {msg}");
                assert!(msg.contains("preserved"), "names the workdir: {msg}");
                assert!(
                    msg.contains("conflicted"),
                    "names the merge conflict: {msg}"
                );
            }
            other => panic!("expected Other actionable error, got {other:?}"),
        }
        let calls = runner.calls.lock().unwrap();
        assert!(
            calls.iter().any(|c| c == "git merge --abort"),
            "a conflicting merge must be aborted: {calls:?}"
        );
        assert!(
            !calls.iter().any(|c| c.starts_with("git push")),
            "a conflicting merge must not push: {calls:?}"
        );
        assert!(
            !calls.iter().any(|c| c.contains("--force")),
            "no force anywhere: {calls:?}"
        );
    }

    #[test]
    fn create_pr_branch_diverged_merge_failed_before_starting_is_not_reported_as_conflict() {
        // The merge fails for a reason other than a conflict (a
        // dirty tree, an unrelated history, a rejecting hook, ...), so
        // `MERGE_HEAD` is never created. `git merge --abort` must not run
        // (there is nothing to abort), and the returned error must report
        // the merge's own stderr, exit code, branch, both SHAs, and the
        // workdir, without claiming a conflict or an abort.
        let wd = tempfile::tempdir().unwrap();
        let runner = with_branch_resolution(
            StubRunner::new(),
            "origin/main",
            &["main", "feat/x"],
            &[("feat/x", "localsha\n")],
        );
        let runner = with_remote_state(
            runner,
            "feat/x",
            "localsha",
            "remotesha\trefs/heads/feat/x\n",
        );
        let runner = with_open_pr_search(runner, "[]")
            .ok(
                "git",
                &[
                    "fetch",
                    "origin",
                    "refs/heads/feat/x:refs/remotes/origin/feat/x",
                ],
                "",
            )
            .fail(
                "git",
                &["merge-base", "--is-ancestor", "remotesha", "localsha"],
                1,
                "",
            )
            .fail(
                "git",
                &["merge", "--no-edit", "origin/feat/x"],
                128,
                "fatal: refusing to merge unrelated histories",
            )
            .fail(
                "git",
                &["rev-parse", "--verify", "--quiet", "MERGE_HEAD"],
                1,
                "",
            )
            .ok("git", &["log", "-1", "--format=%s", "feat/x"], "feat: x\n")
            .ok("git", &["log", "-1", "--format=%b", "feat/x"], "#PROJ-1\n");
        let runner = Arc::new(runner);
        let b = CliBackend::new(runner.clone());
        match b
            .create_pr(wd.path(), "dev.a8n.run", PrStrategy::Branch)
            .unwrap_err()
        {
            Error::Other(e) => {
                let msg = e.to_string();
                assert!(msg.contains("feat/x"), "names the branch: {msg}");
                assert!(msg.contains("localsha"), "names the local SHA: {msg}");
                assert!(msg.contains("remotesha"), "names the remote SHA: {msg}");
                assert!(
                    msg.contains(&wd.path().display().to_string()),
                    "names the workdir: {msg}"
                );
                assert!(msg.contains("128"), "names the merge exit code: {msg}");
                assert!(
                    msg.contains("refusing to merge unrelated histories"),
                    "carries the merge's own stderr: {msg}"
                );
                assert!(
                    !msg.contains("conflicted"),
                    "must not claim a conflict that never happened: {msg}"
                );
                assert!(
                    !msg.contains("aborted"),
                    "must not claim an abort that never ran: {msg}"
                );
            }
            other => panic!("expected Other actionable error, got {other:?}"),
        }
        let calls = runner.calls.lock().unwrap();
        assert!(
            !calls.iter().any(|c| c == "git merge --abort"),
            "no MERGE_HEAD means nothing to abort: {calls:?}"
        );
        assert!(
            !calls.iter().any(|c| c.starts_with("git push")),
            "a failed merge must not push: {calls:?}"
        );
        assert!(
            !calls.iter().any(|c| c.contains("--force")),
            "no force anywhere: {calls:?}"
        );
    }

    #[test]
    fn create_pr_branch_diverged_merge_conflict_and_failed_abort_reports_both() {
        // A real conflict (MERGE_HEAD present) whose abort then
        // ALSO fails. The returned error must carry both the original merge
        // stderr and the abort's own failure, not just one or the other.
        let wd = tempfile::tempdir().unwrap();
        let runner = with_branch_resolution(
            StubRunner::new(),
            "origin/main",
            &["main", "feat/x"],
            &[("feat/x", "localsha\n")],
        );
        let runner = with_remote_state(
            runner,
            "feat/x",
            "localsha",
            "remotesha\trefs/heads/feat/x\n",
        );
        let runner = with_open_pr_search(runner, "[]")
            .ok(
                "git",
                &[
                    "fetch",
                    "origin",
                    "refs/heads/feat/x:refs/remotes/origin/feat/x",
                ],
                "",
            )
            .fail(
                "git",
                &["merge-base", "--is-ancestor", "remotesha", "localsha"],
                1,
                "",
            )
            .fail(
                "git",
                &["merge", "--no-edit", "origin/feat/x"],
                1,
                "CONFLICT (content): Merge conflict in src/lib.rs",
            )
            .ok(
                "git",
                &["rev-parse", "--verify", "--quiet", "MERGE_HEAD"],
                "",
            )
            .fail(
                "git",
                &["merge", "--abort"],
                128,
                "fatal: Could not reset index",
            )
            .ok("git", &["log", "-1", "--format=%s", "feat/x"], "feat: x\n")
            .ok("git", &["log", "-1", "--format=%b", "feat/x"], "#PROJ-1\n");
        let runner = Arc::new(runner);
        let b = CliBackend::new(runner.clone());
        match b
            .create_pr(wd.path(), "dev.a8n.run", PrStrategy::Branch)
            .unwrap_err()
        {
            Error::Other(e) => {
                let msg = e.to_string();
                assert!(
                    msg.contains("Merge conflict in src/lib.rs"),
                    "carries the original merge's stderr: {msg}"
                );
                assert!(
                    msg.contains("Could not reset index"),
                    "carries the abort's own stderr: {msg}"
                );
            }
            other => panic!("expected Other actionable error, got {other:?}"),
        }
        let calls = runner.calls.lock().unwrap();
        assert!(
            calls.iter().any(|c| c == "git merge --abort"),
            "MERGE_HEAD present means abort must still be attempted: {calls:?}"
        );
        assert!(
            !calls.iter().any(|c| c.starts_with("git push")),
            "a failed merge must not push: {calls:?}"
        );
        assert!(
            !calls.iter().any(|c| c.contains("--force")),
            "no force anywhere: {calls:?}"
        );
    }

    #[test]
    fn create_pr_branch_creates_when_open_pr_lookup_fails() {
        // `fj pr search` 403s (an issue-category token gap) on
        // the remote-absent arm. The lookup is an optimization, so the run
        // degrades to "assume no open PR", still pushes and creates the PR, and
        // records the CLI error as an operator-visible notice.
        let wd = tempfile::tempdir().unwrap();
        let runner = with_branch_resolution(
            StubRunner::new(),
            "origin/main",
            &["main", "fix/PROJ-206"],
            &[("fix/PROJ-206", "abc123\n")],
        );
        let runner = with_remote_state(runner, "fix/PROJ-206", "abc123", "");
        let runner = with_failed_open_pr_search(runner)
            .ok(
                "git",
                &[
                    "push",
                    "--no-verify",
                    "--set-upstream",
                    "origin",
                    "fix/PROJ-206:fix/PROJ-206",
                ],
                "",
            )
            .ok(
                "git",
                &["log", "-1", "--format=%s", "fix/PROJ-206"],
                "fix(pr): degrade a failed lookup\n",
            )
            .ok(
                "git",
                &["log", "-1", "--format=%b", "fix/PROJ-206"],
                "#PROJ-206\n",
            );
        let (runner, scratch) = with_git_dir_scratch(runner, wd.path());
        let body_path_str = scratch
            .join(".claude-run-pr-body.md")
            .to_string_lossy()
            .to_string();
        let runner = runner.ok(
            "fj",
            &[
                "--host",
                "dev.a8n.run",
                "pr",
                "create",
                "fix(pr): degrade a failed lookup",
                "--body-file",
                body_path_str.as_str(),
                "--head",
                "fix/PROJ-206",
                "--json",
            ],
            r#"{"number":206,"html_url":"https://dev.a8n.run/n/c/pulls/206"}"#,
        );
        let runner = Arc::new(runner);
        let b = CliBackend::new(runner.clone()).with_fj_read_retry_waits(NO_WAIT);
        let pr = b
            .create_pr(wd.path(), "dev.a8n.run", PrStrategy::Branch)
            .unwrap();
        assert_eq!(pr.number, Some(206), "a failed lookup must not abort");
        // The degradation is reported, naming the CLI error and the repo.
        let notices = b.take_notices();
        assert_eq!(notices.len(), 1, "{notices:?}");
        assert!(notices[0].contains("403 Forbidden"), "{}", notices[0]);
        assert!(notices[0].contains("contoso/claude-run"), "{}", notices[0]);
        // Drained: a second call reports nothing again.
        assert!(b.take_notices().is_empty());
        let calls = runner.calls.lock().unwrap();
        assert!(
            calls.iter().any(|c| c.contains("pr create")),
            "must fall through to create: {calls:?}"
        );
    }

    #[test]
    fn create_pr_branch_retries_lookup_once_when_create_says_already_exists() {
        // The race the degraded path exposes. The first lookup
        // fails, so the create runs and Forgejo rejects it with 409 "pull
        // request already exists". Exactly one lookup retry follows, and it now
        // succeeds, so the existing PR is adopted instead of the run failing.
        let wd = tempfile::tempdir().unwrap();
        let runner = with_branch_resolution(
            StubRunner::new(),
            "origin/main",
            &["main", "fix/PROJ-206"],
            &[("fix/PROJ-206", "abc123\n")],
        );
        let runner = with_remote_state(runner, "fix/PROJ-206", "abc123", "");
        let runner = with_open_pr_search(
            runner,
            r#"[{"number":207,"head_ref":"fix/PROJ-206","html_url":"https://dev.a8n.run/n/c/pulls/207"}]"#,
        )
        // ... but the FIRST lookup (before the create) fails.
        .fail_once(
            "fj",
            &OPEN_PR_SEARCH,
            1,
            "Error: unexpected status code 403 Forbidden",
        )
        .ok(
            "git",
            &[
                "push",
                "--no-verify",
                "--set-upstream",
                "origin",
                "fix/PROJ-206:fix/PROJ-206",
            ],
            "",
        )
        .ok(
            "git",
            &["log", "-1", "--format=%s", "fix/PROJ-206"],
            "fix(pr): degrade a failed lookup\n",
        )
        .ok(
            "git",
            &["log", "-1", "--format=%b", "fix/PROJ-206"],
            "#PROJ-206\n",
        );
        let (runner, scratch) = with_git_dir_scratch(runner, wd.path());
        let body_path_str = scratch
            .join(".claude-run-pr-body.md")
            .to_string_lossy()
            .to_string();
        let runner = runner.fail(
            "fj",
            &[
                "--host",
                "dev.a8n.run",
                "pr",
                "create",
                "fix(pr): degrade a failed lookup",
                "--body-file",
                body_path_str.as_str(),
                "--head",
                "fix/PROJ-206",
                "--json",
            ],
            1,
            "Error: api error: pull request already exists for these targets \
             [head_repo_id: 4, base_repo_id: 4, head_branch: fix/PROJ-206, base_branch: main]",
        );
        let runner = Arc::new(runner);
        let b = CliBackend::new(runner.clone());
        let pr = b
            .create_pr(wd.path(), "dev.a8n.run", PrStrategy::Branch)
            .unwrap();
        assert_eq!(pr.number, Some(207), "the retry adopts the existing PR");
        let calls = runner.calls.lock().unwrap();
        let searches = calls.iter().filter(|c| c.contains("pr search")).count();
        assert_eq!(searches, 2, "exactly one retry: {calls:?}");
    }

    #[test]
    fn create_pr_branch_names_both_causes_when_lookup_and_create_fail() {
        // The create fails for its own reason after the lookup had
        // already failed. The error names BOTH, so "could not check whether a PR
        // existed" is never reported as a bare "PR creation failed".
        let wd = tempfile::tempdir().unwrap();
        let runner = with_branch_resolution(
            StubRunner::new(),
            "origin/main",
            &["main", "fix/PROJ-206"],
            &[("fix/PROJ-206", "abc123\n")],
        );
        let runner = with_remote_state(runner, "fix/PROJ-206", "abc123", "");
        let runner = with_failed_open_pr_search(runner)
            .ok(
                "git",
                &[
                    "push",
                    "--no-verify",
                    "--set-upstream",
                    "origin",
                    "fix/PROJ-206:fix/PROJ-206",
                ],
                "",
            )
            .ok(
                "git",
                &["log", "-1", "--format=%s", "fix/PROJ-206"],
                "fix(pr): degrade a failed lookup\n",
            )
            .ok(
                "git",
                &["log", "-1", "--format=%b", "fix/PROJ-206"],
                "#PROJ-206\n",
            );
        let (runner, scratch) = with_git_dir_scratch(runner, wd.path());
        let body_path_str = scratch
            .join(".claude-run-pr-body.md")
            .to_string_lossy()
            .to_string();
        let runner = runner.fail(
            "fj",
            &[
                "--host",
                "dev.a8n.run",
                "pr",
                "create",
                "fix(pr): degrade a failed lookup",
                "--body-file",
                body_path_str.as_str(),
                "--head",
                "fix/PROJ-206",
                "--json",
            ],
            1,
            "Error: not found: The target couldn't be found.",
        );
        let b = CliBackend::new(Arc::new(runner)).with_fj_read_retry_waits(NO_WAIT);
        match b
            .create_pr(wd.path(), "dev.a8n.run", PrStrategy::Branch)
            .unwrap_err()
        {
            Error::Other(e) => {
                let msg = e.to_string();
                assert!(msg.contains("not found"), "names the create cause: {msg}");
                assert!(
                    msg.contains("403 Forbidden"),
                    "names the lookup cause: {msg}"
                );
            }
            other => panic!("expected Other actionable error, got {other:?}"),
        }
    }

    #[test]
    fn create_pr_branch_diverged_distinguishes_failed_lookup_from_no_pr() {
        // Once the diverged arm merges and pushes
        // cleanly, it falls through to the ordinary find-or-create path, so a
        // FAILED open-PR search degrades the same way it does for any other
        // arm: assume no open PR, push is already done, and create one (with
        // an operator-visible notice), rather than treating the diverged
        // branch as fatal on a lookup failure.
        let wd = tempfile::tempdir().unwrap();
        let runner = with_branch_resolution(
            StubRunner::new(),
            "origin/main",
            &["main", "fix/PROJ-206"],
            &[("fix/PROJ-206", "localsha\n")],
        );
        let runner = with_remote_state(
            runner,
            "fix/PROJ-206",
            "localsha",
            "remotesha\trefs/heads/fix/PROJ-206\n",
        );
        let runner = with_failed_open_pr_search(runner)
            .ok(
                "git",
                &[
                    "fetch",
                    "origin",
                    "refs/heads/fix/PROJ-206:refs/remotes/origin/fix/PROJ-206",
                ],
                "",
            )
            .fail(
                "git",
                &["merge-base", "--is-ancestor", "remotesha", "localsha"],
                1,
                "",
            )
            .ok("git", &["merge", "--no-edit", "origin/fix/PROJ-206"], "")
            .ok(
                "git",
                &[
                    "push",
                    "--no-verify",
                    "--set-upstream",
                    "origin",
                    "fix/PROJ-206:fix/PROJ-206",
                ],
                "",
            )
            .ok(
                "git",
                &["log", "-1", "--format=%s", "fix/PROJ-206"],
                "fix(pr): degrade a failed lookup after a merge\n",
            )
            .ok(
                "git",
                &["log", "-1", "--format=%b", "fix/PROJ-206"],
                "#PROJ-206\n",
            );
        let (runner, scratch) = with_git_dir_scratch(runner, wd.path());
        let body_path_str = scratch
            .join(".claude-run-pr-body.md")
            .to_string_lossy()
            .to_string();
        let runner = runner.ok(
            "fj",
            &[
                "--host",
                "dev.a8n.run",
                "pr",
                "create",
                "fix(pr): degrade a failed lookup after a merge",
                "--body-file",
                body_path_str.as_str(),
                "--head",
                "fix/PROJ-206",
                "--json",
            ],
            r#"{"number":91,"html_url":"https://dev.a8n.run/n/c/pulls/91"}"#,
        );
        let runner = Arc::new(runner);
        let b = CliBackend::new(runner.clone()).with_fj_read_retry_waits(NO_WAIT);
        let pr = b
            .create_pr(wd.path(), "dev.a8n.run", PrStrategy::Branch)
            .unwrap();
        assert_eq!(pr.number, Some(91));
        let calls = runner.calls.lock().unwrap();
        assert!(
            calls
                .iter()
                .any(|c| c == "git merge --no-edit origin/fix/PROJ-206"),
            "diverged must merge the remote branch in: {calls:?}"
        );
        assert!(
            calls.iter().any(|c| c.starts_with("git push")),
            "the merge result must still be pushed: {calls:?}"
        );
        assert!(
            !calls.iter().any(|c| c.contains("--force")),
            "no force anywhere: {calls:?}"
        );
    }

    #[test]
    fn clone_url_reads_token_from_keystore() {
        let dir = tempfile::tempdir().unwrap();
        let keys = dir.path().join("keys.json");
        std::fs::write(&keys, r#"{"hosts":{"dev.a8n.run":{"token":"secret"}}}"#).unwrap();
        let b = CliBackend::new(Arc::new(StubRunner::new())).with_keys_path(&keys);
        let url = b.clone_url("dev.a8n.run", "contoso/claude-run").unwrap();
        assert_eq!(
            url,
            "https://oauth2:secret@dev.a8n.run/contoso/claude-run.git"
        );
    }

    #[test]
    fn list_open_prs_parses_search_json() {
        let json = r#"{"total_count":1,"pull_requests":[{"number":52,"title":"feat: x","state":"open","head_sha":"abc","head_ref":"feat/x","base_ref":"main","author":"David","html_url":"https://dev.a8n.run/n/c/pulls/52","updated_at":"2026-05-29T11:10:28Z","draft":false,"labels":[]}]}"#;
        let b = backend(StubRunner::new().ok(
            "fj",
            &[
                "--host",
                "dev.a8n.run",
                "pr",
                "search",
                "--repo",
                "contoso/claude-run",
                "--state",
                "open",
                "--json",
            ],
            json,
        ));
        let prs = b
            .list_open_prs("dev.a8n.run", "contoso/claude-run")
            .unwrap();
        assert_eq!(prs.len(), 1);
        assert_eq!(prs[0].number, 52);
        assert_eq!(prs[0].head_sha, "abc");
        assert_eq!(prs[0].head_ref, "feat/x");
        assert_eq!(prs[0].base_ref, "main");
        assert_eq!(prs[0].author, "David");
        assert_eq!(prs[0].updated_at, "2026-05-29T11:10:28Z");
        assert_eq!(prs[0].draft, Some(false));
    }

    /// `fj`'s own `draft: true` maps to `Some(true)`, distinct
    /// from an unreported flag.
    #[test]
    fn list_open_prs_maps_fj_draft_true() {
        let json = r#"{"total_count":1,"pull_requests":[{"number":52,"title":"feat: x","state":"open","head_sha":"abc","head_ref":"feat/x","base_ref":"main","author":"David","html_url":"https://dev.a8n.run/n/c/pulls/52","updated_at":"2026-05-29T11:10:28Z","draft":true,"labels":[]}]}"#;
        let b = backend(StubRunner::new().ok(
            "fj",
            &[
                "--host",
                "dev.a8n.run",
                "pr",
                "search",
                "--repo",
                "contoso/claude-run",
                "--state",
                "open",
                "--json",
            ],
            json,
        ));
        let prs = b
            .list_open_prs("dev.a8n.run", "contoso/claude-run")
            .unwrap();
        assert_eq!(prs[0].draft, Some(true));
    }

    /// `pr view`'s JSON reports the real branch name in `head_branch`, not
    /// in `head_ref` (the synthetic `refs/pull/<n>/head`); `pr_detail` must
    /// read the former into `ForgePrDetail.head_ref`.
    #[test]
    fn pr_detail_maps_head_branch_to_head_ref_and_lowercases_state() {
        let json = r#"{"number":7,"title":"Add feature","body":"desc","state":"CLOSED","merged":true,"head_ref":"refs/pull/7/head","head_branch":"feature","base_ref":"main","html_url":"https://dev.example.org/contoso/claude-run/pulls/7"}"#;
        let b = backend(StubRunner::new().ok(
            "fj",
            &[
                "--host",
                "dev.example.org",
                "pr",
                "view",
                "7",
                "--repo",
                "contoso/claude-run",
                "--json",
            ],
            json,
        ));
        let detail = b
            .pr_detail("dev.example.org", "contoso/claude-run", 7)
            .unwrap();
        assert_eq!(detail.number, 7);
        assert_eq!(detail.title, "Add feature");
        assert_eq!(detail.body, "desc");
        assert_eq!(detail.state, "closed");
        assert!(detail.merged);
        assert_eq!(detail.head_ref, "feature");
        assert_eq!(detail.base_ref, "main");
        assert_eq!(
            detail.html_url,
            "https://dev.example.org/contoso/claude-run/pulls/7"
        );
    }

    /// A PR closed without merging reports `merged: false` and an
    /// unmerged state; `head_branch` absent (the branch was deleted) maps to
    /// an empty `head_ref`, not a missing field error.
    #[test]
    fn pr_detail_handles_an_unmerged_close_with_no_head_branch() {
        let json = r#"{"number":9,"title":"Drop it","body":"","state":"closed","merged":false,"base_ref":"main","html_url":"https://dev.example.org/contoso/claude-run/pulls/9"}"#;
        let b = backend(StubRunner::new().ok(
            "fj",
            &[
                "--host",
                "dev.example.org",
                "pr",
                "view",
                "9",
                "--repo",
                "contoso/claude-run",
                "--json",
            ],
            json,
        ));
        let detail = b
            .pr_detail("dev.example.org", "contoso/claude-run", 9)
            .unwrap();
        assert!(!detail.merged);
        assert_eq!(detail.state, "closed");
        assert_eq!(detail.head_ref, "");
    }

    #[test]
    fn pr_diff_returns_the_raw_diff_text() {
        let diff = "diff --git a/f b/f\n+added\n";
        let b = backend(StubRunner::new().ok(
            "fj",
            &[
                "--host",
                "dev.example.org",
                "pr",
                "view",
                "7",
                "--repo",
                "contoso/claude-run",
                "diff",
            ],
            diff,
        ));
        let out = b
            .pr_diff("dev.example.org", "contoso/claude-run", 7)
            .unwrap();
        assert_eq!(out, diff);
    }

    #[test]
    fn default_fj_read_retry_waits_are_0s_2s_5s() {
        assert_eq!(
            DEFAULT_READ_RETRY_WAITS,
            [
                Duration::from_secs(0),
                Duration::from_secs(2),
                Duration::from_secs(5),
            ]
        );
    }

    const NO_WAIT: [Duration; 3] = [Duration::ZERO, Duration::ZERO, Duration::ZERO];

    #[test]
    fn read_call_retries_once_and_succeeds_on_second_attempt() {
        let args = [
            "--host",
            "dev.a8n.run",
            "pr",
            "search",
            "--repo",
            "contoso/claude-run",
            "--state",
            "open",
            "--json",
        ];
        let runner = Arc::new(
            StubRunner::new()
                .fail_once("fj", &args, 1, "connect timeout")
                .ok("fj", &args, r#"{"total_count":0,"pull_requests":[]}"#),
        );
        let b = CliBackend::new(runner.clone()).with_fj_read_retry_waits(NO_WAIT);
        let prs = b
            .list_open_prs("dev.a8n.run", "contoso/claude-run")
            .unwrap();
        assert!(prs.is_empty());
        assert_eq!(runner.calls.lock().unwrap().len(), 2);
    }

    #[test]
    fn remote_branch_sha_retries_once_and_succeeds_on_second_attempt() {
        let args = ["ls-remote", "--heads", "origin", "feature"];
        let runner = Arc::new(
            StubRunner::new()
                .fail_once("git", &args, 1, "connect timeout")
                .ok("git", &args, "deadbeef\trefs/heads/feature\n"),
        );
        let b = CliBackend::new(runner.clone()).with_git_retry_waits(NO_WAIT);
        let sha = b
            .remote_branch_sha(Path::new("/tmp/wd"), "feature", None)
            .unwrap();
        assert_eq!(sha, Some("deadbeef".to_string()));
        assert_eq!(runner.calls.lock().unwrap().len(), 2);
    }

    #[test]
    fn fetch_branch_retries_once_and_succeeds_on_second_attempt() {
        let args = [
            "fetch",
            "origin",
            "refs/heads/feature:refs/remotes/origin/feature",
        ];
        let runner = Arc::new(
            StubRunner::new()
                .fail_once("git", &args, 1, "connect timeout")
                .ok("git", &args, ""),
        );
        let b = CliBackend::new(runner.clone()).with_git_retry_waits(NO_WAIT);
        b.fetch_branch(Path::new("/tmp/wd"), "feature", None)
            .unwrap();
        assert_eq!(runner.calls.lock().unwrap().len(), 2);
    }

    /// Reproduces the bug in a real `--single-branch` workdir
    /// exactly like the runner's own (`shallow_clone`, pinned to the
    /// *default* branch, CLAUDE.md step 3: the agent creates its feature
    /// branch locally off that clone). The pinned clone's configured
    /// refspec covers only `main`, never the locally created `feat/x`, so
    /// before the fix `fetch_branch`'s bare `git fetch origin <branch>`
    /// writes `FETCH_HEAD` only and leaves no `refs/remotes/origin/feat/x`;
    /// the following `merge_remote_branch` then fails with "not something
    /// we can merge". This test fails on that code with exactly that cause.
    /// After the fix, the fetch creates the tracking ref, the merge
    /// succeeds, and the subsequent push is a fast-forward (never
    /// `--force`).
    #[test]
    fn fetch_branch_then_merge_succeeds_in_a_real_single_branch_workdir() {
        let tmp = tempfile::tempdir().unwrap();
        let origin = tmp.path().join("origin");
        std::fs::create_dir_all(&origin).unwrap();
        let git_in = |dir: &Path, args: &[&str]| {
            let _path_guard = crate::testutil::path_env_lock();
            let out = std::process::Command::new("git")
                .arg("-C")
                .arg(dir)
                .args(args)
                .output()
                .unwrap();
            assert!(
                out.status.success(),
                "git {args:?}: {}",
                String::from_utf8_lossy(&out.stderr)
            );
        };
        git_in(&origin, &["init", "-q", "-b", "main"]);
        git_in(&origin, &["config", "user.name", "t"]);
        git_in(&origin, &["config", "user.email", "t@t.example"]);
        std::fs::write(origin.join("f.txt"), "x").unwrap();
        git_in(&origin, &["add", "."]);
        git_in(&origin, &["commit", "-q", "-m", "init"]);

        let url = format!("file://{}", origin.display());
        let workdir = tmp.path().join("workdir");
        // The runner's own clone shape for a fresh job: `--single-branch`,
        // pinned to the default branch (`shallow_clone` in
        // `src/provider/mod.rs`).
        crate::provider::shallow_clone(&url, Some("main"), &workdir, 50).unwrap();
        // A clone never inherits `origin`'s local `user.name`/`user.email`
        // (git identity is per-repo config, never copied by `clone`), and
        // the CI container sets neither globally, so the local commit below
        // needs its own.
        git_in(&workdir, &["config", "user.name", "t"]);
        git_in(&workdir, &["config", "user.email", "t@t.example"]);

        // The agent creates its feature branch locally, off the pinned
        // clone (CLAUDE.md step 3), and the runner pushes it to a
        // same-named branch on `origin` (the happy path, no fetch
        // involved: `push_branch`'s `--set-upstream` creates the remote
        // branch without needing a matching fetch refspec).
        git_in(&workdir, &["checkout", "-q", "-b", "feat/x"]);
        std::fs::write(workdir.join("g.txt"), "y").unwrap();
        git_in(&workdir, &["add", "."]);
        git_in(&workdir, &["commit", "-q", "-m", "feat commit"]);
        git_in(&workdir, &["push", "-q", "origin", "feat/x:feat/x"]);

        // The checkpoint watcher pushes another commit
        // straight to the remote branch while the run keeps working;
        // modeled here as a second worktree on `origin` committing directly
        // to `feat/x` (a plain `checkout` of it in the non-bare `origin`
        // repo would conflict with `main` already being checked out there).
        let origin_feat = tmp.path().join("origin-feat-worktree");
        git_in(
            &origin,
            &[
                "worktree",
                "add",
                "-q",
                origin_feat.to_str().unwrap(),
                "feat/x",
            ],
        );
        std::fs::write(origin_feat.join("h.txt"), "z").unwrap();
        git_in(&origin_feat, &["add", "."]);
        git_in(&origin_feat, &["commit", "-q", "-m", "checkpoint push"]);
        let remote_sha = {
            let _path_guard = crate::testutil::path_env_lock();
            String::from_utf8_lossy(
                &std::process::Command::new("git")
                    .arg("-C")
                    .arg(&origin_feat)
                    .args(["rev-parse", "feat/x"])
                    .output()
                    .unwrap()
                    .stdout,
            )
            .trim()
            .to_string()
        };
        // Drop the worktree so `feat/x` is no longer "checked out" anywhere
        // in `origin`, which would otherwise reject the fast-forward push
        // this test makes to it at the end.
        git_in(
            &origin,
            &["worktree", "remove", origin_feat.to_str().unwrap()],
        );

        // The agent rewrites its own local history (an observed incident),
        // diverging from the checkpoint commit it never fetched.
        git_in(
            &workdir,
            &["commit", "--amend", "-q", "-m", "feat commit v2"],
        );
        let local_sha = {
            let _path_guard = crate::testutil::path_env_lock();
            String::from_utf8_lossy(
                &std::process::Command::new("git")
                    .arg("-C")
                    .arg(&workdir)
                    .args(["rev-parse", "feat/x"])
                    .output()
                    .unwrap()
                    .stdout,
            )
            .trim()
            .to_string()
        };
        assert_ne!(
            local_sha, remote_sha,
            "setup must diverge: neither side is an ancestor of the other"
        );

        let b = CliBackend::new(Arc::new(ProcessRunner::new()));
        b.fetch_branch(&workdir, "feat/x", None).unwrap();
        // The pre-fix bug surfaces exactly here: a fetch that wrote only
        // `FETCH_HEAD` leaves `merge_remote_branch` unable to resolve
        // `origin/feat/x`, so the merge fails before it starts with "not
        // something we can merge" (the `unwrap` below panics with that
        // message on the pre-fix code).
        b.merge_remote_branch(&workdir, "feat/x", &local_sha, &remote_sha)
            .unwrap();

        // The merge leaves the remote tip as an ancestor, so the push the
        // caller makes next is a plain fast-forward.
        git_in(&workdir, &["push", "origin", "feat/x:feat/x"]);
        let pushed_sha = {
            let _path_guard = crate::testutil::path_env_lock();
            String::from_utf8_lossy(
                &std::process::Command::new("git")
                    .arg("-C")
                    .arg(&origin)
                    .args(["rev-parse", "feat/x"])
                    .output()
                    .unwrap()
                    .stdout,
            )
            .trim()
            .to_string()
        };
        let merged_local_sha = {
            let _path_guard = crate::testutil::path_env_lock();
            String::from_utf8_lossy(
                &std::process::Command::new("git")
                    .arg("-C")
                    .arg(&workdir)
                    .args(["rev-parse", "feat/x"])
                    .output()
                    .unwrap()
                    .stdout,
            )
            .trim()
            .to_string()
        };
        assert_eq!(pushed_sha, merged_local_sha);
    }

    /// Test double for [`ConflictResolver`]: actually resolves the
    /// conflict `merge_remote_branch` left in `workdir`'s index, by writing
    /// `resolved_content` to `path` and concluding the merge with a commit,
    /// exactly like a real `claude` pass is expected to.
    struct ResolvingTestResolver {
        path: &'static str,
        resolved_content: &'static str,
    }

    impl ConflictResolver for ResolvingTestResolver {
        fn resolve(
            &self,
            workdir: &Path,
            _branch: &str,
            _local_sha: &str,
            _remote_sha: &str,
        ) -> Result<()> {
            let _path_guard = crate::testutil::path_env_lock();
            std::fs::write(workdir.join(self.path), self.resolved_content).unwrap();
            let add = std::process::Command::new("git")
                .arg("-C")
                .arg(workdir)
                .args(["add", self.path])
                .output()
                .unwrap();
            assert!(add.status.success());
            let commit = std::process::Command::new("git")
                .arg("-C")
                .arg(workdir)
                .args(["commit", "--no-edit"])
                .output()
                .unwrap();
            assert!(
                commit.status.success(),
                "{}",
                String::from_utf8_lossy(&commit.stderr)
            );
            Ok(())
        }
    }

    /// Test double for [`ConflictResolver`]: simulates the pass failing
    /// outright (an unsafe conflict, a `claude` crash, a failed
    /// SPEC-3.3.20 through SPEC-3.3.25 gate), leaving the conflicted merge exactly as
    /// `merge_remote_branch` handed it over.
    struct FailingTestResolver;

    impl ConflictResolver for FailingTestResolver {
        fn resolve(
            &self,
            _workdir: &Path,
            _branch: &str,
            _local_sha: &str,
            _remote_sha: &str,
        ) -> Result<()> {
            Err(Error::Other(anyhow::anyhow!(
                "stub: the pass could not resolve this safely"
            )))
        }
    }

    /// Shared setup for the two SPEC-3.12.5 real-conflict tests below:
    /// two clones of the same origin both edit `g.txt`, diverging with a
    /// genuine content conflict (not merely divergent history), then
    /// returns `(origin, workdir, local_sha, remote_sha)`.
    fn two_clones_real_conflict_setup(tmp: &Path) -> (PathBuf, PathBuf, String, String) {
        let origin = tmp.join("origin");
        std::fs::create_dir_all(&origin).unwrap();
        let git_in = |dir: &Path, args: &[&str]| {
            let _path_guard = crate::testutil::path_env_lock();
            let out = std::process::Command::new("git")
                .arg("-C")
                .arg(dir)
                .args(args)
                .output()
                .unwrap();
            assert!(
                out.status.success(),
                "git {args:?}: {}",
                String::from_utf8_lossy(&out.stderr)
            );
        };
        let rev_parse = |dir: &Path, rev: &str| -> String {
            let _path_guard = crate::testutil::path_env_lock();
            String::from_utf8_lossy(
                &std::process::Command::new("git")
                    .arg("-C")
                    .arg(dir)
                    .args(["rev-parse", rev])
                    .output()
                    .unwrap()
                    .stdout,
            )
            .trim()
            .to_string()
        };

        git_in(&origin, &["init", "-q", "-b", "main"]);
        git_in(&origin, &["config", "user.name", "t"]);
        git_in(&origin, &["config", "user.email", "t@t.example"]);
        std::fs::write(origin.join("f.txt"), "x").unwrap();
        git_in(&origin, &["add", "."]);
        git_in(&origin, &["commit", "-q", "-m", "init"]);

        let url = format!("file://{}", origin.display());
        let workdir = tmp.join("workdir");
        crate::provider::shallow_clone(&url, Some("main"), &workdir, 50).unwrap();
        git_in(&workdir, &["config", "user.name", "t"]);
        git_in(&workdir, &["config", "user.email", "t@t.example"]);

        // Common ancestor: both sides will edit this same line next.
        git_in(&workdir, &["checkout", "-q", "-b", "feat/x"]);
        std::fs::write(workdir.join("g.txt"), "base").unwrap();
        git_in(&workdir, &["add", "."]);
        git_in(&workdir, &["commit", "-q", "-m", "feat commit"]);
        git_in(&workdir, &["push", "-q", "origin", "feat/x:feat/x"]);

        // The checkpoint watcher's own edit, landing straight on the remote
        // branch, same file as the local edit below.
        let origin_feat = tmp.join("origin-feat-worktree");
        git_in(
            &origin,
            &[
                "worktree",
                "add",
                "-q",
                origin_feat.to_str().unwrap(),
                "feat/x",
            ],
        );
        std::fs::write(origin_feat.join("g.txt"), "remote-edit").unwrap();
        git_in(&origin_feat, &["add", "."]);
        git_in(&origin_feat, &["commit", "-q", "-m", "checkpoint push"]);
        let remote_sha = rev_parse(&origin_feat, "feat/x");
        git_in(
            &origin,
            &["worktree", "remove", origin_feat.to_str().unwrap()],
        );

        // The local, still-unfetched side's own edit to the same file.
        std::fs::write(workdir.join("g.txt"), "local-edit").unwrap();
        git_in(&workdir, &["add", "."]);
        git_in(&workdir, &["commit", "-q", "-m", "local v2"]);
        let local_sha = rev_parse(&workdir, "feat/x");

        assert_ne!(local_sha, remote_sha, "setup must diverge");
        (origin, workdir, local_sha, remote_sha)
    }

    /// SPEC-3.12.5, acceptance criterion 1: two clones editing the same
    /// file produce a real conflict; the configured resolver resolves it and
    /// concludes the merge, and the caller's subsequent push is a plain
    /// fast-forward with no `--force`.
    #[test]
    fn merge_remote_branch_resolves_a_real_conflict_via_the_configured_resolver() {
        let tmp = tempfile::tempdir().unwrap();
        let (origin, workdir, local_sha, remote_sha) = two_clones_real_conflict_setup(tmp.path());

        let b = CliBackend::new(Arc::new(ProcessRunner::new())).with_conflict_resolver(Arc::new(
            ResolvingTestResolver {
                path: "g.txt",
                resolved_content: "merged",
            },
        ));
        b.fetch_branch(&workdir, "feat/x", None).unwrap();
        b.merge_remote_branch(&workdir, "feat/x", &local_sha, &remote_sha)
            .unwrap();

        assert!(!b.merge_head_present(&workdir).unwrap());
        assert_eq!(
            std::fs::read_to_string(workdir.join("g.txt")).unwrap(),
            "merged"
        );

        let _path_guard = crate::testutil::path_env_lock();
        let push = std::process::Command::new("git")
            .arg("-C")
            .arg(&workdir)
            .args(["push", "origin", "feat/x:feat/x"])
            .output()
            .unwrap();
        assert!(
            push.status.success(),
            "push after a resolved conflict must be a plain fast-forward: {}",
            String::from_utf8_lossy(&push.stderr)
        );
        assert!(
            !String::from_utf8_lossy(&push.stderr).contains("force"),
            "no `--force` was ever used"
        );
        let pushed_sha = String::from_utf8_lossy(
            &std::process::Command::new("git")
                .arg("-C")
                .arg(&origin)
                .args(["rev-parse", "feat/x"])
                .output()
                .unwrap()
                .stdout,
        )
        .trim()
        .to_string();
        let merged_local_sha = String::from_utf8_lossy(
            &std::process::Command::new("git")
                .arg("-C")
                .arg(&workdir)
                .args(["rev-parse", "feat/x"])
                .output()
                .unwrap()
                .stdout,
        )
        .trim()
        .to_string();
        assert_eq!(pushed_sha, merged_local_sha);
    }

    /// SPEC-3.12.5, acceptance criterion 2: a resolver that fails
    /// leaves the merge aborted exactly as the no-resolver path always has,
    /// preserves the local work untouched, and the returned error names the
    /// conflicting file and both SHAs.
    #[test]
    fn merge_remote_branch_failed_resolver_aborts_and_names_files_and_shas() {
        let tmp = tempfile::tempdir().unwrap();
        let (_origin, workdir, local_sha, remote_sha) = two_clones_real_conflict_setup(tmp.path());

        let b = CliBackend::new(Arc::new(ProcessRunner::new()))
            .with_conflict_resolver(Arc::new(FailingTestResolver));
        b.fetch_branch(&workdir, "feat/x", None).unwrap();
        let err = b
            .merge_remote_branch(&workdir, "feat/x", &local_sha, &remote_sha)
            .unwrap_err();

        match &err {
            Error::ConflictResolutionFailed {
                branch,
                local_sha: got_local,
                remote_sha: got_remote,
                files,
                detail,
            } => {
                assert_eq!(branch, "feat/x");
                assert_eq!(got_local, &local_sha);
                assert_eq!(got_remote, &remote_sha);
                assert!(files.contains("g.txt"), "files: {files}");
                assert!(detail.contains("could not resolve this safely"), "{detail}");
            }
            other => panic!("expected ConflictResolutionFailed, got: {other}"),
        }

        // Work preserved: the merge was aborted, so the local branch is
        // exactly back to its own commit, with nothing left mid-merge.
        assert!(!b.merge_head_present(&workdir).unwrap());
        let head_sha = String::from_utf8_lossy(
            &std::process::Command::new("git")
                .arg("-C")
                .arg(&workdir)
                .args(["rev-parse", "feat/x"])
                .output()
                .unwrap()
                .stdout,
        )
        .trim()
        .to_string();
        assert_eq!(head_sha, local_sha);
        assert_eq!(
            std::fs::read_to_string(workdir.join("g.txt")).unwrap(),
            "local-edit"
        );
    }

    #[test]
    fn push_branch_retries_once_and_succeeds_on_second_attempt() {
        let args = [
            "push",
            "--no-verify",
            "--set-upstream",
            "origin",
            "feature:feature",
        ];
        let runner = Arc::new(
            StubRunner::new()
                .fail_once("git", &args, 1, "connect timeout")
                .ok("git", &args, ""),
        );
        let b = CliBackend::new(runner.clone()).with_git_retry_waits(NO_WAIT);
        b.push_branch(Path::new("/tmp/wd"), "feature", None)
            .unwrap();
        assert_eq!(runner.calls.lock().unwrap().len(), 2);
    }

    #[test]
    fn push_branch_failing_all_four_attempts_returns_the_last_failure() {
        let args = [
            "push",
            "--no-verify",
            "--set-upstream",
            "origin",
            "feature:feature",
        ];
        let runner = Arc::new(StubRunner::new().fail("git", &args, 1, "connection reset"));
        let b = CliBackend::new(runner.clone()).with_git_retry_waits(NO_WAIT);
        let err = b
            .push_branch(Path::new("/tmp/wd"), "feature", None)
            .unwrap_err();
        assert!(err.to_string().contains("connection reset"));
        assert_eq!(runner.calls.lock().unwrap().len(), 4);
    }

    /// A rejected non-fast-forward push is a real-divergence signal, never a
    /// transient blip: it must still fail after exhausting all four attempts,
    /// and git's own rejection text must still reach the caller unchanged.
    #[test]
    fn push_branch_rejected_as_non_fast_forward_fails_after_exhausting_attempts() {
        let args = [
            "push",
            "--no-verify",
            "--set-upstream",
            "origin",
            "feature:feature",
        ];
        let rejection = "! [rejected]        feature -> feature (non-fast-forward)\n\
             error: failed to push some refs to 'origin'";
        let runner = Arc::new(StubRunner::new().fail("git", &args, 1, rejection));
        let b = CliBackend::new(runner.clone()).with_git_retry_waits(NO_WAIT);
        let err = b
            .push_branch(Path::new("/tmp/wd"), "feature", None)
            .unwrap_err();
        assert!(err.to_string().contains("non-fast-forward"), "{err}");
        assert_eq!(runner.calls.lock().unwrap().len(), 4);
    }

    /// A failed push can write a test report to stdout and git's
    /// own banner to stderr; the failure text must carry both.
    #[test]
    fn push_branch_failure_carries_the_hook_stdout_and_the_git_stderr() {
        let args = [
            "push",
            "--no-verify",
            "--set-upstream",
            "origin",
            "feature:feature",
        ];
        let runner = Arc::new(StubRunner::new().fail_with_stdout(
            "git",
            &args,
            1,
            "running 2 tests\nfailures:\n    web::the_failing_test\n",
            "error: failed to push some refs to 'origin'",
        ));
        let b = CliBackend::new(runner).with_git_retry_waits(NO_WAIT);
        let err = b
            .push_branch(Path::new("/tmp/wd"), "feature", None)
            .unwrap_err()
            .to_string();
        assert!(err.contains("failed to push some refs"), "{err}");
        assert!(err.contains("--- stdout ---"), "{err}");
        assert!(err.contains("web::the_failing_test"), "{err}");
        assert!(
            err.find("failed to push").unwrap() < err.find("--- stdout ---").unwrap(),
            "stderr comes first: {err}"
        );
    }

    /// A failure with no stdout reads exactly as it did.
    #[test]
    fn a_failed_call_with_empty_stdout_keeps_its_stderr_text_unchanged() {
        let out = CmdOutput {
            ok: false,
            stdout: "  \n".to_string(),
            stderr: " boom \n".to_string(),
            exit_code: 2,
        };
        match CliBackend::checked("fj", out, &["pr", "view"]).unwrap_err() {
            Error::CliFailed { stderr, .. } => assert_eq!(stderr, "boom"),
            other => panic!("expected CliFailed, got {other:?}"),
        }
    }

    /// A credential a hook echoes on stdout never reaches the failure text.
    #[test]
    fn push_branch_redacts_the_token_url_secret_from_the_stdout_tail() {
        let token = crate::testutil::random_secret();
        let token_url = format!("https://bot:{token}@example.invalid/o/r.git");
        let args = [
            "push",
            "--no-verify",
            "--set-upstream",
            "origin",
            "feature:feature",
        ];
        let mut full: Vec<&str> = crate::provider::credential_helper_args().to_vec();
        full.extend(args);
        let runner = Arc::new(StubRunner::new().fail_with_stdout(
            "git",
            &full,
            1,
            &format!("hook saw {token} in its environment\nfailures:\n    a::b\n"),
            "error: failed to push some refs",
        ));
        let b = CliBackend::new(runner).with_git_retry_waits(NO_WAIT);
        let err = b
            .push_branch(Path::new("/tmp/wd"), "feature", Some(token_url.as_str()))
            .unwrap_err()
            .to_string();
        assert!(err.contains("a::b"), "{err}");
        assert!(!err.contains(&token), "{err}");
    }

    #[test]
    fn read_call_retries_three_times_and_succeeds_on_fourth_attempt() {
        let args = [
            "--host",
            "dev.a8n.run",
            "pr",
            "search",
            "--repo",
            "contoso/claude-run",
            "--state",
            "open",
            "--json",
        ];
        let runner = Arc::new(
            StubRunner::new()
                .fail_times("fj", &args, 1, "connect timeout", 3)
                .ok("fj", &args, r#"{"total_count":0,"pull_requests":[]}"#),
        );
        let b = CliBackend::new(runner.clone()).with_fj_read_retry_waits(NO_WAIT);
        let prs = b
            .list_open_prs("dev.a8n.run", "contoso/claude-run")
            .unwrap();
        assert!(prs.is_empty());
        assert_eq!(runner.calls.lock().unwrap().len(), 4);
    }

    #[test]
    fn read_call_failing_all_four_attempts_returns_the_last_failure() {
        let args = [
            "--host",
            "dev.a8n.run",
            "pr",
            "search",
            "--repo",
            "contoso/claude-run",
            "--state",
            "open",
            "--json",
        ];
        let runner = Arc::new(StubRunner::new().fail("fj", &args, 1, "connect timeout"));
        let b = CliBackend::new(runner.clone()).with_fj_read_retry_waits(NO_WAIT);
        let err = b
            .list_open_prs("dev.a8n.run", "contoso/claude-run")
            .unwrap_err();
        match err {
            Error::CliFailed {
                binary,
                exit_code,
                stderr,
                ..
            } => {
                assert_eq!(binary, "fj");
                assert_eq!(exit_code, 1);
                assert_eq!(stderr, "connect timeout");
            }
            other => panic!("expected Error::CliFailed, got {other:?}"),
        }
        assert_eq!(runner.calls.lock().unwrap().len(), 4);
    }

    #[test]
    fn read_call_runner_err_is_not_retried() {
        let runner = Arc::new(StubRunner::new().missing("fj"));
        let b = CliBackend::new(runner.clone()).with_fj_read_retry_waits(NO_WAIT);
        let err = b
            .list_open_prs("dev.a8n.run", "contoso/claude-run")
            .unwrap_err();
        assert!(matches!(err, Error::CliNotFound { .. }));
        assert_eq!(runner.calls.lock().unwrap().len(), 1);
    }

    #[test]
    fn write_call_that_fails_is_never_retried() {
        let args = [
            "--host",
            "dev.a8n.run",
            "pr",
            "merge",
            "contoso/claude-run#52",
            "--method",
            "merge",
            "--delete",
        ];
        let runner = Arc::new(StubRunner::new().fail("fj", &args, 1, "merge conflict"));
        let b = CliBackend::new(runner.clone()).with_fj_read_retry_waits(NO_WAIT);
        let err = b
            .merge_pr("dev.a8n.run", "contoso/claude-run", 52)
            .unwrap_err();
        assert!(matches!(err, Error::CliFailed { .. }));
        assert_eq!(runner.calls.lock().unwrap().len(), 1);
    }

    #[test]
    fn pr_ci_state_extracts_combined_state() {
        let json = r#"{"pr":52,"head_sha":"abc","state":"failure","statuses":[],"mergeable":true,"merged":false}"#;
        let b = backend(StubRunner::new().ok(
            "fj",
            &[
                "--host",
                "dev.a8n.run",
                "pr",
                "status",
                "contoso/claude-run#52",
                "--json",
            ],
            json,
        ));
        assert_eq!(
            b.pr_ci_state("dev.a8n.run", "contoso/claude-run", 52)
                .unwrap(),
            "failure"
        );
    }

    #[test]
    fn pr_status_extracts_state_and_mergeable() {
        // pr_status surfaces both the combined CI state and the
        // mergeability verdict from the same `fj pr status --json`.
        let json = r#"{"pr":52,"head_sha":"abc","state":"success","statuses":[],"mergeable":true,"merged":false,"behind_base":true}"#;
        let b = backend(StubRunner::new().ok(
            "fj",
            &[
                "--host",
                "dev.a8n.run",
                "pr",
                "status",
                "contoso/claude-run#52",
                "--json",
            ],
            json,
        ));
        let st = b
            .pr_status("dev.a8n.run", "contoso/claude-run", 52)
            .unwrap();
        assert_eq!(st.state, "success");
        assert_eq!(st.mergeable, Some(true));
        assert_eq!(st.behind_base, Some(true));
    }

    #[test]
    fn pr_status_merged_pr_null_mergeable_parses_to_none() {
        // A merged PR reports `"mergeable": null` and no `behind_base`.
        let json = r#"{"pr":336,"head_sha":null,"state":"merged","statuses":[],"mergeable":null,"merged":true}"#;
        let b = backend(StubRunner::new().ok(
            "fj",
            &[
                "--host",
                "dev.a8n.run",
                "pr",
                "status",
                "contoso/claude-run#336",
                "--json",
            ],
            json,
        ));
        let st = b
            .pr_status("dev.a8n.run", "contoso/claude-run", 336)
            .unwrap();
        assert_eq!(st.state, "merged");
        assert_eq!(st.mergeable, None);
        assert_eq!(st.behind_base, None);
    }

    #[test]
    fn pr_status_behind_base_false_when_forge_reports_up_to_date() {
        // `behind_base: false` parses to `Some(false)`.
        let json = r#"{"pr":52,"head_sha":"abc","state":"success","statuses":[],"mergeable":true,"merged":false,"behind_base":false}"#;
        let b = backend(StubRunner::new().ok(
            "fj",
            &[
                "--host",
                "dev.a8n.run",
                "pr",
                "status",
                "contoso/claude-run#52",
                "--json",
            ],
            json,
        ));
        let st = b
            .pr_status("dev.a8n.run", "contoso/claude-run", 52)
            .unwrap();
        assert_eq!(st.behind_base, Some(false));
    }

    #[test]
    fn pr_status_behind_base_null_parses_to_none() {
        // An explicit `null` (Forgejo has not computed merge_base
        // yet, or the PR is merged) must never collapse to `false`.
        let json = r#"{"pr":52,"head_sha":"abc","state":"success","statuses":[],"mergeable":true,"merged":false,"behind_base":null}"#;
        let b = backend(StubRunner::new().ok(
            "fj",
            &[
                "--host",
                "dev.a8n.run",
                "pr",
                "status",
                "contoso/claude-run#52",
                "--json",
            ],
            json,
        ));
        let st = b
            .pr_status("dev.a8n.run", "contoso/claude-run", 52)
            .unwrap();
        assert_eq!(st.behind_base, None);
    }

    #[test]
    fn pr_status_behind_base_absent_parses_to_none() {
        // An `fj` predating this field omits it entirely, which
        // must also read as unknown rather than `false`.
        let json = r#"{"pr":52,"head_sha":"abc","state":"success","statuses":[],"mergeable":true,"merged":false}"#;
        let b = backend(StubRunner::new().ok(
            "fj",
            &[
                "--host",
                "dev.a8n.run",
                "pr",
                "status",
                "contoso/claude-run#52",
                "--json",
            ],
            json,
        ));
        let st = b
            .pr_status("dev.a8n.run", "contoso/claude-run", 52)
            .unwrap();
        assert_eq!(st.behind_base, None);
    }

    #[test]
    fn pr_status_conflicted_true_false_null_and_absent() {
        // `true`/`false` parse as given; `null` and an absent key (an
        // older `fj`) are unknown (`None`), never `false`.
        for (extra, want) in [
            (r#","conflicted":true"#, Some(true)),
            (r#","conflicted":false"#, Some(false)),
            (r#","conflicted":null"#, None),
            ("", None),
        ] {
            let json = format!(
                r#"{{"pr":52,"head_sha":"abc","state":"success","statuses":[],"mergeable":false,"merged":false{extra}}}"#
            );
            let b = backend(StubRunner::new().ok(
                "fj",
                &[
                    "--host",
                    "dev.a8n.run",
                    "pr",
                    "status",
                    "contoso/claude-run#52",
                    "--json",
                ],
                &json,
            ));
            let st = b
                .pr_status("dev.a8n.run", "contoso/claude-run", 52)
                .unwrap();
            assert_eq!(st.conflicted, want, "payload extra {extra:?}");
        }
    }

    #[test]
    fn merge_pr_invokes_fj_merge_with_merge_method_and_deletes_branch() {
        // Merge-commit method, addressed as owner/repo#n.
        // `--delete` removes the PR head branch after merge.
        let runner = std::sync::Arc::new(StubRunner::new().ok(
            "fj",
            &[
                "--host",
                "dev.a8n.run",
                "pr",
                "merge",
                "contoso/claude-run#52",
                "--method",
                "merge",
                "--delete",
            ],
            "",
        ));
        let b = CliBackend::new(runner.clone());
        b.merge_pr("dev.a8n.run", "contoso/claude-run", 52).unwrap();
        let calls = runner.calls.lock().unwrap();
        assert!(
            calls.iter().any(|c| {
                c == "fj --host dev.a8n.run pr merge contoso/claude-run#52 --method merge --delete"
            }),
            "{calls:?}"
        );
    }

    #[test]
    fn update_pr_branch_invokes_fj_update_with_merge_style() {
        // Forgejo's Update-branch endpoint, addressed as
        // owner/repo#n, always with `--update-style merge` (never rebase,
        // matching the merge-commit policy above). Flag renamed from
        // `--style` in a later Forgejo release.
        let runner = std::sync::Arc::new(StubRunner::new().ok(
            "fj",
            &[
                "--host",
                "dev.a8n.run",
                "pr",
                "update",
                "contoso/claude-run#52",
                "--update-style",
                "merge",
            ],
            "",
        ));
        let b = CliBackend::new(runner.clone());
        b.update_pr_branch("dev.a8n.run", "contoso/claude-run", 52)
            .unwrap();
        let calls = runner.calls.lock().unwrap();
        assert!(
            calls.iter().any(|c| {
                c == "fj --host dev.a8n.run pr update contoso/claude-run#52 --update-style merge"
            }),
            "{calls:?}"
        );
    }

    #[test]
    fn pr_comment_addresses_pr_by_owner_repo_hash() {
        let runner = std::sync::Arc::new(StubRunner::new().ok(
            "fj",
            &[
                "--host",
                "dev.a8n.run",
                "pr",
                "comment",
                "contoso/claude-run#52",
                "--body-file",
                "/tmp/body.md",
            ],
            "",
        ));
        let b = CliBackend::new(runner.clone());
        b.pr_comment(
            "dev.a8n.run",
            "contoso/claude-run",
            52,
            Path::new("/tmp/body.md"),
        )
        .unwrap();
        let calls = runner.calls.lock().unwrap();
        assert!(
            calls.iter().any(|c| {
                c
                == "fj --host dev.a8n.run pr comment contoso/claude-run#52 --body-file /tmp/body.md"
            }),
            "{calls:?}"
        );
    }

    /// The plain-issue reply goes through `fj issue comment`, with
    /// the same `owner/repo#n` addressing and body-through-a-file handling as
    /// `pr_comment`. No raw REST anywhere on this path.
    #[test]
    fn issue_comment_addresses_the_issue_by_owner_repo_hash() {
        let runner = std::sync::Arc::new(StubRunner::new().ok(
            "fj",
            &[
                "--host",
                "dev.a8n.run",
                "issue",
                "comment",
                "contoso/claude-run#52",
                "--body-file",
                "/tmp/body.md",
            ],
            "",
        ));
        let b = CliBackend::new(runner.clone());
        b.issue_comment(
            "dev.a8n.run",
            "contoso/claude-run",
            52,
            Path::new("/tmp/body.md"),
        )
        .unwrap();
        let calls = runner.calls.lock().unwrap();
        assert!(
            calls.iter().any(|c| c
                == "fj --host dev.a8n.run issue comment contoso/claude-run#52 --body-file /tmp/body.md"),
            "{calls:?}"
        );
    }

    /// The comment-command authorization gate reads the commenter's
    /// effective permission through `fj repo collaborator ... --format json` and
    /// nothing else (no raw REST). A failing lookup surfaces as an error so the
    /// caller can deny.
    #[test]
    fn repo_permission_reads_the_collaborator_permission() {
        let args = [
            "--host",
            "dev.a8n.run",
            "repo",
            "collaborator",
            "contoso/claude-run",
            "permission",
            "alice",
            "--format",
            "json",
        ];
        let runner = std::sync::Arc::new(StubRunner::new().ok(
            "fj",
            &args,
            r#"{"username":"alice","permission":"write","role_name":"write"}"#,
        ));
        let b = CliBackend::new(runner.clone());
        assert_eq!(
            b.repo_permission("dev.a8n.run", "contoso/claude-run", "alice")
                .unwrap(),
            "write"
        );
        let calls = runner.calls.lock().unwrap();
        assert!(
            calls.iter().any(|c| c
                == "fj --host dev.a8n.run repo collaborator contoso/claude-run permission alice --format json"),
            "{calls:?}"
        );
    }

    #[test]
    fn repo_permission_errors_when_the_lookup_fails() {
        // A non-collaborator / unreadable repo makes `fj` exit non-zero; the gate
        // treats that as a DENY, so the error must propagate rather than default.
        let runner = std::sync::Arc::new(StubRunner::new().fail(
            "fj",
            &[
                "--host",
                "dev.a8n.run",
                "repo",
                "collaborator",
                "contoso/claude-run",
                "permission",
                "mallory",
                "--format",
                "json",
            ],
            1,
            "not found",
        ));
        let b = CliBackend::new(runner).with_fj_read_retry_waits(NO_WAIT);
        assert!(b
            .repo_permission("dev.a8n.run", "contoso/claude-run", "mallory")
            .is_err());
    }

    #[test]
    fn pr_add_labels_edits_each_label_addressed_by_owner_repo_hash() {
        // `fj pr edit <repo>#<n> labels --add <label>`, one call per
        // label.
        let runner = std::sync::Arc::new(
            StubRunner::new()
                .ok(
                    "fj",
                    &[
                        "--host",
                        "dev.a8n.run",
                        "pr",
                        "edit",
                        "contoso/claude-run#52",
                        "labels",
                        "--add",
                        "needs-review",
                    ],
                    "",
                )
                .ok(
                    "fj",
                    &[
                        "--host",
                        "dev.a8n.run",
                        "pr",
                        "edit",
                        "contoso/claude-run#52",
                        "labels",
                        "--add",
                        "blocked",
                    ],
                    "",
                ),
        );
        let b = CliBackend::new(runner.clone());
        b.pr_add_labels(
            "dev.a8n.run",
            "contoso/claude-run",
            52,
            &["needs-review".to_string(), "blocked".to_string()],
        )
        .unwrap();
        let calls = runner.calls.lock().unwrap();
        assert!(
            calls.iter().any(|c| {
                c == "fj --host dev.a8n.run pr edit contoso/claude-run#52 labels --add needs-review"
            }),
            "{calls:?}"
        );
        assert!(
            calls
                .iter()
                .any(|c| c
                    == "fj --host dev.a8n.run pr edit contoso/claude-run#52 labels --add blocked"),
            "{calls:?}"
        );
    }

    #[test]
    fn injected_env_reaches_yt_and_fj_children_only() {
        // A credentialed backend injects YOUTRACK_CLI_CONFIG onto the
        // yt child and an XDG_DATA_HOME override onto the fj child, each on its
        // own child only.
        let runner = Arc::new(with_branch_resolution(
            StubRunner::new()
                .ok(
                    "yt",
                    &["issue", "get-field", "MX-16", "AI Agent"],
                    "Queued\n",
                )
                .ok(
                    "fj",
                    &["--host", "dev.a8n.run", "pr", "create", "-aA", "--json"],
                    r#"{"number":7,"html_url":"https://dev.a8n.run/n/c/pulls/7"}"#,
                )
                .ok("git", &["log", "-1", "--format=%s", "HEAD"], "fix: x\n")
                .ok(
                    "git",
                    &["log", "-1", "--format=%b", "HEAD"],
                    "work\n\n#PROJ-1\n",
                ),
            "origin/main",
            &["main", "fix/x"],
            &[("fix/x", "aaa\n")],
        ));
        let backend = CliBackend::new(runner.clone())
            .with_yt_env(vec![(
                "YOUTRACK_CLI_CONFIG".to_string(),
                "/tmp/creds/yt-config.yml".to_string(),
            )])
            .with_fj_env(vec![(
                "XDG_DATA_HOME".to_string(),
                "/tmp/creds".to_string(),
            )]);

        backend.get_field("MX-16", "AI Agent").unwrap();
        backend
            .create_pr(Path::new("/tmp/x"), "dev.a8n.run", PrStrategy::Agit)
            .unwrap();

        let envs = runner.envs.lock().unwrap();
        let yt = envs.iter().find(|(b, _)| b == "yt").unwrap();
        assert_eq!(
            yt.1,
            vec![(
                "YOUTRACK_CLI_CONFIG".to_string(),
                "/tmp/creds/yt-config.yml".to_string()
            )]
        );
        // The yt child never sees the fj env, and vice versa.
        assert!(!yt.1.iter().any(|(k, _)| k == "XDG_DATA_HOME"));
        let fj = envs.iter().find(|(b, _)| b == "fj").unwrap();
        assert_eq!(
            fj.1,
            vec![("XDG_DATA_HOME".to_string(), "/tmp/creds".to_string())]
        );
        assert!(!fj.1.iter().any(|(k, _)| k == "YOUTRACK_CLI_CONFIG"));
    }

    /// The two preflight probes for `repo`, as StubRunner arg lists.
    fn view_args(repo: &str) -> Vec<&str> {
        vec!["--host", "dev.a8n.run", "repo", "view", repo, "--json"]
    }

    fn search_args(repo: &str) -> Vec<&str> {
        vec![
            "--host",
            "dev.a8n.run",
            "pr",
            "search",
            "--repo",
            repo,
            "--state",
            "open",
            "--json",
        ]
    }

    #[test]
    fn repo_access_ok_when_both_probes_pass() {
        // The repository read AND the issue-category
        // open-PR lookup both exit 0, and both inject the fj credential env so
        // they test the BOT identity, not the operator store. An empty search
        // result (a repo with no open PRs) is a pass.
        let runner = Arc::new(
            StubRunner::new()
                .ok(
                    "fj",
                    &view_args("contoso/claude-run"),
                    r#"{"full_name":"Contoso/claude-run","private":true}"#,
                )
                .ok("fj", &search_args("contoso/claude-run"), "[]"),
        );
        let b = CliBackend::new(runner.clone()).with_fj_env(vec![(
            "XDG_DATA_HOME".to_string(),
            "/tmp/creds".to_string(),
        )]);
        b.repo_access("dev.a8n.run", "contoso/claude-run").unwrap();
        assert_eq!(runner.calls.lock().unwrap().len(), 2);
        let envs = runner.envs.lock().unwrap();
        assert_eq!(envs.len(), 2);
        for (bin, env) in envs.iter() {
            assert_eq!(bin, "fj");
            assert_eq!(
                *env,
                vec![("XDG_DATA_HOME".to_string(), "/tmp/creds".to_string())]
            );
        }
    }

    #[test]
    fn repo_access_fails_when_only_the_issue_probe_is_denied() {
        // This is the exact scope-short token case: a
        // repository-scoped token reads the repo fine and 403s on `pr search`,
        // the first issue-category call the PR path makes. The error must name
        // the failing capability, the status, and the scope to add.
        let b = CliBackend::new(Arc::new(
            StubRunner::new()
                .ok(
                    "fj",
                    &view_args("contoso/gadgets"),
                    r#"{"full_name":"Contoso/gadgets"}"#,
                )
                .fail(
                    "fj",
                    &search_args("contoso/gadgets"),
                    1,
                    "unexpected status code 403 Forbidden",
                ),
        ))
        .with_fj_read_retry_waits(NO_WAIT);
        let err = b
            .repo_access("dev.a8n.run", "contoso/gadgets")
            .unwrap_err()
            .to_string();
        assert!(err.contains("pr search"), "got {err}");
        assert!(err.contains("403"), "got {err}");
        assert!(err.contains("read:issue"), "got {err}");
        assert!(err.contains("contoso/gadgets"), "got {err}");
        assert!(err.contains("dev.a8n.run"), "got {err}");
        // The 403 wording points at the scope / unit grant, not at visibility.
        assert!(err.contains("unit permission"), "got {err}");
        assert!(!err.contains("not visible"), "got {err}");
    }

    #[test]
    fn repo_access_404_names_visibility_not_scope() {
        // An invisible private repo answers 404 on the
        // repository probe. The error must name the host, the `owner/repo`, and
        // the permission hypothesis (the bare CLI text names none), and must read
        // differently from the 403 above: adding a scope cannot reveal the repo.
        let runner = Arc::new(StubRunner::new().fail(
            "fj",
            &view_args("contoso/gadgets"),
            1,
            "not found: The target couldn't be found.",
        ));
        let b = CliBackend::new(runner.clone()).with_fj_read_retry_waits(NO_WAIT);
        let err = b
            .repo_access("dev.a8n.run", "contoso/gadgets")
            .unwrap_err()
            .to_string();
        assert!(err.contains("repo view"), "got {err}");
        assert!(err.contains("404"), "got {err}");
        assert!(err.contains("contoso/gadgets"), "got {err}");
        assert!(err.contains("dev.a8n.run"), "got {err}");
        assert!(err.contains("permission"), "got {err}");
        assert!(err.contains("not visible"), "got {err}");
        // The second probe is not attempted once the first one fails, but
        // the first one is itself retried four times before
        // that failure is surfaced.
        assert_eq!(runner.calls.lock().unwrap().len(), 4);
    }

    #[test]
    fn pr_create_failure_names_repo_host_and_permission_cause() {
        // Permissions can change mid-run, past the gather-time
        // preflight. The `fj pr create` 404 is then restated with the repo, the
        // host, and the possible cause instead of the bare CLI text.
        let wd = tempfile::tempdir().unwrap();
        let runner = with_branch_resolution(
            StubRunner::new(),
            "origin/main",
            &["main", "feat/x"],
            &[("feat/x", "abc123\n")],
        );
        let runner = with_remote_state(runner, "feat/x", "abc123", "");
        let runner = with_open_pr_search(runner, "[]")
            .ok(
                "git",
                &[
                    "push",
                    "--no-verify",
                    "--set-upstream",
                    "origin",
                    "feat/x:feat/x",
                ],
                "",
            )
            .ok(
                "git",
                &["log", "-1", "--format=%s", "feat/x"],
                "feat(x): do the thing\n",
            )
            .ok("git", &["log", "-1", "--format=%b", "feat/x"], "#MX-16\n");
        let (runner, scratch) = with_git_dir_scratch(runner, wd.path());
        let body_path = scratch.join(".claude-run-pr-body.md");
        let body_path_str = body_path.to_string_lossy().to_string();
        let runner = runner.fail(
            "fj",
            &[
                "--host",
                "dev.a8n.run",
                "pr",
                "create",
                "feat(x): do the thing",
                "--body-file",
                body_path_str.as_str(),
                "--head",
                "feat/x",
                "--json",
            ],
            1,
            "not found: The target couldn't be found.",
        );
        let b = CliBackend::new(Arc::new(runner));
        let err = b
            .create_pr(wd.path(), "dev.a8n.run", PrStrategy::Branch)
            .unwrap_err()
            .to_string();
        assert!(err.contains("contoso/claude-run"), "got {err}");
        assert!(err.contains("dev.a8n.run"), "got {err}");
        assert!(err.contains("may lack access"), "got {err}");
        // The body file is still cleaned up on the failure path.
        assert!(!body_path.exists());
    }

    #[test]
    fn agit_pr_create_failure_also_names_repo_host_and_cause() {
        // The AGit create path is the sibling of the branch path and
        // gets the same restatement; the repo is read from `origin` on failure.
        let b = CliBackend::new(Arc::new(with_branch_resolution(
            StubRunner::new()
                .fail(
                    "fj",
                    &["--host", "dev.a8n.run", "pr", "create", "-aA", "--json"],
                    1,
                    "not found: The target couldn't be found.",
                )
                .ok(
                    "git",
                    &["remote", "get-url", "origin"],
                    "https://dev.a8n.run/contoso/gadgets.git",
                )
                .ok("git", &["log", "-1", "--format=%s", "HEAD"], "fix: x\n")
                .ok(
                    "git",
                    &["log", "-1", "--format=%b", "HEAD"],
                    "work\n\n#PROJ-1\n",
                ),
            "origin/main",
            &["main", "fix/x"],
            &[("fix/x", "aaa\n")],
        )));
        let err = b
            .create_pr(Path::new("/tmp/wd"), "dev.a8n.run", PrStrategy::Agit)
            .unwrap_err()
            .to_string();
        assert!(err.contains("contoso/gadgets"), "got {err}");
        assert!(err.contains("dev.a8n.run"), "got {err}");
        assert!(err.contains("may lack access"), "got {err}");
    }

    #[test]
    fn clone_url_unknown_host_errors() {
        let dir = tempfile::tempdir().unwrap();
        let keys = dir.path().join("keys.json");
        std::fs::write(&keys, r#"{"hosts":{}}"#).unwrap();
        let b = CliBackend::new(Arc::new(StubRunner::new())).with_keys_path(&keys);
        assert!(b.clone_url("dev.a8n.run", "x/y").is_err());
    }

    // ---- `fj actions logs` ------------------------------------

    use crate::forge_log::{ActionLogClient, RunLogsOutcome};

    const LOGS_ARGS: &[&str] = &[
        "--host",
        "dev.a8n.run",
        "actions",
        "logs",
        "--repo",
        "contoso/claude-run",
        "--json",
        "889",
    ];

    /// The document `fj actions logs --json` emits, verified against
    /// `fj v0.13.0` on dev.a8n.run.
    const LOGS_JSON: &str = r#"{"run_number":889,"jobs":[{"name":"fmt + clippy","status":"failure","log":"boom\n"},{"name":"deploy","status":"skipped","log":""}]}"#;

    #[test]
    fn action_logs_parses_the_json_document() {
        let runner = Arc::new(StubRunner::new().ok("fj", LOGS_ARGS, LOGS_JSON));
        let logs = FjForgeReads::new(runner);
        let out = logs.run_logs("dev.a8n.run", "contoso/claude-run", 889, None);
        let RunLogsOutcome::Fetched(jobs) = out else {
            panic!("expected Fetched, got {out:?}");
        };
        assert_eq!(jobs.len(), 2);
        assert_eq!(jobs[0].name, "fmt + clippy");
        assert_eq!(jobs[0].status, "failure");
        assert_eq!(jobs[0].log, "boom\n");
        // A never-started job's empty log rides along; it is not a miss.
        assert_eq!(jobs[1].log, "");
    }

    #[test]
    fn action_logs_injects_the_token_through_a_temp_single_host_keys_json() {
        // The resolved `log_token_ref` reaches the `fj` child only,
        // through a temp `keys.json` carrying that one secret and nothing else.
        // It is never a process argument.
        let runner = Arc::new(StubRunner::new().ok("fj", LOGS_ARGS, LOGS_JSON));
        let logs = FjForgeReads::new(runner.clone());
        let out = logs.run_logs("dev.a8n.run", "contoso/claude-run", 889, Some("test-pat"));
        assert!(matches!(out, RunLogsOutcome::Fetched(_)), "{out:?}");

        let envs = runner.envs.lock().unwrap();
        let (_, env) = envs.iter().find(|(b, _)| b == "fj").expect("fj child ran");
        let (_, xdg) = env
            .iter()
            .find(|(k, _)| k == "XDG_DATA_HOME")
            .expect("XDG_DATA_HOME injected");
        assert_eq!(env.len(), 1, "only the key-store override is injected");
        // The store the child would read carries the one host and one token. It
        // is removed when the call returns, so read it back from the recorded
        // path only to prove the path shape; the content check is on the writer.
        assert!(xdg.contains("claude-run-fj-"), "temp store path: {xdg}");
        // No argument carries the token.
        assert!(
            !LOGS_ARGS.iter().any(|a| a.contains("test-pat")),
            "token is never a process argument"
        );
    }

    #[test]
    fn temp_fj_keys_carries_only_that_host_and_token() {
        // The store the log fetch writes has exactly one host entry, and its
        // token is the per-call one (shape: type / name / token).
        let keys = crate::secrets::TempFjKeys::create("dev.a8n.run", "test-pat").unwrap();
        let path = std::path::PathBuf::from(keys.xdg_data_home())
            .join("forgejo-cli")
            .join("keys.json");
        let raw = std::fs::read_to_string(&path).unwrap();
        let doc: serde_json::Value = serde_json::from_str(&raw).unwrap();
        let hosts = doc.get("hosts").unwrap().as_object().unwrap();
        assert_eq!(hosts.len(), 1, "one host only: {raw}");
        assert_eq!(
            hosts["dev.a8n.run"]["token"].as_str(),
            Some("test-pat"),
            "{raw}"
        );
        drop(keys);
        assert!(!path.exists(), "the temp store is removed on drop");
    }

    #[test]
    fn a_run_fj_cannot_find_is_not_found_so_the_fetch_retries() {
        // `fj` reports an unresolvable run as `no action run #N on <repo>`; that
        // is the retryable "logs have not flushed yet / pruned" case.
        let runner = Arc::new(StubRunner::new().fail(
            "fj",
            LOGS_ARGS,
            1,
            "Error: no action run #889 on contoso/claude-run\n",
        ));
        let out = FjForgeReads::new(runner)
            .with_fj_read_retry_waits(NO_WAIT)
            .run_logs("dev.a8n.run", "contoso/claude-run", 889, None);
        assert!(
            matches!(&out, RunLogsOutcome::NotFound(r) if r.contains("no action run")),
            "{out:?}"
        );
    }

    #[test]
    fn a_rejected_or_unscoped_token_is_auth_denied() {
        for (code, needle) in [(401, "401"), (403, "403")] {
            let runner = Arc::new(StubRunner::new().fail(
                "fj",
                LOGS_ARGS,
                1,
                &format!("Error: unexpected status code {code} Unauthorized\n"),
            ));
            let out = FjForgeReads::new(runner)
                .with_fj_read_retry_waits(NO_WAIT)
                .run_logs("dev.a8n.run", "contoso/claude-run", 889, None);
            assert!(
                matches!(&out, RunLogsOutcome::AuthDenied(r) if r.contains(needle)),
                "{out:?}"
            );
        }
    }

    #[test]
    fn a_404_is_not_found_not_a_fault() {
        // A private repo read without a token 404s; so does a pruned run.
        let runner = Arc::new(StubRunner::new().fail(
            "fj",
            LOGS_ARGS,
            1,
            "Error: unexpected status code 404 Not Found\n",
        ));
        let out = FjForgeReads::new(runner)
            .with_fj_read_retry_waits(NO_WAIT)
            .run_logs("dev.a8n.run", "contoso/claude-run", 889, None);
        assert!(matches!(out, RunLogsOutcome::NotFound(_)), "{out:?}");
    }

    #[test]
    fn a_missing_fj_or_unparseable_output_is_a_fault() {
        let runner = Arc::new(StubRunner::new().missing("fj"));
        let out =
            FjForgeReads::new(runner).run_logs("dev.a8n.run", "contoso/claude-run", 889, None);
        assert!(matches!(out, RunLogsOutcome::Failed(_)), "{out:?}");

        let runner = Arc::new(StubRunner::new().ok("fj", LOGS_ARGS, "not json"));
        let out =
            FjForgeReads::new(runner).run_logs("dev.a8n.run", "contoso/claude-run", 889, None);
        assert!(
            matches!(&out, RunLogsOutcome::Failed(r) if r.contains("parsing")),
            "{out:?}"
        );
    }

    // ---- `fj actions runs` ----------------------------

    use crate::forge_log::{ActionRunsClient, RepoFileClient, RunsListOutcome};

    const RUNS_REPO: &str = "initech/chat";
    const RUNS_MAX_PAGES: u32 = 40;

    /// The argv for one `fj actions runs` page, as the client builds it.
    fn runs_args(page: &str) -> Vec<String> {
        [
            "--host",
            "dev.a8n.run",
            "actions",
            "runs",
            "--repo",
            RUNS_REPO,
            "--json",
            "--page",
            page,
            "--limit",
            "50",
        ]
        .iter()
        .map(|s| s.to_string())
        .collect()
    }

    /// A `fj actions runs --json` page carrying `count` runs.
    fn runs_page(count: usize, first_id: i64, branch: &str) -> String {
        let items: Vec<String> = (0..count)
            .map(|n| {
                let id = first_id + n as i64;
                format!(
                    r#"{{"id":{id},"run_number":{id},"index_in_repo":{id},"workflow_id":"ci.yml","head_branch":"{branch}","status":"success","conclusion":"success","html_url":"https://dev.a8n.run/{RUNS_REPO}/actions/runs/{id}"}}"#
                )
            })
            .collect();
        format!(
            r#"{{"total_count":{},"runs":[{}]}}"#,
            items.len(),
            items.join(",")
        )
    }

    /// Register a canned page response on the stub runner.
    fn with_runs_page(runner: StubRunner, page: &str, body: &str) -> StubRunner {
        let args = runs_args(page);
        let args: Vec<&str> = args.iter().map(String::as_str).collect();
        runner.ok("fj", &args, body)
    }

    #[test]
    fn runs_list_pages_until_a_short_page() {
        // A full first page (50 runs) then a short second page ends paging.
        let runner = with_runs_page(StubRunner::new(), "1", &runs_page(50, 90000, "main"));
        let runner = with_runs_page(runner, "2", &runs_page(1, 21077, "feature"));
        let runner = Arc::new(runner);
        let out = FjForgeReads::new(runner.clone()).list_runs(
            "dev.a8n.run",
            RUNS_REPO,
            RUNS_MAX_PAGES,
            Some("test-pat"),
        );
        let RunsListOutcome::Resolved(entries) = out else {
            panic!("expected Resolved, got {out:?}");
        };
        assert_eq!(entries.len(), 51);
        let calls = runner.calls.lock().unwrap();
        assert_eq!(calls.len(), 2, "stopped at the short page: {calls:?}");
        assert!(calls[0].contains("actions runs --repo initech/chat --json --page 1"));
        // The token is never a process argument.
        assert!(!calls.iter().any(|c| c.contains("test-pat")), "{calls:?}");
    }

    #[test]
    fn runs_list_auth_denied_on_the_first_page_is_terminal() {
        for (code, expected) in [(401, 401u16), (403, 403u16)] {
            let args = runs_args("1");
            let args: Vec<&str> = args.iter().map(String::as_str).collect();
            let runner = Arc::new(StubRunner::new().fail(
                "fj",
                &args,
                1,
                &format!("Error: unexpected status code {code} Unauthorized\n"),
            ));
            let out = FjForgeReads::new(runner.clone())
                .with_fj_read_retry_waits(NO_WAIT)
                .list_runs("dev.a8n.run", RUNS_REPO, RUNS_MAX_PAGES, Some("test-pat"));
            assert_eq!(out, RunsListOutcome::AuthDenied(expected));
            assert_eq!(
                runner.calls.lock().unwrap().len(),
                4,
                "terminal: no second page, but the first page's own call is retried up to four times"
            );
        }
    }

    #[test]
    fn runs_list_error_after_the_first_page_returns_what_was_collected() {
        // Page 1 full (so paging continues), page 2 fails: keep page-1 entries.
        let runner = with_runs_page(StubRunner::new(), "1", &runs_page(50, 90000, "main"));
        let args = runs_args("2");
        let args: Vec<&str> = args.iter().map(String::as_str).collect();
        let runner = Arc::new(runner.fail("fj", &args, 1, "Error: connection refused\n"));
        let out = FjForgeReads::new(runner)
            .with_fj_read_retry_waits(NO_WAIT)
            .list_runs("dev.a8n.run", RUNS_REPO, RUNS_MAX_PAGES, Some("test-pat"));
        let RunsListOutcome::Resolved(entries) = out else {
            panic!("expected Resolved with the collected page-1 entries, got {out:?}");
        };
        assert_eq!(entries.len(), 50);
    }

    #[test]
    fn runs_list_injects_the_token_through_a_temp_single_host_keys_json() {
        let runner = Arc::new(with_runs_page(
            StubRunner::new(),
            "1",
            &runs_page(1, 90000, "main"),
        ));
        let out = FjForgeReads::new(runner.clone()).list_runs(
            "dev.a8n.run",
            RUNS_REPO,
            RUNS_MAX_PAGES,
            Some("test-pat"),
        );
        assert!(matches!(out, RunsListOutcome::Resolved(_)), "{out:?}");
        let envs = runner.envs.lock().unwrap();
        let (_, env) = envs.iter().find(|(b, _)| b == "fj").expect("fj child ran");
        assert_eq!(env.len(), 1, "only the key-store override is injected");
        let (_, xdg) = env
            .iter()
            .find(|(k, _)| k == "XDG_DATA_HOME")
            .expect("XDG_DATA_HOME injected");
        assert!(xdg.contains("claude-run-fj-"), "temp store path: {xdg}");
    }

    #[test]
    fn a_public_repo_runs_scan_injects_no_credential() {
        let runner = Arc::new(with_runs_page(
            StubRunner::new(),
            "1",
            &runs_page(1, 90000, "main"),
        ));
        let out = FjForgeReads::new(runner.clone()).list_runs(
            "dev.a8n.run",
            RUNS_REPO,
            RUNS_MAX_PAGES,
            None,
        );
        assert!(matches!(out, RunsListOutcome::Resolved(_)), "{out:?}");
        let envs = runner.envs.lock().unwrap();
        let (_, env) = envs.iter().find(|(b, _)| b == "fj").expect("fj child ran");
        assert!(env.is_empty(), "no env injected without a token: {env:?}");
    }

    // ---- `fj actions runs --run-number` (one run's timing) ----

    /// The argv for the single-run timing read, as the client builds it.
    const TIMING_ARGS: &[&str] = &[
        "--host",
        "dev.a8n.run",
        "actions",
        "runs",
        "--repo",
        RUNS_REPO,
        "--json",
        "--run-number",
        "4034",
    ];

    #[test]
    fn run_timing_reads_one_run_and_never_pages() {
        let body = r#"{"total_count":1,"runs":[{"id":21077,"index_in_repo":4034,"started":"2026-08-20T20:03:13+02:00","stopped":"2026-08-20T20:27:31+02:00","status":"failure"}]}"#;
        let runner = Arc::new(StubRunner::new().ok("fj", TIMING_ARGS, body));
        let t = FjForgeReads::new(runner.clone())
            .run_timing("dev.a8n.run", RUNS_REPO, 4034, Some("test-pat"))
            .expect("timing read");
        assert_eq!(t.started, "2026-08-20T20:03:13+02:00");
        assert_eq!(t.stopped, "2026-08-20T20:27:31+02:00");
        let calls = runner.calls.lock().unwrap();
        assert_eq!(calls.len(), 1, "one call, no paging: {calls:?}");
        // The token is never a process argument.
        assert!(!calls.iter().any(|c| c.contains("test-pat")), "{calls:?}");
    }

    #[test]
    fn run_timing_reports_a_failed_call_as_an_err_with_the_reason() {
        let runner = Arc::new(StubRunner::new().fail(
            "fj",
            TIMING_ARGS,
            1,
            "Error: unexpected status code 404 Not Found\n",
        ));
        let e = FjForgeReads::new(runner)
            .with_fj_read_retry_waits(NO_WAIT)
            .run_timing("dev.a8n.run", RUNS_REPO, 4034, Some("test-pat"))
            .unwrap_err();
        assert!(e.contains("404"), "the reason names the failure: {e}");
    }

    // ---- `fj repo file` -------------------------------

    const FILE_ARGS: &[&str] = &[
        "--host",
        "dev.a8n.run",
        "repo",
        "file",
        ".forgejo/workflows/check.yml",
        "--ref",
        "a456a957",
        "--repo",
        RUNS_REPO,
    ];

    #[test]
    fn repo_file_returns_the_bytes_fj_wrote_to_stdout() {
        let yaml = "name: check\njobs:\n  check:\n    steps: []\n";
        let runner = Arc::new(StubRunner::new().ok("fj", FILE_ARGS, yaml));
        let out = FjForgeReads::new(runner.clone())
            .read_file(
                "dev.a8n.run",
                RUNS_REPO,
                ".forgejo/workflows/check.yml",
                "a456a957",
                Some("test-pat"),
            )
            .expect("the file resolves");
        assert_eq!(out, yaml, "no `--json`, so the bytes arrive unchanged");
        // The token rides in the temp key store, never in argv.
        let calls = runner.calls.lock().unwrap();
        assert!(!calls.iter().any(|c| c.contains("test-pat")), "{calls:?}");
        let envs = runner.envs.lock().unwrap();
        let (_, env) = envs.iter().find(|(b, _)| b == "fj").expect("fj child ran");
        assert!(env.iter().any(|(k, _)| k == "XDG_DATA_HOME"));
    }

    #[test]
    fn a_missing_path_is_an_error_the_caller_can_step_past() {
        // Maps the raw endpoint's 404 to a message naming path and ref.
        let runner = Arc::new(StubRunner::new().fail(
            "fj",
            FILE_ARGS,
            1,
            "Error: cannot read `.forgejo/workflows/check.yml` at ref `a456a957` in initech/chat\n",
        ));
        let err = FjForgeReads::new(runner)
            .with_fj_read_retry_waits(NO_WAIT)
            .read_file(
                "dev.a8n.run",
                RUNS_REPO,
                ".forgejo/workflows/check.yml",
                "a456a957",
                Some("test-pat"),
            )
            .expect_err("a missing path must not read as content");
        assert!(err.contains("check.yml"), "{err}");
    }

    /// Regression (ALPHA-726 shape): a resumed-PR clone pins the
    /// feature branch, which `git clone --branch` turns into
    /// `--single-branch`. That used to leave no `origin/HEAD` in
    /// `provider::shallow_clone`, so `resolve_feature_branch`'s first command
    /// failed outright. With the fix, the pinned clone still carries
    /// `origin/HEAD`, and `resolve_feature_branch` finds the feature branch.
    #[test]
    fn resolve_feature_branch_succeeds_on_a_pinned_resume_clone() {
        let tmp = tempfile::tempdir().unwrap();
        let origin = tmp.path().join("origin");
        std::fs::create_dir_all(&origin).unwrap();
        let git_in = |dir: &Path, args: &[&str]| {
            let _path_guard = crate::testutil::path_env_lock();
            let out = std::process::Command::new("git")
                .arg("-C")
                .arg(dir)
                .args(args)
                .output()
                .unwrap();
            assert!(
                out.status.success(),
                "git {args:?}: {}",
                String::from_utf8_lossy(&out.stderr)
            );
        };
        git_in(&origin, &["init", "-q", "-b", "main"]);
        git_in(&origin, &["config", "user.name", "t"]);
        git_in(&origin, &["config", "user.email", "t@t.example"]);
        std::fs::write(origin.join("f.txt"), "x").unwrap();
        git_in(&origin, &["add", "."]);
        git_in(&origin, &["commit", "-q", "-m", "init"]);
        git_in(&origin, &["checkout", "-q", "-b", "feat"]);
        std::fs::write(origin.join("g.txt"), "y").unwrap();
        git_in(&origin, &["add", "."]);
        git_in(&origin, &["commit", "-q", "-m", "feat commit"]);
        // The origin repo's own checked-out branch is what a `file://` clone's
        // remote HEAD follows; leave it back on `main`.
        git_in(&origin, &["checkout", "-q", "main"]);

        let url = format!("file://{}", origin.display());
        let clone = tmp.path().join("clone");
        crate::provider::shallow_clone(&url, Some("feat"), &clone, 50).unwrap();

        let b = CliBackend::new(Arc::new(ProcessRunner::new()));
        let branch = b.resolve_feature_branch(&clone).unwrap();
        assert_eq!(branch, "feat");
    }

    /// Shared fixture for the `scan_tracker_refs` tests below: an origin with
    /// a `main` branch and a `feat` branch checked out, ready for the test to
    /// add its own commits before cloning.
    fn tracker_scan_origin(tmp: &Path) -> std::path::PathBuf {
        let origin = tmp.join("origin");
        std::fs::create_dir_all(&origin).unwrap();
        let git_in = |args: &[&str]| {
            let _path_guard = crate::testutil::path_env_lock();
            let out = std::process::Command::new("git")
                .arg("-C")
                .arg(&origin)
                .args(args)
                .output()
                .unwrap();
            assert!(
                out.status.success(),
                "git {args:?}: {}",
                String::from_utf8_lossy(&out.stderr)
            );
        };
        git_in(&["init", "-q", "-b", "main"]);
        git_in(&["config", "user.name", "t"]);
        git_in(&["config", "user.email", "t@t.example"]);
        std::fs::write(origin.join("f.txt"), "x").unwrap();
        git_in(&["add", "."]);
        git_in(&["commit", "-q", "-m", "init"]);
        origin
    }

    #[test]
    fn scan_tracker_refs_finds_nothing_in_a_clean_branch_and_body() {
        let tmp = tempfile::tempdir().unwrap();
        let origin = tracker_scan_origin(tmp.path());
        let git_in = |dir: &Path, args: &[&str]| {
            let _path_guard = crate::testutil::path_env_lock();
            let out = std::process::Command::new("git")
                .arg("-C")
                .arg(dir)
                .args(args)
                .output()
                .unwrap();
            assert!(
                out.status.success(),
                "git {args:?}: {}",
                String::from_utf8_lossy(&out.stderr)
            );
        };
        git_in(&origin, &["checkout", "-q", "-b", "feat/add-widget"]);
        std::fs::write(origin.join("g.txt"), "y").unwrap();
        git_in(&origin, &["add", "."]);
        git_in(&origin, &["commit", "-q", "-m", "Add the widget module"]);
        git_in(&origin, &["checkout", "-q", "main"]);

        let url = format!("file://{}", origin.display());
        let clone = tmp.path().join("clone");
        crate::provider::shallow_clone(&url, Some("feat/add-widget"), &clone, 50).unwrap();

        let b = CliBackend::new(Arc::new(ProcessRunner::new()));
        let hits = b
            .scan_tracker_refs(&clone, Some(("Add the widget module", "A plain PR body.")))
            .unwrap();
        assert_eq!(hits, Vec::<String>::new());
    }

    #[test]
    fn scan_tracker_refs_finds_a_key_in_a_commit_message() {
        let tmp = tempfile::tempdir().unwrap();
        let origin = tracker_scan_origin(tmp.path());
        let git_in = |dir: &Path, args: &[&str]| {
            let _path_guard = crate::testutil::path_env_lock();
            let out = std::process::Command::new("git")
                .arg("-C")
                .arg(dir)
                .args(args)
                .output()
                .unwrap();
            assert!(
                out.status.success(),
                "git {args:?}: {}",
                String::from_utf8_lossy(&out.stderr)
            );
        };
        git_in(&origin, &["checkout", "-q", "-b", "feat/add-widget"]);
        std::fs::write(origin.join("g.txt"), "y").unwrap();
        git_in(&origin, &["add", "."]);
        git_in(
            &origin,
            &["commit", "-q", "-m", "Add the widget module\n\n#WEB-123"],
        );
        git_in(&origin, &["checkout", "-q", "main"]);

        let url = format!("file://{}", origin.display());
        let clone = tmp.path().join("clone");
        crate::provider::shallow_clone(&url, Some("feat/add-widget"), &clone, 50).unwrap();

        let b = CliBackend::new(Arc::new(ProcessRunner::new()));
        let hits = b.scan_tracker_refs(&clone, None).unwrap();
        assert_eq!(hits, vec!["WEB-123".to_string()]);
    }

    #[test]
    fn scan_tracker_refs_finds_a_key_in_the_branch_name() {
        let tmp = tempfile::tempdir().unwrap();
        let origin = tracker_scan_origin(tmp.path());
        let git_in = |dir: &Path, args: &[&str]| {
            let _path_guard = crate::testutil::path_env_lock();
            let out = std::process::Command::new("git")
                .arg("-C")
                .arg(dir)
                .args(args)
                .output()
                .unwrap();
            assert!(
                out.status.success(),
                "git {args:?}: {}",
                String::from_utf8_lossy(&out.stderr)
            );
        };
        git_in(&origin, &["checkout", "-q", "-b", "fix/WEB-9-widget"]);
        std::fs::write(origin.join("g.txt"), "y").unwrap();
        git_in(&origin, &["add", "."]);
        git_in(&origin, &["commit", "-q", "-m", "Add the widget module"]);
        git_in(&origin, &["checkout", "-q", "main"]);

        let url = format!("file://{}", origin.display());
        let clone = tmp.path().join("clone");
        crate::provider::shallow_clone(&url, Some("fix/WEB-9-widget"), &clone, 50).unwrap();

        let b = CliBackend::new(Arc::new(ProcessRunner::new()));
        let hits = b.scan_tracker_refs(&clone, None).unwrap();
        assert_eq!(hits, vec!["WEB-9".to_string()]);
    }

    #[test]
    fn scan_tracker_refs_finds_a_key_in_the_pr_title_or_body() {
        let tmp = tempfile::tempdir().unwrap();
        let origin = tracker_scan_origin(tmp.path());
        let git_in = |dir: &Path, args: &[&str]| {
            let _path_guard = crate::testutil::path_env_lock();
            let out = std::process::Command::new("git")
                .arg("-C")
                .arg(dir)
                .args(args)
                .output()
                .unwrap();
            assert!(
                out.status.success(),
                "git {args:?}: {}",
                String::from_utf8_lossy(&out.stderr)
            );
        };
        git_in(&origin, &["checkout", "-q", "-b", "feat/add-widget"]);
        std::fs::write(origin.join("g.txt"), "y").unwrap();
        git_in(&origin, &["add", "."]);
        git_in(&origin, &["commit", "-q", "-m", "Add the widget module"]);
        git_in(&origin, &["checkout", "-q", "main"]);

        let url = format!("file://{}", origin.display());
        let clone = tmp.path().join("clone");
        crate::provider::shallow_clone(&url, Some("feat/add-widget"), &clone, 50).unwrap();

        let b = CliBackend::new(Arc::new(ProcessRunner::new()));
        let hits = b
            .scan_tracker_refs(
                &clone,
                Some(("Add the widget module", "See TASK-42 for context.")),
            )
            .unwrap();
        assert_eq!(hits, vec!["TASK-42".to_string()]);
    }

    #[test]
    fn scan_tracker_refs_returns_empty_when_no_feature_branch_exists_yet() {
        let tmp = tempfile::tempdir().unwrap();
        let origin = tracker_scan_origin(tmp.path());
        let url = format!("file://{}", origin.display());
        let clone = tmp.path().join("clone");
        crate::provider::shallow_clone(&url, None, &clone, 50).unwrap();

        let b = CliBackend::new(Arc::new(ProcessRunner::new()));
        let hits = b.scan_tracker_refs(&clone, None).unwrap();
        assert_eq!(hits, Vec::<String>::new());
    }

    // `unwrap_prose` reflows hard-wrapped commit-body prose so the
    // PR description Forgejo renders uses the full page width.

    #[test]
    fn unwrap_prose_joins_pms_1281_body_to_one_paragraph_line() {
        let body = "compose.dev.yml pinned name: dev-billing while every container, volume\n\
                    and network was already ${USER}-suffixed, so the project itself was\n\
                    shared: a docker compose run under one USER could treat another\n\
                    developer's network as an orphan of the same project (or wipe their\n\
                    volumes via just down / just dev-clean). Make the project name\n\
                    dev-billing-${USER} so each developer's stack is its own project, and\n\
                    document the one-time migration step in CLAUDE.md.\n\
                    \n\
                    #ALPHA-1281\n\
                    \n\
                    Co-Authored-By: Claude Sonnet 5 <noreply@anthropic.com>";
        let expected = "compose.dev.yml pinned name: dev-billing while every container, volume and network was already ${USER}-suffixed, so the project itself was shared: a docker compose run under one USER could treat another developer's network as an orphan of the same project (or wipe their volumes via just down / just dev-clean). Make the project name dev-billing-${USER} so each developer's stack is its own project, and document the one-time migration step in CLAUDE.md.\n\
                        \n\
                        #ALPHA-1281\n\
                        \n\
                        Co-Authored-By: Claude Sonnet 5 <noreply@anthropic.com>";
        assert_eq!(unwrap_prose(body), expected);
    }

    #[test]
    fn unwrap_prose_leaves_a_fenced_code_block_untouched() {
        let body = "Summary line.\n\
                    \n\
                    ```\n\
                    line one\n\
                    \n\
                    line two, not joined\n\
                    ```\n\
                    \n\
                    #KEY-1";
        assert_eq!(unwrap_prose(body), body);
    }

    #[test]
    fn unwrap_prose_keeps_heading_separate_and_joins_its_paragraph() {
        let body = "## Summary\n\
                    This is a wrapped\n\
                    paragraph that should\n\
                    become one line.";
        let expected = "## Summary\nThis is a wrapped paragraph that should become one line.";
        assert_eq!(unwrap_prose(body), expected);
    }

    #[test]
    fn unwrap_prose_joins_list_item_continuation_but_not_the_next_item() {
        let body = "- first item wraps\n\
                    onto this line\n\
                    - second item stays separate";
        let expected = "- first item wraps onto this line\n- second item stays separate";
        assert_eq!(unwrap_prose(body), expected);
    }

    #[test]
    fn unwrap_prose_keeps_closes_and_issue_ref_on_their_own_lines() {
        let body = "Summary.\n\
                    \n\
                    Closes\n\
                    #KEY-2";
        assert_eq!(unwrap_prose(body), body);
    }

    #[test]
    fn unwrap_prose_respects_a_trailing_two_space_hard_break() {
        let body = "First line.  \nSecond line, kept separate.";
        assert_eq!(unwrap_prose(body), body);
    }

    #[test]
    fn unwrap_prose_leaves_an_already_unwrapped_body_unchanged() {
        let body = "## Summary\n\
                    Already one line per paragraph.\n\
                    \n\
                    Closes\n\
                    #KEY-3\n\
                    \n\
                    Co-Authored-By: Claude Sonnet 5 <noreply@anthropic.com>";
        assert_eq!(unwrap_prose(body), body);
    }

    /// A `CommandRunner` that forwards every call to `inner`, but
    /// captures the `--body-file` scratch file's content the instant `fj pr
    /// create` runs, before `find_or_create_pr`'s own cleanup deletes it.
    struct BodyCapturingRunner {
        inner: StubRunner,
        body_path: PathBuf,
        captured: Arc<Mutex<Option<String>>>,
    }

    impl CommandRunner for BodyCapturingRunner {
        fn run_in_env(
            &self,
            dir: Option<&Path>,
            binary: &str,
            args: &[&str],
            envs: &[(&str, &str)],
        ) -> Result<CmdOutput> {
            if binary == "fj" && args.contains(&"create") {
                *self.captured.lock().unwrap() =
                    Some(std::fs::read_to_string(&self.body_path).unwrap());
            }
            self.inner.run_in_env(dir, binary, args, envs)
        }
    }

    #[test]
    fn create_pr_branch_writes_the_reflowed_body_to_the_scratch_file() {
        let wd = tempfile::tempdir().unwrap();
        let runner = with_branch_resolution(
            StubRunner::new(),
            "origin/main",
            &["main", "feat/x"],
            &[("feat/x", "abc123\n")],
        );
        let runner = with_remote_state(runner, "feat/x", "abc123", "");
        let runner = with_open_pr_search(runner, "[]")
            .ok(
                "git",
                &[
                    "push",
                    "--no-verify",
                    "--set-upstream",
                    "origin",
                    "feat/x:feat/x",
                ],
                "",
            )
            .ok(
                "git",
                &["log", "-1", "--format=%s", "feat/x"],
                "feat(x): do the thing\n",
            )
            .ok(
                "git",
                &["log", "-1", "--format=%b", "feat/x"],
                "Wrapped line one\nwrapped line two.\n\n#MX-16\n",
            );
        let (runner, scratch) = with_git_dir_scratch(runner, wd.path());
        let body_path = scratch.join(".claude-run-pr-body.md");
        let body_path_str = body_path.to_string_lossy().to_string();
        let runner = runner.ok(
            "fj",
            &[
                "--host",
                "dev.a8n.run",
                "pr",
                "create",
                "feat(x): do the thing",
                "--body-file",
                body_path_str.as_str(),
                "--head",
                "feat/x",
                "--json",
            ],
            r#"{"number":77,"html_url":"https://dev.a8n.run/n/c/pulls/77"}"#,
        );
        let captured = Arc::new(Mutex::new(None));
        let capturing = BodyCapturingRunner {
            inner: runner,
            body_path,
            captured: captured.clone(),
        };
        let b = CliBackend::new(Arc::new(capturing));
        let pr = b
            .create_pr(wd.path(), "dev.a8n.run", PrStrategy::Branch)
            .unwrap();
        assert_eq!(pr.number, Some(77));
        assert_eq!(
            captured.lock().unwrap().as_deref(),
            Some("Wrapped line one wrapped line two.\n\n#MX-16")
        );
    }
}
