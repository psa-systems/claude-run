//! SPEC-8.2.1 through SPEC-8.2.4: GitHub `Forge` backend.
//!
//! The native YouTrack handler opens PRs through the [`Forge`](super::Forge)
//! trait. The CLI backend ([`super::CliBackend`]) speaks only the Forgejo/Gitea
//! API via `fj`, so a GitHub-hosted repo cannot open a PR through it. This
//! module adds [`GithubForge`], selected automatically when a job's resolved
//! `repo_host` is a GitHub host ([`is_github_host`]); every other host keeps
//! using `fj` unchanged.
//!
//! Unlike `fj -aA` (AGit + autofill, no separate push), GitHub has no AGit
//! equivalent, so [`GithubForge::create_pr`] pushes the working branch first,
//! then opens the PR. PR creation walks [`super::GITHUB_PRIORITY`] (`[Mcp, Gh]`):
//! it prefers GitHub's remote MCP (`create_pull_request`) and falls back to the
//! `gh` CLI when the MCP endpoint is unreachable. With neither usable it returns
//! [`Error::NoBackend`] listing both attempts.
//!
//! Credentials follow the `token_ref` pattern: an injected GitHub PAT
//! (`repo` + `pull_request` scope) is used as the MCP bearer, the `gh` child's
//! `GH_TOKEN`, and the authenticated push URL. When unset, the push and `gh`
//! fall back to host git / `gh` auth.
//!
//! The HTTP/TLS stack is `reqwest` + rustls (no second stack, keeping the
//! static musl build OpenSSL-free). The `Forge` trait is
//! synchronous, so [`HttpMcpTransport`] runs the blocking request on a dedicated
//! thread to stay clear of the handler's async runtime.

use std::path::Path;
use std::sync::Arc;

use serde::Deserialize;
use serde_json::{json, Value};

use super::cli::{
    run_read_retrying, CliBackend, CmdOutput, CommandRunner, DEFAULT_READ_RETRY_WAITS,
};
use super::{
    Backend, BackendKind, Forge, ForgePullRequest, IssueInspect, IssueLink, IssueTracker,
    PullRequest, VcsMapEntry, VcsRepo, GITHUB_PRIORITY,
};
use crate::error::{Error, Result};

/// The canonical public GitHub host.
pub const GITHUB_COM: &str = "github.com";

/// True when `host` (a bare host, no scheme) is GitHub: `github.com` or any host
/// in `extra` (configured GitHub Enterprise hosts). Case-insensitive.
pub fn is_github_host(host: &str, extra: &[String]) -> bool {
    host.eq_ignore_ascii_case(GITHUB_COM) || extra.iter().any(|h| h.eq_ignore_ascii_case(host))
}

/// A PR's web URL built from its host/repo/number, with no forge call. GitHub
/// serves a PR at `/pull/<n>`; Forgejo serves it at `/pulls/<n>`. `host` is a
/// bare host (no scheme); `extra` is the configured GitHub Enterprise hosts,
/// the same list [`is_github_host`] takes everywhere else.
pub fn pr_web_url(host: &str, repo: &str, pr_number: i64, extra: &[String]) -> String {
    let segment = if is_github_host(host, extra) {
        "pull"
    } else {
        "pulls"
    };
    format!("https://{host}/{repo}/{segment}/{pr_number}")
}

/// Write `body` to a scratch file under `std::env::temp_dir()`
/// for a `gh` call that reads its PR body from disk, named uniquely per call
/// (not just per `prefix`) via `tempfile`'s atomic create-with-random-suffix.
/// Two concurrent callers racing on the same logical key (a PR number)
/// therefore never write, read, or remove the same path, unlike a fixed
/// `<prefix>-<key>.md` name.
fn scratch_file(prefix: &str, body: &str) -> Result<tempfile::TempPath> {
    use std::io::Write as _;
    let mut f = tempfile::Builder::new()
        .prefix(&format!("{prefix}-"))
        .suffix(".md")
        .tempfile_in(std::env::temp_dir())?;
    f.write_all(body.as_bytes())?;
    Ok(f.into_temp_path())
}

/// Remove a [`scratch_file`] path, logging anything but a benign
/// already-gone file, exactly like the earlier `remove_file` calls
/// this replaces.
fn remove_scratch_file(scratch: tempfile::TempPath, what: &str) {
    let path = scratch.to_path_buf();
    if let Err(e) = scratch.close() {
        if e.kind() != std::io::ErrorKind::NotFound {
            tracing::error!(path = %path.display(), error = %e, "removing the {what} scratch file failed");
        }
    }
}

/// Run `gh auth token --hostname <host>`, returning the trimmed token or a
/// formatted error naming the failure. Shared by [`GithubForge`] (its own
/// PR/comment push fallback) and [`GhForgeReads`] (its CI-failure log reads),
/// since both fall back to the daemon's own `gh` login the same way.
fn gh_auth_token(
    runner: &dyn CommandRunner,
    gh: &str,
    host: &str,
) -> std::result::Result<String, String> {
    let out = runner
        .run(gh, &["auth", "token", "--hostname", host])
        .map_err(|e| format!("gh auth token --hostname {host} failed: {e}"))?;
    if !out.ok {
        return Err(format!(
            "gh auth token --hostname {host} exited {}: {}",
            out.exit_code,
            out.stderr.trim()
        ));
    }
    let token = out.stdout.trim().to_string();
    if token.is_empty() {
        return Err(format!("gh auth token --hostname {host} returned no token"));
    }
    Ok(token)
}

/// SPEC-8.10.1 through SPEC-8.10.2: transport for the embedded MCP client, the first-priority PR-create
/// path. Seam so the synchronous `Forge` path can be unit-tested with a stub
/// instead of reaching the network.
pub trait McpTransport: Send + Sync {
    /// Probe the endpoint with an `initialize` request. `Ok(())` means reachable;
    /// any error means unreachable, so [`GithubForge`] falls through to `gh`.
    fn initialize(&self, endpoint: &str, token: Option<&str>) -> Result<()>;

    /// Call tool `name` with `arguments`, returning the JSON-RPC `result` value.
    fn call_tool(
        &self,
        endpoint: &str,
        token: Option<&str>,
        name: &str,
        arguments: Value,
    ) -> Result<Value>;
}

/// Real [`McpTransport`]: JSON-RPC over HTTPS with `reqwest` + rustls.
#[derive(Debug, Default, Clone)]
pub struct HttpMcpTransport;

impl HttpMcpTransport {
    pub fn new() -> Self {
        Self
    }

    /// POST a JSON-RPC request and return the parsed envelope. Runs the blocking
    /// reqwest call on a dedicated thread so it never blocks the async runtime
    /// the handler runs under.
    fn rpc(
        &self,
        endpoint: &str,
        token: Option<&str>,
        method: &str,
        params: Value,
    ) -> Result<Value> {
        let endpoint = endpoint.to_string();
        let token = token.map(str::to_string);
        let body = json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": method,
            "params": params,
        })
        .to_string();
        let method = method.to_string();

        let payload = std::thread::spawn(move || -> Result<Value> {
            let client = reqwest::blocking::Client::builder()
                .build()
                .map_err(|e| Error::Other(anyhow::anyhow!("mcp http client: {e}")))?;
            let mut req = client
                .post(&endpoint)
                .header("Content-Type", "application/json")
                .header("Accept", "application/json, text/event-stream")
                .body(body);
            if let Some(t) = &token {
                req = req.bearer_auth(t);
            }
            let resp = req
                .send()
                .map_err(|e| Error::Other(anyhow::anyhow!("mcp request to {endpoint}: {e}")))?;
            let status = resp.status();
            let text = resp
                .text()
                .map_err(|e| Error::Other(anyhow::anyhow!("mcp response body: {e}")))?;
            if !status.is_success() {
                return Err(Error::Other(anyhow::anyhow!(
                    "mcp endpoint {endpoint} returned {status}: {}",
                    text.trim()
                )));
            }
            extract_json(&text)
        })
        .join()
        .map_err(|_| Error::Other(anyhow::anyhow!("mcp transport thread panicked")))??;

        if let Some(err) = payload.get("error") {
            return Err(Error::Other(anyhow::anyhow!("mcp {method} error: {err}")));
        }
        Ok(payload.get("result").cloned().unwrap_or(Value::Null))
    }
}

impl McpTransport for HttpMcpTransport {
    fn initialize(&self, endpoint: &str, token: Option<&str>) -> Result<()> {
        let params = json!({
            "protocolVersion": "2025-03-26",
            "capabilities": {},
            "clientInfo": { "name": "claude-run", "version": env!("CARGO_PKG_VERSION") },
        });
        self.rpc(endpoint, token, "initialize", params)?;
        Ok(())
    }

    fn call_tool(
        &self,
        endpoint: &str,
        token: Option<&str>,
        name: &str,
        arguments: Value,
    ) -> Result<Value> {
        self.rpc(
            endpoint,
            token,
            "tools/call",
            json!({ "name": name, "arguments": arguments }),
        )
    }
}

/// Extract a JSON object from an MCP HTTP response, which may be a plain JSON
/// body or a `text/event-stream` (SSE) frame carrying the JSON in `data:` lines.
fn extract_json(text: &str) -> Result<Value> {
    let trimmed = text.trim_start();
    if trimmed.starts_with('{') {
        return serde_json::from_str(trimmed)
            .map_err(|e| Error::Other(anyhow::anyhow!("mcp response not JSON: {e}")));
    }
    // SSE: keep the last `data:` frame that parses as a JSON object.
    let mut last = None;
    for line in text.lines() {
        if let Some(rest) = line.strip_prefix("data:") {
            let data = rest.trim();
            if data.is_empty() || data == "[DONE]" {
                continue;
            }
            if let Ok(v) = serde_json::from_str::<Value>(data) {
                last = Some(v);
            }
        }
    }
    last.ok_or_else(|| Error::Other(anyhow::anyhow!("no JSON object in MCP response")))
}

/// SPEC-8.2.1 through SPEC-8.2.4, SPEC-8.10.1 through SPEC-8.10.2: GitHub `Forge`: pushes the working branch then opens a
/// PR, preferring the remote MCP and falling back to `gh`.
pub struct GithubForge {
    runner: Arc<dyn CommandRunner>,
    transport: Arc<dyn McpTransport>,
    /// Remote MCP endpoint (e.g. `https://api.githubcopilot.com/mcp/`).
    endpoint: String,
    /// Injected GitHub PAT. `None` falls back to host git / `gh` auth.
    token: Option<String>,
    /// Backend priority for opening the PR. Defaults to [`GITHUB_PRIORITY`].
    priority: Vec<BackendKind>,
    git: String,
    gh: String,
    /// Lazy `gh auth token` fallback result, cached after the first lookup.
    /// Only consulted when `token` is `None`.
    resolved_token: std::sync::Mutex<Option<std::result::Result<String, String>>>,
    /// Wait schedule for a retried git network call. Defaults to
    /// [`crate::provider::GIT_NETWORK_RETRY_WAITS`]; overridable so tests run
    /// with no delay.
    git_retry_waits: [std::time::Duration; 3],
    /// Wait schedule for a retried read-only `gh` call (parity
    /// with the `fj` read retry). Defaults to
    /// [`DEFAULT_READ_RETRY_WAITS`]; overridable so tests run with no delay.
    gh_read_retry_waits: [std::time::Duration; 3],
    /// Operator-visible notices accumulated while serving the job (
    /// a degraded open-PR lookup), mirroring `CliBackend::notices`. Drained by
    /// [`Forge::take_notices`] and persisted as run events.
    notices: std::sync::Mutex<Vec<String>>,
    /// SPEC-3.3.29: how this job writes system references; see
    /// [`crate::provider::SystemRefs`].
    system_refs: std::sync::Mutex<crate::provider::SystemRefs>,
}

impl GithubForge {
    /// Build a GitHub forge with the real HTTP transport.
    pub fn new(runner: Arc<dyn CommandRunner>, endpoint: String, token: Option<String>) -> Self {
        Self::with_transport(runner, Arc::new(HttpMcpTransport::new()), endpoint, token)
    }

    /// Build a GitHub forge with an injectable [`McpTransport`] (tests).
    pub fn with_transport(
        runner: Arc<dyn CommandRunner>,
        transport: Arc<dyn McpTransport>,
        endpoint: String,
        token: Option<String>,
    ) -> Self {
        Self {
            runner,
            transport,
            endpoint,
            token,
            priority: GITHUB_PRIORITY.to_vec(),
            git: "git".to_string(),
            gh: "gh".to_string(),
            resolved_token: std::sync::Mutex::new(None),
            git_retry_waits: crate::provider::GIT_NETWORK_RETRY_WAITS,
            gh_read_retry_waits: DEFAULT_READ_RETRY_WAITS,
            notices: std::sync::Mutex::new(Vec::new()),
            system_refs: std::sync::Mutex::new(crate::provider::SystemRefs::default()),
        }
    }

    /// An owned, independent copy for
    /// [`crate::provider::pr_status_on_thread`]: same runner, transport,
    /// token, binaries and retry schedules. The cached `gh auth token`
    /// fallback is carried over; the notice buffer starts empty (a status
    /// read records none).
    fn status_probe(&self) -> Self {
        let resolved = self
            .resolved_token
            .lock()
            .map(|cached| cached.clone())
            .unwrap_or(None);
        Self {
            runner: self.runner.clone(),
            transport: self.transport.clone(),
            endpoint: self.endpoint.clone(),
            token: self.token.clone(),
            priority: self.priority.clone(),
            git: self.git.clone(),
            gh: self.gh.clone(),
            resolved_token: std::sync::Mutex::new(resolved),
            git_retry_waits: self.git_retry_waits,
            gh_read_retry_waits: self.gh_read_retry_waits,
            notices: std::sync::Mutex::new(Vec::new()),
            system_refs: std::sync::Mutex::new(crate::provider::SystemRefs::default()),
        }
    }

    /// Override the backend priority (tests).
    pub fn with_priority(mut self, priority: Vec<BackendKind>) -> Self {
        self.priority = priority;
        self
    }

    /// Override the git network retry wait schedule (tests set
    /// this to all-zero so a retried push runs with no delay).
    pub fn with_git_retry_waits(mut self, waits: [std::time::Duration; 3]) -> Self {
        self.git_retry_waits = waits;
        self
    }

    /// Override the `gh` read-retry wait schedule (tests set this
    /// to all-zero so a retried read runs with no delay).
    pub fn with_gh_read_retry_waits(mut self, waits: [std::time::Duration; 3]) -> Self {
        self.gh_read_retry_waits = waits;
        self
    }

    /// SPEC-8.4.1 through SPEC-8.4.3: run a read-only `gh` invocation, retried up to four attempts total
    /// (parity with the `fj` read retry). Never used
    /// for a write: a write must fail on its first and only attempt.
    fn run_gh_read(&self, args: &[&str], envs: &[(&str, &str)]) -> Result<CmdOutput> {
        run_read_retrying(
            self.runner.as_ref(),
            &self.gh,
            None,
            args,
            envs,
            &self.gh_read_retry_waits,
        )
    }

    /// Resolve the token to authenticate as. Returns `self.token` directly
    /// when set (never invoking `gh auth token`); otherwise falls back to the
    /// daemon's own `gh` login for `host` via `gh auth token`, caching the
    /// result (success or failure) after the first lookup.
    fn effective_token(&self, host: &str) -> std::result::Result<String, String> {
        if let Some(token) = &self.token {
            return Ok(token.clone());
        }
        let mut cached = self.resolved_token.lock().unwrap();
        if let Some(result) = cached.as_ref() {
            return result.clone();
        }
        let result = gh_auth_token(self.runner.as_ref(), &self.gh, host);
        *cached = Some(result.clone());
        result
    }

    /// Run `git args...` in `workdir`, returning trimmed stdout or a typed error.
    fn git(&self, workdir: &Path, args: &[&str]) -> Result<String> {
        let out = self.runner.run_in(workdir, &self.git, args)?;
        if out.ok {
            Ok(out.stdout.trim().to_string())
        } else {
            Err(Error::CliFailed {
                binary: self.git.clone(),
                args: args.join(" "),
                exit_code: out.exit_code,
                stderr: out.stderr.trim().to_string(),
            })
        }
    }

    /// Resolve the base branch from `origin/HEAD`, falling back to `main` when
    /// the symbolic ref is unset (a shallow clone may not carry it).
    fn detect_base(&self, workdir: &Path) -> String {
        match self.git(workdir, &["rev-parse", "--abbrev-ref", "origin/HEAD"]) {
            Ok(s) => match s.strip_prefix("origin/").filter(|b| !b.is_empty()) {
                Some(b) => b.to_string(),
                None => {
                    tracing::warn!(
                        origin_head = %s,
                        "origin/HEAD resolved to an empty branch name; falling back to main"
                    );
                    "main".to_string()
                }
            },
            Err(e) => {
                tracing::warn!(error = %e, "could not resolve origin/HEAD; falling back to main");
                "main".to_string()
            }
        }
    }

    /// Push the working branch to the GitHub remote. With a resolvable token
    /// (the action's own, or the daemon's `gh` login), push to `origin`
    /// authenticated per invocation through the credential-helper mechanism
    /// (`origin`'s own URL carries no credential after the
    /// post-clone scrub, and the token must never appear in argv); otherwise
    /// fall back to an unauthenticated push against `origin` (host git auth),
    /// warning with both misses named rather than failing silently. Always
    /// `--no-verify`: the runner never runs the repo's `pre-push` hook on any
    /// push of an agent's feature branch.
    /// SPEC-8.5.1 through SPEC-8.5.3: pushes authenticated per invocation via the credential-helper mechanism.
    fn push(&self, workdir: &Path, host: &str, repo: &str, branch: &str) -> Result<()> {
        let refspec = format!("HEAD:{branch}");
        let push_args: Vec<&str> = vec!["push", "--no-verify", "origin", refspec.as_str()];
        let token_url = match self.effective_token(host) {
            Ok(token) => Some(format!("https://x-access-token:{token}@{host}/{repo}.git")),
            Err(e) => {
                tracing::warn!(
                    host,
                    repo,
                    "no github.token_ref on the action and {e}; falling back to origin"
                );
                None
            }
        };
        let secrets = token_url
            .as_deref()
            .map(crate::provider::url_secrets)
            .unwrap_or_default();
        let out =
            crate::provider::retry_git_network("push", &secrets, &self.git_retry_waits, || {
                crate::provider::run_authed_git(
                    self.runner.as_ref(),
                    Some(workdir),
                    &push_args,
                    token_url.as_deref(),
                )
            })?;
        if out.ok {
            Ok(())
        } else {
            Err(Error::CliFailed {
                binary: self.git.clone(),
                args: format!("push <remote> {refspec}"),
                exit_code: out.exit_code,
                stderr: crate::provider::append_stdout_tail(
                    out.stderr.trim(),
                    &out.stdout,
                    &secrets,
                ),
            })
        }
    }

    /// Open the PR via the MCP `create_pull_request` tool. `draft` sets the
    /// real GitHub draft flag (timeout salvage), not a title
    /// convention.
    fn open_via_mcp(
        &self,
        repo: &str,
        branch: &str,
        base: &str,
        title: &str,
        body: &str,
        draft: bool,
    ) -> Result<PullRequest> {
        let (owner, name) = split_repo(repo)?;
        let result = self.transport.call_tool(
            &self.endpoint,
            self.token.as_deref(),
            "create_pull_request",
            json!({
                "owner": owner,
                "repo": name,
                "title": title,
                "head": branch,
                "base": base,
                "body": body,
                "draft": draft,
            }),
        )?;
        parse_pr_from_mcp(&result)
    }

    /// Shared `gh <kind> comment <number> --repo <repo> --body-file <path>`
    /// runner backing [`Forge::pr_comment`] / [`Forge::issue_comment`]. `kind`
    /// is `"pr"` or `"issue"`; both subcommands take an identical shape.
    fn gh_comment(&self, repo: &str, kind: &str, number: u64, body_file: &Path) -> Result<()> {
        let envs: Vec<(&str, &str)> = match &self.token {
            Some(t) => vec![("GH_TOKEN", t.as_str())],
            None => Vec::new(),
        };
        let number_str = number.to_string();
        let body_path = body_file.to_string_lossy().into_owned();
        let args = [
            kind,
            "comment",
            &number_str,
            "--repo",
            repo,
            "--body-file",
            &body_path,
        ];
        let out = self.runner.run_in_env(None, &self.gh, &args, &envs)?;
        if !out.ok {
            return Err(Error::CliFailed {
                binary: self.gh.clone(),
                args: args.join(" "),
                exit_code: out.exit_code,
                stderr: out.stderr.trim().to_string(),
            });
        }
        Ok(())
    }

    /// Open the PR via `gh pr create`, parsing the printed PR URL. `draft`
    /// passes the real `--draft` flag (timeout salvage).
    fn open_via_gh(
        &self,
        workdir: &Path,
        branch: &str,
        base: &str,
        title: &str,
        body: &str,
        draft: bool,
    ) -> Result<PullRequest> {
        let envs: Vec<(&str, &str)> = match &self.token {
            Some(t) => vec![("GH_TOKEN", t.as_str())],
            None => Vec::new(),
        };
        let mut args = vec![
            "pr", "create", "--head", branch, "--base", base, "--title", title, "--body", body,
        ];
        if draft {
            args.push("--draft");
        }
        let out = self
            .runner
            .run_in_env(Some(workdir), &self.gh, &args, &envs)?;
        if !out.ok {
            return Err(Error::CliFailed {
                binary: self.gh.clone(),
                args: "pr create".to_string(),
                exit_code: out.exit_code,
                stderr: out.stderr.trim().to_string(),
            });
        }
        Ok(parse_pr_from_gh(&out.stdout))
    }

    /// SPEC-8.7.1 through SPEC-8.7.5, SPEC-8.10.1 through SPEC-8.10.2: shared body for [`Forge::create_pr`] / [`Forge::create_pr_with_draft`],
    /// validating the tip subject and degrading an open-PR lookup failure to a create.
    /// `body_override`, when `Some` (the timeout-salvage draft body),
    /// is written verbatim instead of the tip commit's own body.
    fn create_pr_impl(
        &self,
        workdir: &Path,
        host: &str,
        draft: bool,
        body_override: Option<&str>,
    ) -> Result<PullRequest> {
        let pushed_at = std::cell::Cell::new(None);
        let mut pr = self.create_pr_inner(workdir, host, draft, body_override, &pushed_at)?;
        pr.push_ended_at = pushed_at.get();
        Ok(pr)
    }

    /// The push-then-open flow; `pushed_at` is set when the push ends so the
    /// caller can time `push` and `pr_create` apart (SPEC-3.14.4).
    fn create_pr_inner(
        &self,
        workdir: &Path,
        host: &str,
        draft: bool,
        body_override: Option<&str>,
        pushed_at: &std::cell::Cell<Option<chrono::DateTime<chrono::Utc>>>,
    ) -> Result<PullRequest> {
        // GitHub has no AGit equivalent: PRs are always branch-backed, so the
        // branch-strategy selector does not apply here and is ignored.
        // Push the branch before opening the PR.
        let repo = parse_owner_repo(&self.git(workdir, &["remote", "get-url", "origin"])?)
            .ok_or_else(|| {
                Error::Other(anyhow::anyhow!(
                    "cannot parse owner/repo from origin remote in {}",
                    workdir.display()
                ))
            })?;
        let branch = self.git(workdir, &["rev-parse", "--abbrev-ref", "HEAD"])?;
        let base = self.detect_base(workdir);
        let title = self.git(workdir, &["log", "-1", "--pretty=format:%s"])?;

        // The subject guard runs before any push. The body
        // guard runs alongside it, but only when `body_override`
        // is `None`: an override (the timeout-salvage draft body) replaces
        // the tip's own body outright, so the tip's `%b` is never read in
        // that case.
        crate::provider::validate_pr_subject(&title, &branch)?;
        let body = match body_override {
            Some(b) => b.to_string(),
            None => {
                let tip_body = self.git(workdir, &["log", "-1", "--pretty=format:%b"])?;
                crate::provider::validate_pr_body(&tip_body, &branch)?;
                self.with_key_block(tip_body, workdir)
            }
        };

        // The push comment names the triggering issue; this
        // layer has no job key passed in directly, so it is read back out of
        // the bare `#<KEY>-N` reference every runner commit body carries.
        // Falls back to the branch name on a commit that
        // somehow carries none (never expected in practice).
        let issue_key = match self.system_refs() {
            crate::provider::SystemRefs::Managed { issue_key, .. } => issue_key,
            crate::provider::SystemRefs::Unmanaged => {
                crate::provider::bare_issue_key(&body).unwrap_or_else(|| branch.clone())
            }
        };

        // The remote tip before the push, `None` for a branch
        // GitHub has never seen; read-only, so a transient failure here just
        // degrades the push comment's range to "none" rather than blocking
        // the push itself.
        let old_sha = self
            .git(workdir, &["ls-remote", "--heads", "origin", &branch])
            .ok()
            .and_then(|out| out.split_whitespace().next().map(str::to_string))
            .filter(|s| !s.is_empty());

        self.push(workdir, host, &repo, &branch)?;
        pushed_at.set(Some(chrono::Utc::now()));

        let event = if draft {
            crate::push_comment::PushEvent::TimeoutSalvagePush
        } else if old_sha.is_some() {
            crate::push_comment::PushEvent::ResumedRunPush
        } else {
            crate::push_comment::PushEvent::InitialPush
        };
        let new_sha = self.git(workdir, &["rev-parse", "HEAD"]).ok();
        let bound = old_sha.clone().unwrap_or_else(|| format!("origin/{base}"));
        let subjects = new_sha.as_deref().and_then(|new_sha| {
            self.git(
                workdir,
                &["log", "--format=%s", &format!("{bound}..{new_sha}")],
            )
            .ok()
        });

        // Adopt an already-open PR for `branch` instead of creating a second
        // one, mirroring `CliBackend::find_or_create_pr`. A
        // FAILED lookup is not fatal: it degrades to "unknown, assume none"
        // with a warn plus an operator-visible notice, and the create below
        // still runs. The degraded path can race a PR that already exists, so
        // a create rejected as already-existing retries the lookup exactly
        // once further down.
        let lookup_err = match self.find_open_pr(host, &repo, &branch) {
            Ok(Some(mut pr)) => {
                self.post_push_comment(
                    host,
                    &repo,
                    &issue_key,
                    &mut pr,
                    event,
                    draft,
                    old_sha.as_deref(),
                    new_sha.as_deref(),
                    &subjects,
                );
                return Ok(pr);
            }
            Ok(None) => None,
            Err(e) => {
                self.note_degraded_lookup(host, &repo, &branch, &e);
                Some(e)
            }
        };

        // Walk [Mcp, Gh]: prefer the remote MCP, fall back to `gh`.
        let mut tried: Vec<String> = Vec::new();
        for kind in &self.priority {
            match kind {
                BackendKind::Mcp => {
                    match self
                        .transport
                        .initialize(&self.endpoint, self.token.as_deref())
                    {
                        // A create failure names the repo, the host, and the
                        // possible-permission cause; the push succeeding
                        // proves nothing about the API identity's access.
                        Ok(()) => {
                            return match self
                                .open_via_mcp(&repo, &branch, &base, &title, &body, draft)
                            {
                                Ok(mut pr) => {
                                    // GitHub PRs are always branch-backed;
                                    // this is the branch just pushed above.
                                    pr.head_branch = Some(branch.clone());
                                    self.post_push_comment(
                                        host,
                                        &repo,
                                        &issue_key,
                                        &mut pr,
                                        event,
                                        draft,
                                        old_sha.as_deref(),
                                        new_sha.as_deref(),
                                        &subjects,
                                    );
                                    Ok(pr)
                                }
                                Err(e) => self.resolve_create_failure(
                                    host,
                                    &repo,
                                    &branch,
                                    &issue_key,
                                    e,
                                    lookup_err,
                                    event,
                                    draft,
                                    old_sha.as_deref(),
                                    new_sha.as_deref(),
                                    &subjects,
                                ),
                            };
                        }
                        Err(e) => tried.push(format!("mcp: {e}")),
                    }
                }
                BackendKind::Gh => match self.runner.run(&self.gh, &["--version"]) {
                    Ok(out) if out.ok => {
                        return match self.open_via_gh(workdir, &branch, &base, &title, &body, draft)
                        {
                            Ok(mut pr) => {
                                pr.head_branch = Some(branch.clone());
                                self.post_push_comment(
                                    host,
                                    &repo,
                                    &issue_key,
                                    &mut pr,
                                    event,
                                    draft,
                                    old_sha.as_deref(),
                                    new_sha.as_deref(),
                                    &subjects,
                                );
                                Ok(pr)
                            }
                            Err(e) => self.resolve_create_failure(
                                host,
                                &repo,
                                &branch,
                                &issue_key,
                                e,
                                lookup_err,
                                event,
                                draft,
                                old_sha.as_deref(),
                                new_sha.as_deref(),
                                &subjects,
                            ),
                        };
                    }
                    Ok(out) => tried.push(format!("gh: --version exited {}", out.exit_code)),
                    Err(e) => tried.push(format!("gh: {e}")),
                },
                BackendKind::Cli => {}
            }
        }
        Err(Error::NoBackend(tried.join("; ")))
    }

    /// An already-open PR whose head branch is `branch`, matched by
    /// `head_ref` against [`Forge::list_open_prs`] (`gh pr list --json ...`).
    /// Returns the first match (a repo has at most one open PR per head
    /// branch) as an adoptable [`PullRequest`], else `None`. Mirrors
    /// `CliBackend::find_open_pr`.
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

    /// Record a lookup failure that was degraded to a create, in the daemon
    /// journal and as a notice the run surfaces on the action page. Mirrors
    /// `CliBackend::note_degraded_lookup`.
    fn note_degraded_lookup(&self, host: &str, repo: &str, branch: &str, e: &Error) {
        tracing::warn!(
            repo = %repo,
            branch = %branch,
            error = %e,
            "open-PR lookup failed; assuming no open PR and creating one"
        );
        self.notices.lock().unwrap().push(format!(
            "open-PR lookup for `{repo}` on {host} failed ({e}); assumed no open PR exists for \
             `{branch}` and created one."
        ));
    }

    /// SPEC-8.10.1 through SPEC-8.10.2: resolve a PR-create failure against the open-PR lookup,
    /// mirroring `CliBackend::find_or_create_pr`'s already-exists retry: a
    /// create rejected because a PR for this head already exists retries the
    /// lookup exactly once and adopts the result, posting the push comment
    /// now that the PR number is known. If the retry also cannot produce a
    /// PR, the returned error names both the lookup cause and the create
    /// cause. A create that failed for any other reason is reported with the
    /// first lookup's cause folded in when that lookup also failed.
    #[allow(clippy::too_many_arguments)]
    fn resolve_create_failure(
        &self,
        host: &str,
        repo: &str,
        branch: &str,
        issue_key: &str,
        create_err: Error,
        lookup_err: Option<Error>,
        event: crate::push_comment::PushEvent,
        draft: bool,
        old_sha: Option<&str>,
        new_sha: Option<&str>,
        subjects: &Option<String>,
    ) -> Result<PullRequest> {
        if is_pr_already_exists(&create_err) {
            let retry = self.find_open_pr(host, repo, branch);
            let retry_err = match retry {
                Ok(Some(mut pr)) => {
                    self.post_push_comment(
                        host, repo, issue_key, &mut pr, event, draft, old_sha, new_sha, subjects,
                    );
                    return Ok(pr);
                }
                Ok(None) => None,
                Err(e) => Some(e),
            };
            return Err(Error::Other(anyhow::anyhow!(
                "creating the pull request for `{repo}` on {host} (head branch `{branch}`) \
                 failed because a pull request for that head already exists ({create_err}), but \
                 the open-PR lookup cannot return it, so there is nothing to adopt: the first \
                 lookup {}, the retry {}. The branch is already pushed; fix the lookup and \
                 re-run.",
                lookup_outcome(lookup_err.as_ref()),
                lookup_outcome(retry_err.as_ref()),
            )));
        }
        Err(pr_create_error_with_lookup(
            repo, host, branch, create_err, lookup_err,
        ))
    }

    /// SPEC-3.3.29: a snapshot of this job's system-reference mode.
    fn system_refs(&self) -> crate::provider::SystemRefs {
        self.system_refs
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    /// SPEC-8.7.6: `body` with the runner-owned key block when this job writes one.
    fn with_key_block(&self, body: String, workdir: &Path) -> String {
        crate::provider::with_runner_blocks(&self.system_refs(), body, workdir)
    }

    /// SPEC-8.8.1 through SPEC-8.8.2: post the push comment for `create_pr_impl`'s push, folding
    /// a failure into `pr.push_comment_failure` for the caller's own outcome
    /// comment rather than failing the PR create that already succeeded.
    #[allow(clippy::too_many_arguments)]
    fn post_push_comment(
        &self,
        host: &str,
        repo: &str,
        issue_key: &str,
        pr: &mut PullRequest,
        event: crate::push_comment::PushEvent,
        draft: bool,
        old_sha: Option<&str>,
        new_sha: Option<&str>,
        subjects: &Option<String>,
    ) {
        let Some(pr_number) = pr.number else {
            return;
        };
        let subjects = match subjects {
            Some(s) if s.is_empty() => crate::push_comment::CommitSubjects::Listed(Vec::new()),
            Some(s) => {
                crate::push_comment::CommitSubjects::Listed(s.lines().map(str::to_string).collect())
            }
            None => crate::push_comment::CommitSubjects::Unavailable,
        };
        let public_url = crate::run_footer::resolved_public_url();
        // SPEC-3.15.7, SPEC-8.8.1 through SPEC-8.8.2: the list is rendered from stored rows.
        let progress = crate::progress_list::render_push(issue_key, event);
        let ctx = crate::push_comment::PushCommentContext {
            event,
            issue_key,
            draft,
            old_sha,
            new_sha,
            subjects,
            public_url: public_url.as_deref(),
            run_id: None,
            started: None,
            progress: Some(&progress),
            system_references: !matches!(
                self.system_refs(),
                crate::provider::SystemRefs::Managed { write: false, .. }
            ),
        };
        pr.push_comment_failure =
            crate::push_comment::post(self, host, repo, pr_number, &std::env::temp_dir(), &ctx);
    }
}

/// SPEC-8.2.1 through SPEC-8.2.4: GitHub-side `Forge` operations, backed by the MCP/`gh` priority
/// list resolved by [`super::resolve`].
impl Forge for GithubForge {
    fn create_pr(
        &self,
        workdir: &Path,
        host: &str,
        _strategy: crate::action::PrStrategy,
    ) -> Result<PullRequest> {
        self.create_pr_impl(workdir, host, false, None)
    }

    /// `draft` sets GitHub's real draft flag (timeout salvage);
    /// `_strategy` is ignored for the same reason [`Self::create_pr`] ignores
    /// it (GitHub PRs are always branch-backed).
    fn create_pr_with_draft(
        &self,
        workdir: &Path,
        host: &str,
        _strategy: crate::action::PrStrategy,
        draft: bool,
        body: Option<&str>,
    ) -> Result<PullRequest> {
        self.create_pr_impl(workdir, host, draft, body)
    }

    /// Drain the notices accumulated by a degraded open-PR lookup.
    /// Mirrors `CliBackend::take_notices`.
    fn take_notices(&self) -> Vec<String> {
        std::mem::take(&mut *self.notices.lock().unwrap())
    }

    fn note(&self, message: String) {
        self.notices.lock().unwrap().push(message);
    }

    /// `gh pr ready <number> --repo <repo>` clears the draft flag a
    /// timeout-salvaged PR opened with, when a re-queued run
    /// resumes onto it and now succeeds. A no-op (exit 0, "is already ready
    /// for review") on a PR that was never a draft. Returns whether the PR
    /// was a draft before this call: the caller uses this to
    /// decide whether a finalize-time merge is safe (a PR just promoted from
    /// draft may have only skipped, draft-time CI runs on its head SHA; see
    /// `latest_runs_per_workflow` and `run_verdict`). A failed or
    /// unparseable `isDraft` pre-read is an error naming the PR and the
    /// cause, returned before `gh pr ready` runs: "could not read" is never
    /// collapsed into "was not a draft".
    fn mark_pr_ready(&self, _host: &str, repo: &str, pr_number: u64) -> Result<bool> {
        let envs: Vec<(&str, &str)> = match &self.token {
            Some(t) => vec![("GH_TOKEN", t.as_str())],
            None => Vec::new(),
        };
        let number_str = pr_number.to_string();
        let view_args = [
            "pr",
            "view",
            &number_str,
            "--repo",
            repo,
            "--json",
            "isDraft",
        ];
        let out = self.run_gh_read(&view_args, &envs)?;
        if !out.ok {
            return Err(Error::CliFailed {
                binary: self.gh.clone(),
                args: view_args.join(" "),
                exit_code: out.exit_code,
                stderr: out.stderr.trim().to_string(),
            });
        }
        let was_draft = serde_json::from_str::<serde_json::Value>(out.stdout.trim())
            .ok()
            .and_then(|v| v.get("isDraft").and_then(|d| d.as_bool()))
            .ok_or_else(|| {
                Error::Other(anyhow::anyhow!(
                    "gh pr view --json isDraft for PR #{pr_number} in `{repo}`: could not read \
                     the draft state from `{}`",
                    out.stdout.trim()
                ))
            })?;
        let args = ["pr", "ready", &number_str, "--repo", repo];
        let out = self.runner.run_in_env(None, &self.gh, &args, &envs)?;
        if !out.ok {
            return Err(Error::CliFailed {
                binary: self.gh.clone(),
                args: args.join(" "),
                exit_code: out.exit_code,
                stderr: out.stderr.trim().to_string(),
            });
        }
        // The one auditable record that this PR was undrafted,
        // naming the PR and the old/new draft state.
        tracing::info!(
            repo,
            pr_number,
            old_draft = was_draft,
            new_draft = false,
            "mark_pr_ready: flipped the draft flag off"
        );
        Ok(was_draft)
    }

    /// A no-op on a PR that is not a real GitHub draft: a non-draft adopted
    /// PR is left untouched. Otherwise reads `HEAD`'s current subject/body
    /// (the same read `create_pr_impl` does), validates the subject, and
    /// SPEC-8.7.1 through SPEC-8.7.5: overwrites the PR with `gh pr edit <number> --repo <repo> --title
    /// <title> --body-file <path>`.
    fn refresh_pr_text(
        &self,
        workdir: &Path,
        _host: &str,
        repo: &str,
        pr_number: u64,
    ) -> Result<()> {
        let envs_ro: Vec<(&str, &str)> = match &self.token {
            Some(t) => vec![("GH_TOKEN", t.as_str())],
            None => Vec::new(),
        };
        let number_str = pr_number.to_string();
        let view_args = [
            "pr",
            "view",
            &number_str,
            "--repo",
            repo,
            "--json",
            "isDraft",
        ];
        let view_out = self.run_gh_read(&view_args, &envs_ro)?;
        if !view_out.ok {
            return Err(Error::CliFailed {
                binary: self.gh.clone(),
                args: view_args.join(" "),
                exit_code: view_out.exit_code,
                stderr: view_out.stderr.trim().to_string(),
            });
        }
        let is_draft: serde_json::Value = serde_json::from_str(view_out.stdout.trim())
            .map_err(|e| Error::Other(anyhow::anyhow!("gh pr view --json isDraft: {e}")))?;
        if !is_draft
            .get("isDraft")
            .and_then(|v| v.as_bool())
            .unwrap_or(false)
        {
            return Ok(());
        }

        let branch = self.git(workdir, &["rev-parse", "--abbrev-ref", "HEAD"])?;
        let title = self.git(workdir, &["log", "-1", "--pretty=format:%s"])?;
        crate::provider::validate_pr_subject(&title, &branch)?;
        let body = self.git(workdir, &["log", "-1", "--pretty=format:%b"])?;
        crate::provider::validate_pr_body(&body, &branch)?;
        let body = self.with_key_block(body, workdir);

        let envs: Vec<(&str, &str)> = match &self.token {
            Some(t) => vec![("GH_TOKEN", t.as_str())],
            None => Vec::new(),
        };
        let scratch = scratch_file(&format!("claude-run-pr-refresh-{pr_number}"), &body)?;
        let scratch_arg = scratch.to_string_lossy().to_string();
        let number_str = pr_number.to_string();
        let args = [
            "pr",
            "edit",
            &number_str,
            "--repo",
            repo,
            "--title",
            title.as_str(),
            "--body-file",
            scratch_arg.as_str(),
        ];
        let out = self.runner.run_in_env(None, &self.gh, &args, &envs);
        remove_scratch_file(scratch, "PR refresh");
        let out = out?;
        if !out.ok {
            return Err(Error::CliFailed {
                binary: self.gh.clone(),
                args: args.join(" "),
                exit_code: out.exit_code,
                stderr: out.stderr.trim().to_string(),
            });
        }
        Ok(())
    }

    /// SPEC-3.3.8 through SPEC-3.3.19's final push: see [`Forge::final_push`]. GitHub has no
    /// AGit equivalent, so `HEAD` is always the feature branch; "nothing to
    /// push" degrades to `Ok(None)` when it carries no commit the base
    /// lacks. Like every other push here, the repo's `pre-push` hook is
    /// never run.
    fn final_push(
        &self,
        workdir: &Path,
        host: &str,
    ) -> Result<Option<crate::provider::FinalPushReport>> {
        let branch = self.git(workdir, &["rev-parse", "--abbrev-ref", "HEAD"])?;
        let base = self.detect_base(workdir);
        // A failing `rev-list` (a lost clone, a missing `origin/<base>`, ...)
        // must propagate as a real failure, never read as "0 commits ahead".
        let ahead = self.git(
            workdir,
            &["rev-list", "--count", &format!("origin/{base}..HEAD")],
        )?;
        if ahead.trim().parse::<u64>().unwrap_or(0) == 0 {
            return Ok(None);
        }
        let repo = parse_owner_repo(&self.git(workdir, &["remote", "get-url", "origin"])?)
            .ok_or_else(|| {
                Error::Other(anyhow::anyhow!(
                    "cannot parse owner/repo from origin remote in {}",
                    workdir.display()
                ))
            })?;
        self.push(workdir, host, &repo, &branch)?;
        Ok(Some(crate::provider::FinalPushReport { branch }))
    }

    /// SPEC-3.3.28: the same scan as the Forgejo backend: the branch name, every
    /// commit ahead of the base, and the PR title/body when given. A failing git
    /// read propagates, so the caller fails closed.
    fn scan_tracker_refs(&self, workdir: &Path, pr: Option<(&str, &str)>) -> Result<Vec<String>> {
        let branch = self.git(workdir, &["rev-parse", "--abbrev-ref", "HEAD"])?;
        let base = self.detect_base(workdir);
        let log = self.git(
            workdir,
            &["log", "--format=%B", &format!("origin/{base}..HEAD")],
        )?;
        let mut hits = Vec::new();
        let (title, body) = pr.unwrap_or(("", ""));
        for text in [branch.as_str(), log.as_str(), title, body] {
            for key in crate::provider::scan_tracker_keys(text) {
                if !hits.contains(&key) {
                    hits.push(key);
                }
            }
        }
        Ok(hits)
    }

    fn clone_url(&self, host: &str, repo: &str) -> Result<String> {
        match self.effective_token(host) {
            Ok(token) => Ok(format!("https://x-access-token:{token}@{host}/{repo}.git")),
            Err(e) => Err(Error::Other(anyhow::anyhow!(
                "no github.token_ref on the action to build an authenticated clone URL for \
                 {host}/{repo}, and {e}"
            ))),
        }
    }

    /// SPEC-8.9.1 through SPEC-8.9.2: two probes, run with the action's PAT as `GH_TOKEN` exactly as
    /// `open_via_gh` does, so they test the identity that will open the PR.
    /// The MCP transport exposes neither read, so this is
    /// `gh`-only; a host without `gh` reports that by name rather than silently
    /// passing.
    ///
    /// 1. `gh repo view <owner/repo> --json nameWithOwner` (classic `repo` scope
    ///    / fine-grained Metadata read).
    /// 2. `gh pr list --repo <owner/repo> --state open --limit 1 --json number`
    ///    (fine-grained `pull_request` read). A fine-grained PAT scopes pull
    ///    requests separately from repo metadata, so the repo read alone does not
    ///    prove the PAT can open a PR; probing both keeps the GitHub backend
    ///    symmetric with the Forgejo one.
    fn repo_access(&self, host: &str, repo: &str) -> Result<()> {
        let envs: Vec<(&str, &str)> = match &self.token {
            Some(t) => vec![("GH_TOKEN", t.as_str())],
            None => Vec::new(),
        };
        let args = ["repo", "view", repo, "--json", "nameWithOwner"];
        let out = self.run_gh_read(&args, &envs)?;
        if !out.ok {
            return Err(super::probe_denied(
                "GitHub token",
                &self.gh,
                "repo view",
                "repo",
                host,
                repo,
                &out,
            ));
        }
        let args = [
            "pr", "list", "--repo", repo, "--state", "open", "--limit", "1", "--json", "number",
        ];
        let out = self.run_gh_read(&args, &envs)?;
        if !out.ok {
            return Err(super::probe_denied(
                "GitHub token",
                &self.gh,
                "pr list",
                "pull_request",
                host,
                repo,
                &out,
            ));
        }
        Ok(())
    }

    /// SPEC-3.3.27: `gh repo view <repo> --json isPrivate`.
    fn repo_visibility(&self, _host: &str, repo: &str) -> Result<crate::action::RepoVisibility> {
        let envs: Vec<(&str, &str)> = match &self.token {
            Some(t) => vec![("GH_TOKEN", t.as_str())],
            None => Vec::new(),
        };
        let args = ["repo", "view", repo, "--json", "isPrivate"];
        let out = self.run_gh_read(&args, &envs)?;
        if !out.ok {
            return Err(Error::CliFailed {
                binary: self.gh.clone(),
                args: args.join(" "),
                exit_code: out.exit_code,
                stderr: out.stderr.trim().to_string(),
            });
        }
        let value: serde_json::Value = serde_json::from_str(out.stdout.trim()).map_err(|e| {
            Error::Other(anyhow::anyhow!(
                "`gh repo view` for {repo} returned unreadable JSON: {e}"
            ))
        })?;
        match value.get("isPrivate").and_then(serde_json::Value::as_bool) {
            Some(true) => Ok(crate::action::RepoVisibility::Private),
            Some(false) => Ok(crate::action::RepoVisibility::Public),
            None => Err(Error::Other(anyhow::anyhow!(
                "`gh repo view` for {repo} has no boolean `isPrivate` field"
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

    /// `gh api user --jq .login`, run with the action's PAT as `GH_TOKEN`
    /// so the row names the identity `repo_access` just probed with.
    fn identity(&self, _host: &str) -> Result<String> {
        let envs: Vec<(&str, &str)> = match &self.token {
            Some(t) => vec![("GH_TOKEN", t.as_str())],
            None => Vec::new(),
        };
        let args = ["api", "user", "--jq", ".login"];
        let out = self.run_gh_read(&args, &envs)?;
        if !out.ok {
            return Err(Error::CliFailed {
                binary: self.gh.clone(),
                args: args.join(" "),
                exit_code: out.exit_code,
                stderr: out.stderr.trim().to_string(),
            });
        }
        Ok(out.stdout.trim().to_string())
    }

    // `pr_ci_state` and `pr_add_labels` are Forgejo CI-fix-only operations with
    // no GitHub caller (auto-route-by-host keeps the CI-fix scan Forgejo-only);
    // `list_open_prs`, `pr_status`, `merge_pr`, and `update_pr_branch` are
    // needed by every backend and implemented below.
    //
    // `gh pr list --json ...`, run with the action's PAT as `GH_TOKEN`
    // exactly as `repo_access` does. `--limit 1000` bounds a single
    // page; exactly 1000 entries back means the listing may be truncated, so
    // that is reported as an error rather than answered from a partial list.
    fn list_open_prs(&self, _host: &str, repo: &str) -> Result<Vec<ForgePullRequest>> {
        const LIMIT: usize = 1000;
        let envs: Vec<(&str, &str)> = match &self.token {
            Some(t) => vec![("GH_TOKEN", t.as_str())],
            None => Vec::new(),
        };
        let limit_str = LIMIT.to_string();
        let args = [
            "pr",
            "list",
            "--repo",
            repo,
            "--state",
            "open",
            "--limit",
            &limit_str,
            "--json",
            "number,title,headRefOid,headRefName,baseRefName,author,url,isDraft",
        ];
        let out = self.run_gh_read(&args, &envs)?;
        if !out.ok {
            return Err(Error::CliFailed {
                binary: self.gh.clone(),
                args: "pr list --json".to_string(),
                exit_code: out.exit_code,
                stderr: out.stderr.trim().to_string(),
            });
        }
        let entries: Vec<GhPrEntry> =
            serde_json::from_str(&out.stdout).map_err(|source| Error::CliParse {
                binary: self.gh.clone(),
                context: "gh pr list --json".to_string(),
                source,
            })?;
        if entries.len() == LIMIT {
            return Err(Error::Other(anyhow::anyhow!(
                "gh pr list for `{repo}` returned exactly the {LIMIT}-entry limit; the open-PR \
                 listing may be truncated"
            )));
        }
        Ok(entries.into_iter().map(GhPrEntry::into_forge_pr).collect())
    }

    fn pr_ci_state(&self, _host: &str, _repo: &str, _pr_number: u64) -> Result<String> {
        Err(unsupported("pr_ci_state"))
    }

    /// `gh pr view <n> --repo <repo> --json number,title,body,state,merged,
    /// headRefName,baseRefName,url`, run with the action's PAT as `GH_TOKEN`
    /// exactly as the other reads above. Backs `SPEC-3.6.8`'s closed-PR
    /// comment-command route.
    fn pr_detail(&self, _host: &str, repo: &str, pr_number: u64) -> Result<super::ForgePrDetail> {
        let envs: Vec<(&str, &str)> = match &self.token {
            Some(t) => vec![("GH_TOKEN", t.as_str())],
            None => Vec::new(),
        };
        let number_str = pr_number.to_string();
        let args = [
            "pr",
            "view",
            &number_str,
            "--repo",
            repo,
            "--json",
            "number,title,body,state,merged,headRefName,baseRefName,url",
        ];
        let out = self.run_gh_read(&args, &envs)?;
        if !out.ok {
            return Err(Error::CliFailed {
                binary: self.gh.clone(),
                args: args.join(" "),
                exit_code: out.exit_code,
                stderr: out.stderr.trim().to_string(),
            });
        }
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
            #[serde(default, rename = "headRefName")]
            head_ref_name: String,
            #[serde(default, rename = "baseRefName")]
            base_ref_name: String,
            #[serde(default)]
            url: String,
        }
        let view: View = serde_json::from_str(&out.stdout).map_err(|e| Error::CliParse {
            binary: self.gh.clone(),
            context: "gh pr view --json".to_string(),
            source: e,
        })?;
        Ok(super::ForgePrDetail {
            number: view.number,
            title: view.title,
            body: view.body,
            state: view.state.to_lowercase(),
            merged: view.merged,
            head_ref: view.head_ref_name,
            base_ref: view.base_ref_name,
            html_url: view.url,
        })
    }

    /// `gh pr diff <n> --repo <repo>`, run with the action's PAT as `GH_TOKEN`.
    fn pr_diff(&self, _host: &str, repo: &str, pr_number: u64) -> Result<String> {
        let envs: Vec<(&str, &str)> = match &self.token {
            Some(t) => vec![("GH_TOKEN", t.as_str())],
            None => Vec::new(),
        };
        let number_str = pr_number.to_string();
        let args = ["pr", "diff", &number_str, "--repo", repo];
        let out = self.run_gh_read(&args, &envs)?;
        if !out.ok {
            return Err(Error::CliFailed {
                binary: self.gh.clone(),
                args: args.join(" "),
                exit_code: out.exit_code,
                stderr: out.stderr.trim().to_string(),
            });
        }
        Ok(out.stdout)
    }

    /// `gh pr view <n> --repo <repo> --json state,mergeable,mergeStateStatus,
    /// headRefOid`, run with the action's PAT as `GH_TOKEN` exactly as the
    /// other reads above. A fine-grained PAT cannot read `statusCheckRollup`
    /// (no "Checks" permission exists for one), so for an open PR the CI
    /// verdict instead comes from two reads a fine-grained PAT with
    /// `Actions: Read` and `Commit statuses: Read` CAN make: `gh api
    /// repos/<repo>/actions/runs?head_sha=<sha>` (GitHub Actions workflow
    /// runs for the head commit) and `gh api repos/<repo>/commits/<sha>/
    /// status` (the combined legacy commit status, covering external
    /// contexts). Mirrors `CliBackend::pr_status`'s contract: `state` is the
    /// combined CI verdict (`"success"` / `"failure"` / `"pending"`, or
    /// `"merged"` / `"closed"` short-circuited from GitHub's own PR state,
    /// neither of which needs the CI reads), `mergeable` is GitHub's own
    /// mergeability verdict (`None` for a merged PR, which GitHub reports as
    /// `UNKNOWN` regardless), `behind_base` is read off `mergeStateStatus`,
    /// and `head_sha` is `headRefOid` (`None` for a merged PR, mirroring
    /// `mergeable`). An unrecognised run conclusion, status state,
    /// `mergeable`, or `mergeStateStatus` value is an error naming the
    /// value, never a default: silently guessing a CI verdict is worse than
    /// failing loudly. Only the latest run per workflow on the head SHA
    /// counts (`latest_runs_per_workflow`), and a latest run concluded
    /// `skipped` is `pending`, not `success` (SPEC-8.11.1 through SPEC-8.11.2): a repo
    /// whose required checks gate on `if: !draft` leaves exactly this shape
    /// on the head SHA for as long as the PR stays a draft.
    fn pr_status(&self, _host: &str, repo: &str, pr_number: u64) -> Result<super::PrStatus> {
        let envs: Vec<(&str, &str)> = match &self.token {
            Some(t) => vec![("GH_TOKEN", t.as_str())],
            None => Vec::new(),
        };
        let number_str = pr_number.to_string();
        let view_args = [
            "pr",
            "view",
            &number_str,
            "--repo",
            repo,
            "--json",
            "state,mergeable,mergeStateStatus,headRefOid",
        ];
        let out = self.run_gh_read(&view_args, &envs)?;
        if !out.ok {
            return Err(Error::CliFailed {
                binary: self.gh.clone(),
                args: view_args.join(" "),
                exit_code: out.exit_code,
                stderr: out.stderr.trim().to_string(),
            });
        }
        let doc = parse_pr_status(&out.stdout).map_err(|e| Error::CliParse {
            binary: self.gh.clone(),
            context: "gh pr view --json".to_string(),
            source: e,
        })?;

        let state_upper = doc.state.to_ascii_uppercase();
        if state_upper == "MERGED" {
            return Ok(super::PrStatus {
                state: "merged".to_string(),
                mergeable: None,
                behind_base: None,
                conflicted: None,
                head_sha: None,
            });
        }
        let mergeable = match doc.mergeable.as_str() {
            "MERGEABLE" => Some(true),
            "CONFLICTING" => Some(false),
            "UNKNOWN" => None,
            other => {
                return Err(Error::Other(anyhow::anyhow!(
                    "gh pr view --json mergeable: unrecognised value `{other}`"
                )))
            }
        };
        let behind_base = match doc.merge_state_status.as_str() {
            "BEHIND" => Some(true),
            "BLOCKED" | "CLEAN" | "DIRTY" | "DRAFT" | "HAS_HOOKS" | "UNSTABLE" => Some(false),
            "UNKNOWN" => None,
            other => {
                return Err(Error::Other(anyhow::anyhow!(
                    "gh pr view --json mergeStateStatus: unrecognised value `{other}`"
                )))
            }
        };
        // Only `DIRTY` is a conflict verdict; anything else stays unknown.
        let conflicted = (doc.merge_state_status == "DIRTY").then_some(true);
        if state_upper == "CLOSED" {
            return Ok(super::PrStatus {
                state: "closed".to_string(),
                mergeable,
                behind_base,
                conflicted,
                head_sha: Some(doc.head_ref_oid),
            });
        }

        let sha = doc.head_ref_oid;
        let runs_endpoint = format!("repos/{repo}/actions/runs?head_sha={sha}");
        let runs_args = ["api", runs_endpoint.as_str()];
        let runs_out = self.run_gh_read(&runs_args, &envs)?;
        if !runs_out.ok {
            return Err(Error::CliFailed {
                binary: self.gh.clone(),
                args: runs_args.join(" "),
                exit_code: runs_out.exit_code,
                stderr: runs_out.stderr.trim().to_string(),
            });
        }
        let runs_doc: GhWorkflowRunsDoc =
            serde_json::from_str(runs_out.stdout.trim()).map_err(|e| Error::CliParse {
                binary: self.gh.clone(),
                context: "gh api .../actions/runs".to_string(),
                source: e,
            })?;

        let status_endpoint = format!("repos/{repo}/commits/{sha}/status");
        let status_args = ["api", status_endpoint.as_str()];
        let status_out = self.run_gh_read(&status_args, &envs)?;
        if !status_out.ok {
            return Err(Error::CliFailed {
                binary: self.gh.clone(),
                args: status_args.join(" "),
                exit_code: status_out.exit_code,
                stderr: status_out.stderr.trim().to_string(),
            });
        }
        let status_doc: GhCommitStatusDoc = serde_json::from_str(status_out.stdout.trim())
            .map_err(|e| Error::CliParse {
                binary: self.gh.clone(),
                context: "gh api .../commits/status".to_string(),
                source: e,
            })?;

        let latest_runs = latest_runs_per_workflow(&runs_doc.workflow_runs)?;
        let state = combined_ci_state(&latest_runs, &status_doc.statuses)?;
        Ok(super::PrStatus {
            state,
            mergeable,
            behind_base,
            conflicted,
            head_sha: Some(sha),
        })
    }

    fn pr_status_within(
        &self,
        host: &str,
        repo: &str,
        pr_number: u64,
        timeout: std::time::Duration,
    ) -> Result<super::PrStatus> {
        super::pr_status_on_thread(self.status_probe(), host, repo, pr_number, timeout)
    }

    /// `gh pr merge <n> --repo <repo> --merge --delete-branch`, run with the
    /// action's PAT as `GH_TOKEN`. `--merge` keeps the merge-commit policy
    /// [`Forge::merge_pr`] documents (the single commit's bare `#<KEY>` line
    /// survives in history); never `--squash` / `--rebase`. `--delete-branch`
    /// matches the Forgejo path's `--delete`.
    fn merge_pr(&self, _host: &str, repo: &str, pr_number: u64) -> Result<()> {
        let envs: Vec<(&str, &str)> = match &self.token {
            Some(t) => vec![("GH_TOKEN", t.as_str())],
            None => Vec::new(),
        };
        let number_str = pr_number.to_string();
        let args = [
            "pr",
            "merge",
            &number_str,
            "--repo",
            repo,
            "--merge",
            "--delete-branch",
        ];
        let out = self.runner.run_in_env(None, &self.gh, &args, &envs)?;
        if !out.ok {
            return Err(Error::CliFailed {
                binary: self.gh.clone(),
                args: args.join(" "),
                exit_code: out.exit_code,
                stderr: out.stderr.trim().to_string(),
            });
        }
        Ok(())
    }

    /// `gh pr update-branch <n> --repo <repo>`, run with the action's PAT as
    /// `GH_TOKEN`. A merge-style update (GitHub's `update-branch` endpoint has
    /// no rebase mode), matching [`Forge::update_pr_branch`]'s documented
    /// "never rewrites the agent's branch". A merge-conflict failure's `gh`
    /// stderr is carried through unmodified in [`Error::CliFailed`], which is
    /// what lets [`crate::web::webhooks::try_dispatch_conflict_auto_resolve`]
    /// key on "conflict" in the error text.
    fn update_pr_branch(&self, _host: &str, repo: &str, pr_number: u64) -> Result<()> {
        let envs: Vec<(&str, &str)> = match &self.token {
            Some(t) => vec![("GH_TOKEN", t.as_str())],
            None => Vec::new(),
        };
        let number_str = pr_number.to_string();
        let args = ["pr", "update-branch", &number_str, "--repo", repo];
        let out = self.runner.run_in_env(None, &self.gh, &args, &envs)?;
        if !out.ok {
            return Err(Error::CliFailed {
                binary: self.gh.clone(),
                args: args.join(" "),
                exit_code: out.exit_code,
                stderr: out.stderr.trim().to_string(),
            });
        }
        Ok(())
    }

    /// GitHub's branch protection is not readable through `gh` in a form that
    /// maps to "does merging this PR require the base branch to be up to
    /// date first", so this backend always answers `None` (not readable),
    /// same as the trait's default. Written out explicitly here rather than
    /// left to the default so the "not supported on GitHub" fact is visible
    /// next to the rest of this backend's `Forge` impl.
    fn branch_requires_up_to_date(
        &self,
        _host: &str,
        _repo: &str,
        _base_ref: &str,
    ) -> Result<Option<bool>> {
        Ok(None)
    }

    /// `gh api repos/<repo>/collaborators/<username>/permission --jq
    /// .permission`, run with the action's PAT as `GH_TOKEN` exactly as
    /// `repo_access` does. GitHub's REST response's `permission` field is one
    /// of `admin` / `write` / `read` / `none` (GitHub has no separate `owner`
    /// level; `admin` already ranks highest against the comment
    /// listener's `allowed_permissions` check), returned verbatim like the
    /// Forgejo backend's own `permission` field.
    fn repo_permission(&self, _host: &str, repo: &str, username: &str) -> Result<String> {
        let envs: Vec<(&str, &str)> = match &self.token {
            Some(t) => vec![("GH_TOKEN", t.as_str())],
            None => Vec::new(),
        };
        let path = format!("repos/{repo}/collaborators/{username}/permission");
        let args = ["api", &path, "--jq", ".permission"];
        let out = self.run_gh_read(&args, &envs)?;
        if !out.ok {
            return Err(Error::CliFailed {
                binary: self.gh.clone(),
                args: args.join(" "),
                exit_code: out.exit_code,
                stderr: out.stderr.trim().to_string(),
            });
        }
        Ok(out.stdout.trim().to_string())
    }

    fn pr_comment(&self, _host: &str, repo: &str, pr_number: u64, body_file: &Path) -> Result<()> {
        self.gh_comment(repo, "pr", pr_number, body_file)
    }

    fn issue_comment(
        &self,
        _host: &str,
        repo: &str,
        issue_number: u64,
        body_file: &Path,
    ) -> Result<()> {
        self.gh_comment(repo, "issue", issue_number, body_file)
    }
}

/// SPEC-8.2.1 through SPEC-8.2.4: forward every [`IssueTracker`] operation to a fresh, cheap
/// [`CliBackend`] (default `yt`/`fj` binaries, no per-call state, so a new one
/// per call costs nothing). A YouTrack write needs no GitHub credential or
/// state, only ambient `yt` auth exactly like the Forgejo path; this is what
/// lets a GitHub-provider webhook source's `Box<dyn Backend>` mint and comment
/// on YouTrack issues while its `Forge` half (`pr_comment` / `issue_comment` /
/// `repo_permission` / `create_pr` / ...) talks to GitHub.
impl IssueTracker for GithubForge {
    fn list_queued(&self, query: &str) -> Result<Vec<serde_json::Value>> {
        CliBackend::new(self.runner.clone()).list_queued(query)
    }

    fn get_field(&self, key: &str, field: &str) -> Result<String> {
        CliBackend::new(self.runner.clone()).get_field(key, field)
    }

    fn set_field(&self, key: &str, field: &str, value: &str) -> Result<()> {
        CliBackend::new(self.runner.clone()).set_field(key, field, value)
    }

    fn set_state(&self, key: &str, state: &str) -> Result<()> {
        CliBackend::new(self.runner.clone()).set_state(key, state)
    }

    fn set_assignee(&self, key: &str, login: &str) -> Result<()> {
        CliBackend::new(self.runner.clone()).set_assignee(key, login)
    }

    fn comment(&self, key: &str, body: &str) -> Result<()> {
        CliBackend::new(self.runner.clone()).comment(key, body)
    }

    fn issue_links(&self, key: &str) -> Result<Vec<IssueLink>> {
        CliBackend::new(self.runner.clone()).issue_links(key)
    }

    fn inspect_issue(&self, key: &str) -> Result<IssueInspect> {
        CliBackend::new(self.runner.clone()).inspect_issue(key)
    }

    fn resolve_vcs(&self, project_key: &str) -> Result<VcsRepo> {
        CliBackend::new(self.runner.clone()).resolve_vcs(project_key)
    }

    fn vcs_repo_map(&self) -> Result<Vec<VcsMapEntry>> {
        CliBackend::new(self.runner.clone()).vcs_repo_map()
    }

    fn create_issue(
        &self,
        project: &str,
        summary: &str,
        description: &str,
        assignee: Option<&str>,
    ) -> Result<String> {
        CliBackend::new(self.runner.clone()).create_issue(project, summary, description, assignee)
    }

    fn attach_file(&self, key: &str, file: &Path) -> Result<()> {
        CliBackend::new(self.runner.clone()).attach_file(key, file)
    }

    fn link_issue(&self, key: &str, link_type: &str, target: &str) -> Result<()> {
        CliBackend::new(self.runner.clone()).link_issue(key, link_type, target)
    }

    fn auth_verify(&self) -> Result<String> {
        CliBackend::new(self.runner.clone()).auth_verify()
    }

    fn list_query_top(&self, query: &str, top: u32) -> Result<Vec<serde_json::Value>> {
        CliBackend::new(self.runner.clone()).list_query_top(query, top)
    }

    fn project_show(&self, project_key: &str) -> Result<String> {
        CliBackend::new(self.runner.clone()).project_show(project_key)
    }
}

/// SPEC-8.2.1 through SPEC-8.2.4: marks `GithubForge` as usable by [`super::resolve`]/[`super::resolve_runner`].
impl Backend for GithubForge {
    fn name(&self) -> &'static str {
        "github"
    }
}

/// Restate a PR-create failure with the repo, the host, and the
/// permission hypothesis (the `fj` counterpart lives in `cli.rs`). The push
/// authenticates with the PAT-in-URL or host git auth, so a successful push does
/// not prove the API identity can see the repo.
fn pr_create_error(repo: &str, host: &str, branch: &str, e: Error) -> Error {
    Error::Other(anyhow::anyhow!(
        "creating the pull request for `{repo}` on {host} (head branch `{branch}`) failed: {e}. \
         The GitHub token may lack access to `{repo}`: a repo the token cannot see answers 404 \
         `not found` here even though the push succeeded."
    ))
}

/// Does this PR-create failure (either `gh pr create`'s local validation or
/// the MCP `create_pull_request` tool surfacing GitHub's REST error) mean
/// "an open PR for this head already exists"? `gh` validates the head/base
/// pair itself before calling the API and errors with `a pull request for
/// branch "<head>" into branch "<base>" already exists: <url>` (cli/cli,
/// `pkg/cmd/pr/create/create.go`); the REST `POST .../pulls` call the MCP
/// tool wraps answers a 422 Validation Failed with `A pull request already
/// exists for <owner>:<head>.` (GitHub REST API error reference). Both
/// contain "already exists", matched the same way `cli.rs`'s
/// `is_pr_already_exists` matches Forgejo's 409 text, rather than on a
/// status code neither `gh` nor the MCP tool surfaces here.
fn is_pr_already_exists(e: &Error) -> bool {
    e.to_string().to_lowercase().contains("already exists")
}

/// How a lookup attempt ended, for an error message that has to name both
/// causes. `None` is "the lookup ran and found no open PR". Mirrors
/// `cli.rs`'s `lookup_outcome`.
fn lookup_outcome(e: Option<&Error>) -> String {
    match e {
        Some(e) => format!("failed ({e})"),
        None => "succeeded and found no open PR for the branch".to_string(),
    }
}

/// A `pr create` failure where the open-PR lookup had ALSO failed.
/// [`pr_create_error`] alone reads as "PR creation failed" when the run
/// really could not check whether a PR already existed, so the lookup cause
/// is named alongside it. Mirrors `cli.rs`'s `pr_create_error_with_lookup`.
fn pr_create_error_with_lookup(
    repo: &str,
    host: &str,
    branch: &str,
    create_err: Error,
    lookup_err: Option<Error>,
) -> Error {
    let base = pr_create_error(repo, host, branch, create_err);
    match lookup_err {
        None => base,
        Some(l) => Error::Other(anyhow::anyhow!(
            "{base} The open-PR lookup for `{repo}` had also {}, so the runner could not tell \
             whether a PR already existed before creating one; both calls failed.",
            lookup_outcome(Some(&l))
        )),
    }
}

fn unsupported(op: &str) -> Error {
    Error::Other(anyhow::anyhow!(
        "GitHub forge does not support `{op}` (Forgejo CI-fix only)"
    ))
}

/// Split `owner/name` into its parts.
fn split_repo(repo: &str) -> Result<(&str, &str)> {
    repo.split_once('/')
        .filter(|(o, n)| !o.is_empty() && !n.is_empty())
        .ok_or_else(|| Error::Other(anyhow::anyhow!("repo `{repo}` is not `owner/name`")))
}

/// Parse `owner/name` from a git remote URL, handling both HTTPS
/// (`https://github.com/owner/name.git`) and SSH (`git@github.com:owner/name.git`)
/// forms, with or without the `.git` suffix.
fn parse_owner_repo(url: &str) -> Option<String> {
    let url = url.trim();
    let tail = if let Some(rest) = url.strip_prefix("https://") {
        // `host/owner/name` -> drop the host segment.
        rest.split_once('/').map(|(_, t)| t)?
    } else if let Some(rest) = url.strip_prefix("http://") {
        rest.split_once('/').map(|(_, t)| t)?
    } else if let Some((_, rest)) = url.split_once('@') {
        // `git@host:owner/name` -> drop `host:`.
        rest.split_once(':').map(|(_, t)| t)?
    } else {
        url
    };
    let repo = tail.trim_end_matches('/').trim_end_matches(".git");
    if repo.split('/').filter(|s| !s.is_empty()).count() >= 2 {
        Some(repo.to_string())
    } else {
        None
    }
}

/// Parse a [`PullRequest`] from the MCP `create_pull_request` result. The PR data
/// may be the result object itself, its `structuredContent`, or JSON embedded in
/// the first `content[].text` entry.
fn parse_pr_from_mcp(result: &Value) -> Result<PullRequest> {
    for candidate in mcp_pr_candidates(result) {
        let number = candidate.get("number").and_then(Value::as_u64);
        let url = candidate
            .get("html_url")
            .or_else(|| candidate.get("url"))
            .and_then(Value::as_str);
        if number.is_some() || url.is_some() {
            return Ok(PullRequest {
                number,
                url: url.unwrap_or_default().to_string(),
                // Filled in by the caller, which knows the branch it
                // pushed; the MCP result carries no head-branch field of its own.
                head_branch: None,
                push_comment_failure: None,
                push_ended_at: None,
            });
        }
    }
    Err(Error::Other(anyhow::anyhow!(
        "MCP create_pull_request result carried no PR number or URL: {result}"
    )))
}

/// The JSON objects that may carry the PR fields, in priority order.
fn mcp_pr_candidates(result: &Value) -> Vec<Value> {
    let mut out = Vec::new();
    if let Some(sc) = result.get("structuredContent") {
        out.push(sc.clone());
    }
    if let Some(text) = result
        .get("content")
        .and_then(Value::as_array)
        .and_then(|a| a.first())
        .and_then(|c| c.get("text"))
        .and_then(Value::as_str)
    {
        if let Ok(v) = serde_json::from_str::<Value>(text) {
            out.push(v);
        }
    }
    out.push(result.clone());
    out
}

/// Parse a [`PullRequest`] from `gh pr create` stdout, whose last non-empty line
/// is the PR URL (e.g. `https://github.com/owner/name/pull/42`).
fn parse_pr_from_gh(stdout: &str) -> PullRequest {
    let url = stdout
        .lines()
        .map(str::trim)
        .rev()
        .find(|l| l.contains("/pull/"))
        .unwrap_or_else(|| stdout.trim())
        .to_string();
    let number = url.rsplit_once("/pull/").and_then(|(_, rest)| {
        let digits: String = rest.chars().take_while(|c| c.is_ascii_digit()).collect();
        digits.parse::<u64>().ok()
    });
    PullRequest {
        number,
        url,
        // Filled in by the caller, which knows the branch it pushed.
        head_branch: None,
        push_comment_failure: None,
        push_ended_at: None,
    }
}

/// `gh pr view --json state,mergeable,mergeStateStatus,headRefOid`.
#[derive(Debug, serde::Deserialize)]
struct GhPrStatusDoc {
    state: String,
    #[serde(default)]
    mergeable: String,
    #[serde(default, rename = "mergeStateStatus")]
    merge_state_status: String,
    #[serde(default, rename = "headRefOid")]
    head_ref_oid: String,
}

/// Parse `gh pr view --json ...` stdout into a [`GhPrStatusDoc`].
fn parse_pr_status(stdout: &str) -> std::result::Result<GhPrStatusDoc, serde_json::Error> {
    serde_json::from_str(stdout.trim())
}

/// `gh api repos/<repo>/actions/runs?head_sha=<sha>`.
#[derive(Debug, Default, serde::Deserialize)]
struct GhWorkflowRunsDoc {
    #[serde(default, rename = "workflow_runs")]
    workflow_runs: Vec<GhWorkflowRun>,
}

/// One entry of `workflow_runs`. REST reports `status` and `conclusion` in
/// lowercase, unlike the GraphQL rollup's uppercase enums. `workflow_id` and
/// `run_number` identify the latest run per workflow (
/// `latest_runs_per_workflow` below); `created_at` breaks a `run_number` tie.
#[derive(Debug, Default, serde::Deserialize)]
struct GhWorkflowRun {
    #[serde(default)]
    status: String,
    #[serde(default)]
    conclusion: Option<String>,
    workflow_id: Option<u64>,
    run_number: Option<u64>,
    #[serde(default)]
    created_at: String,
}

/// `gh api repos/<repo>/commits/<sha>/status`.
#[derive(Debug, Default, serde::Deserialize)]
struct GhCommitStatusDoc {
    #[serde(default)]
    statuses: Vec<GhCommitStatusEntry>,
}

/// One entry of the combined status's `statuses` array.
#[derive(Debug, Default, serde::Deserialize)]
struct GhCommitStatusEntry {
    #[serde(default)]
    state: String,
}

/// One entry's resolved verdict.
enum CheckVerdict {
    Success,
    Pending,
    Failure,
}

/// Resolve one workflow run to a [`CheckVerdict`], or an error naming an
/// unrecognised `conclusion` value. `skipped` is `Pending`, never `Success`:
/// a skipped run (for example a draft-only job-level `if`)
/// verified nothing. [`latest_runs_per_workflow`] is what makes this safe to
/// call directly: it has already dropped every run but the latest per
/// workflow, so a draft-time `skipped` run superseded by a real run never
/// reaches here.
fn run_verdict(run: &GhWorkflowRun) -> Result<CheckVerdict> {
    if run.status != "completed" {
        return Ok(CheckVerdict::Pending);
    }
    match run.conclusion.as_deref().unwrap_or("") {
        "success" | "neutral" => Ok(CheckVerdict::Success),
        "skipped" => Ok(CheckVerdict::Pending),
        "failure" | "timed_out" | "cancelled" | "startup_failure" | "action_required" | "stale" => {
            Ok(CheckVerdict::Failure)
        }
        other => Err(Error::Other(anyhow::anyhow!(
            "gh api .../actions/runs: unrecognised workflow run conclusion `{other}`"
        ))),
    }
}

/// Collapse `runs` to the latest run per `workflow_id`: highest `run_number`,
/// then latest `created_at` on a tie. Older runs of the same workflow are
/// dropped so a superseded draft-time run can neither pass nor
/// fail the verdict. A run missing `workflow_id` or `run_number` is an error
/// naming the field, never defaulted: silently keeping or dropping it would
/// hide a real GitHub API response shape this code does not understand.
fn latest_runs_per_workflow(runs: &[GhWorkflowRun]) -> Result<Vec<&GhWorkflowRun>> {
    let mut latest: std::collections::HashMap<u64, &GhWorkflowRun> =
        std::collections::HashMap::new();
    for run in runs {
        let workflow_id = run.workflow_id.ok_or_else(|| {
            Error::Other(anyhow::anyhow!(
                "gh api .../actions/runs: workflow run is missing `workflow_id`"
            ))
        })?;
        let run_number = run.run_number.ok_or_else(|| {
            Error::Other(anyhow::anyhow!(
                "gh api .../actions/runs: workflow run is missing `run_number`"
            ))
        })?;
        match latest.entry(workflow_id) {
            std::collections::hash_map::Entry::Vacant(slot) => {
                slot.insert(run);
            }
            std::collections::hash_map::Entry::Occupied(mut slot) => {
                let current = *slot.get();
                let current_number = current.run_number.unwrap_or(0);
                let is_newer = run_number > current_number
                    || (run_number == current_number && run.created_at > current.created_at);
                if is_newer {
                    slot.insert(run);
                }
            }
        }
    }
    Ok(latest.into_values().collect())
}

/// Resolve one combined-status entry to a [`CheckVerdict`], or an error
/// naming an unrecognised `state` value.
fn status_verdict(entry: &GhCommitStatusEntry) -> Result<CheckVerdict> {
    match entry.state.as_str() {
        "success" => Ok(CheckVerdict::Success),
        "pending" => Ok(CheckVerdict::Pending),
        "failure" | "error" => Ok(CheckVerdict::Failure),
        other => Err(Error::Other(anyhow::anyhow!(
            "gh api .../commits/status: unrecognised status state `{other}`"
        ))),
    }
}

/// Combine every workflow run's and commit status's verdict: any failure
/// wins, else any pending, else success. An empty set (no runs and no
/// statuses) is `"pending"`, never `"success"`: nothing reported is not a
/// green verdict. `runs` must already be collapsed to the latest run per
/// workflow ([`latest_runs_per_workflow`]); this function does not filter.
fn combined_ci_state(runs: &[&GhWorkflowRun], statuses: &[GhCommitStatusEntry]) -> Result<String> {
    if runs.is_empty() && statuses.is_empty() {
        return Ok("pending".to_string());
    }
    let mut any_pending = false;
    for run in runs {
        match run_verdict(run)? {
            CheckVerdict::Failure => return Ok("failure".to_string()),
            CheckVerdict::Pending => any_pending = true,
            CheckVerdict::Success => {}
        }
    }
    for entry in statuses {
        match status_verdict(entry)? {
            CheckVerdict::Failure => return Ok("failure".to_string()),
            CheckVerdict::Pending => any_pending = true,
            CheckVerdict::Success => {}
        }
    }
    Ok(if any_pending {
        "pending".to_string()
    } else {
        "success".to_string()
    })
}

/// One entry of `gh pr list --json number,title,headRefOid,headRefName,baseRefName,author,url`.
#[derive(Debug, serde::Deserialize)]
struct GhPrEntry {
    number: u64,
    #[serde(default)]
    title: String,
    #[serde(default, rename = "headRefOid")]
    head_ref_oid: String,
    #[serde(default, rename = "headRefName")]
    head_ref_name: String,
    #[serde(default, rename = "baseRefName")]
    base_ref_name: String,
    #[serde(default)]
    author: GhPrAuthor,
    #[serde(default)]
    url: String,
    #[serde(default, rename = "isDraft")]
    is_draft: Option<bool>,
}

#[derive(Debug, Default, serde::Deserialize)]
struct GhPrAuthor {
    #[serde(default)]
    login: String,
}

impl GhPrEntry {
    fn into_forge_pr(self) -> ForgePullRequest {
        ForgePullRequest {
            number: self.number,
            title: self.title,
            head_sha: self.head_ref_oid,
            head_ref: self.head_ref_name,
            base_ref: self.base_ref_name,
            author: self.author.login,
            html_url: self.url,
            updated_at: String::new(),
            draft: self.is_draft,
        }
    }
}

/// Seam over the GitHub Actions REST API for the CI-failure webhook pipeline
/// ([`crate::forge_log::ActionLogClient`] / [`crate::forge_log::ActionRunsClient`]
/// / [`crate::forge_log::RepoFileClient`]), selected instead of
/// [`crate::provider::cli::FjForgeReads`] for a GitHub host
/// ([`is_github_host`]).
///
/// Every read goes through `gh api ... --hostname <host>`, never `gh run
/// view --log` (its own help text admits an unreliable job/log association
/// once a run has more than 25 jobs). GitHub's webhook `run_number` (the
/// trait methods' `run_number` parameter, from `workflow_run.run_number`) is
/// not the id the REST API addresses a run by (`workflow_run.id`), so
/// SPEC-3.5.1 through SPEC-3.5.18: [`GhForgeReads::find_run`] pages `GET /repos/{repo}/actions/runs`
/// newest-first and matches `run_number` locally, reusing
/// [`crate::forge_log::parse_runs_list_entries`]'s tolerant field-name
/// matching (GitHub's `run_number` / `id` / `path` / `updated_at` are among
/// its candidate keys). From the matched run's `global_id`, jobs and each
/// job's plaintext log are two further calls (`.../runs/{id}/jobs`, then
/// `.../jobs/{job_id}/logs` per job), unlike `fj actions logs`, which
/// returns every job's log in one response.
///
/// Unlike `fj`, `gh api` requires a credential even for a public repo
/// (verified empirically against a live public repo), so a `None` token
/// falls back to `gh auth token --hostname <host>` exactly as
/// [`GithubForge::effective_token`] does; with neither, every trait method
/// fails naming that.
pub struct GhForgeReads {
    runner: Arc<dyn CommandRunner>,
    gh: String,
    /// Wait schedule for a retried read-only `gh` call (parity
    /// with the `fj` read retry). Defaults to
    /// [`DEFAULT_READ_RETRY_WAITS`]; overridable so tests run with no delay.
    gh_read_retry_waits: [std::time::Duration; 3],
}

/// Runs requested per `gh api .../actions/runs` page.
const GH_RUNS_PER_PAGE: u32 = 100;

/// Pages searched for one target `run_number` before giving up: enough to
/// cover the 500 most recent runs, far more than the near-real-time webhook
/// delivery ever needs to look past.
const GH_RUN_LOOKUP_MAX_PAGES: u32 = 5;

impl GhForgeReads {
    /// Client using the default `gh` binary name.
    pub fn new(runner: Arc<dyn CommandRunner>) -> Self {
        Self {
            runner,
            gh: "gh".to_string(),
            gh_read_retry_waits: DEFAULT_READ_RETRY_WAITS,
        }
    }

    /// Override the binary name (tests point this at a stub).
    pub fn with_binary(mut self, gh: impl Into<String>) -> Self {
        self.gh = gh.into();
        self
    }

    /// Override the `gh` read-retry wait schedule (tests set this
    /// to all-zero so a retried read runs with no delay).
    pub fn with_gh_read_retry_waits(mut self, waits: [std::time::Duration; 3]) -> Self {
        self.gh_read_retry_waits = waits;
        self
    }

    /// `token` when given, else the daemon's own `gh auth token --hostname
    /// <host>` login.
    fn effective_token(
        &self,
        host: &str,
        token: Option<&str>,
    ) -> std::result::Result<String, String> {
        match token {
            Some(t) => Ok(t.to_string()),
            None => gh_auth_token(self.runner.as_ref(), &self.gh, host),
        }
    }

    /// `gh api --hostname <host> <endpoint> [extra...]`, GET by default.
    /// Retried up to four attempts total (parity with the `fj`
    /// read retry): every call through here is a read (run
    /// logs, run listing, run timing, repo file fetches).
    fn api_get(
        &self,
        host: &str,
        endpoint: &str,
        gh_token: &str,
        extra: &[&str],
    ) -> Result<CmdOutput> {
        let envs = [("GH_TOKEN", gh_token)];
        let mut args: Vec<&str> = vec!["api", "--hostname", host, endpoint];
        args.extend_from_slice(extra);
        run_read_retrying(
            self.runner.as_ref(),
            &self.gh,
            None,
            &args,
            &envs,
            &self.gh_read_retry_waits,
        )
    }

    /// Page `GET /repos/{repo}/actions/runs`, newest-first, until the page
    /// carrying `run_number` is found or [`GH_RUN_LOOKUP_MAX_PAGES`] is
    /// exhausted. Returns the matched [`crate::forge_log::RunEntry`]; its
    /// `global_id` is the id `/actions/runs/{id}` addresses.
    fn find_run(
        &self,
        host: &str,
        repo: &str,
        run_number: i64,
        gh_token: &str,
    ) -> std::result::Result<crate::forge_log::RunEntry, crate::forge_log::RunLogsOutcome> {
        use crate::forge_log::RunLogsOutcome;
        let per_page = GH_RUNS_PER_PAGE.to_string();
        for page in 1..=GH_RUN_LOOKUP_MAX_PAGES {
            let page_s = page.to_string();
            let endpoint = format!("repos/{repo}/actions/runs?per_page={per_page}&page={page_s}");
            let out = self.api_get(host, &endpoint, gh_token, &[]).map_err(|e| {
                RunLogsOutcome::Failed(format!("running {} api {endpoint}: {e}", self.gh))
            })?;
            if !out.ok {
                return Err(classify_gh_api_error(&out.stderr, out.exit_code));
            }
            let entries = crate::forge_log::parse_runs_list_entries(&out.stdout)
                .map_err(|e| RunLogsOutcome::Failed(format!("parsing gh api {endpoint}: {e}")))?;
            if let Some(entry) = entries.iter().find(|e| e.index == run_number) {
                return Ok(entry.clone());
            }
            if entries.len() < GH_RUNS_PER_PAGE as usize {
                break;
            }
        }
        Err(RunLogsOutcome::NotFound(format!(
            "no workflow run with run_number {run_number} found in the {} most recent runs of {repo}",
            GH_RUNS_PER_PAGE * GH_RUN_LOOKUP_MAX_PAGES
        )))
    }
}

/// Map a failed `gh api` invocation onto a [`crate::forge_log::RunLogsOutcome`].
/// `gh api` prints `gh: <message> (HTTP <code>)` on stderr (verified against a
/// live 403/404 response), so the code is the discriminator: 401/403 is a
/// rejected or under-scoped token (terminal), 404 is "not visible" (a private
/// repo without a token, a pruned run, or a job whose log already expired),
/// and anything else is a fault. Only `gh`'s own stderr is quoted; it carries
/// no token.
fn classify_gh_api_error(stderr: &str, exit_code: i32) -> crate::forge_log::RunLogsOutcome {
    use crate::forge_log::RunLogsOutcome;
    let detail = stderr
        .lines()
        .map(str::trim)
        .find(|l| !l.is_empty())
        .unwrap_or("no stderr")
        .to_string();
    if detail.contains("HTTP 401") {
        return RunLogsOutcome::AuthDenied(
            "HTTP 401: the log token is not a valid GitHub token (wrong value, expired, or revoked)"
                .to_string(),
        );
    }
    if detail.contains("HTTP 403") {
        return RunLogsOutcome::AuthDenied(
            "HTTP 403: the log token is valid but lacks Actions read access on this repo"
                .to_string(),
        );
    }
    if detail.contains("HTTP 404") {
        return RunLogsOutcome::NotFound(format!(
            "HTTP 404: not visible (private repo without a token, or pruned): {detail}"
        ));
    }
    RunLogsOutcome::Failed(format!("gh api exited {exit_code}: {detail}"))
}

/// Map a failed `gh api .../actions/runs` invocation onto a
/// [`crate::forge_log::RunsListOutcome`], on the same discriminator
/// [`classify_gh_api_error`] uses.
fn classify_gh_runs_error(stderr: &str, exit_code: i32) -> crate::forge_log::RunsListOutcome {
    use crate::forge_log::RunsListOutcome;
    let detail = stderr
        .lines()
        .map(str::trim)
        .find(|l| !l.is_empty())
        .unwrap_or("no stderr")
        .to_string();
    if detail.contains("HTTP 401") {
        return RunsListOutcome::AuthDenied(401);
    }
    if detail.contains("HTTP 403") {
        return RunsListOutcome::AuthDenied(403);
    }
    if detail.contains("HTTP 404") {
        return RunsListOutcome::NotFound;
    }
    RunsListOutcome::Failed(format!("gh api exited {exit_code}: {detail}"))
}

/// One `GET /repos/{repo}/actions/runs/{id}/jobs` document.
#[derive(Debug, Default, serde::Deserialize)]
struct GhJobsDoc {
    #[serde(default)]
    jobs: Vec<GhJobEntry>,
}

/// One job of a `GET .../jobs` document.
#[derive(Debug, serde::Deserialize)]
struct GhJobEntry {
    id: i64,
    #[serde(default)]
    name: String,
    #[serde(default)]
    status: String,
    #[serde(default)]
    conclusion: Option<String>,
}

/// SPEC-3.5.1 through SPEC-3.5.18: GitHub-side job log fetch for `forge_log`'s triage and
/// CI-diagnostic-context paths.
impl crate::forge_log::ActionLogClient for GhForgeReads {
    fn run_logs(
        &self,
        host: &str,
        repo: &str,
        run_number: i64,
        token: Option<&str>,
    ) -> crate::forge_log::RunLogsOutcome {
        use crate::forge_log::RunLogsOutcome;
        let gh_token = match self.effective_token(host, token) {
            Ok(t) => t,
            Err(e) => {
                return RunLogsOutcome::Failed(format!(
                    "no GitHub credential for host `{host}`: {e}"
                ))
            }
        };
        let run = match self.find_run(host, repo, run_number, &gh_token) {
            Ok(r) => r,
            Err(outcome) => return outcome,
        };
        let jobs_endpoint = format!(
            "repos/{repo}/actions/runs/{}/jobs?per_page=100",
            run.global_id
        );
        let out = match self.api_get(host, &jobs_endpoint, &gh_token, &[]) {
            Ok(out) => out,
            Err(e) => {
                return RunLogsOutcome::Failed(format!(
                    "running {} api {jobs_endpoint}: {e}",
                    self.gh
                ))
            }
        };
        if !out.ok {
            return classify_gh_api_error(&out.stderr, out.exit_code);
        }
        let doc: GhJobsDoc = match serde_json::from_str(out.stdout.trim()) {
            Ok(d) => d,
            Err(e) => {
                return RunLogsOutcome::Failed(format!("parsing gh api {jobs_endpoint}: {e}"))
            }
        };
        let mut jobs = Vec::with_capacity(doc.jobs.len());
        for job in doc.jobs {
            let log_endpoint = format!("repos/{repo}/actions/jobs/{}/logs", job.id);
            let (log, log_state, log_reason) =
                match self.api_get(host, &log_endpoint, &gh_token, &[]) {
                    Ok(out) if out.ok => (out.stdout, "available".to_string(), None),
                    Ok(out) => {
                        let reason = match classify_gh_api_error(&out.stderr, out.exit_code) {
                            RunLogsOutcome::NotFound(r) => {
                                (crate::forge_log::LOG_STATE_MISSING.to_string(), r)
                            }
                            RunLogsOutcome::AuthDenied(r) | RunLogsOutcome::Failed(r) => {
                                ("unavailable".to_string(), r)
                            }
                            RunLogsOutcome::Fetched(_) => unreachable!(
                            "classify_gh_api_error never returns Fetched from an !out.ok result"
                        ),
                        };
                        (String::new(), reason.0, Some(reason.1))
                    }
                    Err(e) => (
                        String::new(),
                        "unavailable".to_string(),
                        Some(format!("running {} api {log_endpoint}: {e}", self.gh)),
                    ),
                };
            let status = job
                .conclusion
                .filter(|c| !c.is_empty())
                .unwrap_or(job.status);
            jobs.push(crate::forge_log::JobLog {
                name: job.name,
                status,
                log,
                log_state,
                log_reason,
            });
        }
        RunLogsOutcome::Fetched(jobs)
    }
}

/// SPEC-3.5.1 through SPEC-3.5.18: GitHub-side run listing/timing for `forge_log`'s triage and
/// CI-diagnostic-context paths.
impl crate::forge_log::ActionRunsClient for GhForgeReads {
    fn list_runs(
        &self,
        host: &str,
        repo: &str,
        max_pages: u32,
        token: Option<&str>,
    ) -> crate::forge_log::RunsListOutcome {
        use crate::forge_log::RunsListOutcome;
        let gh_token = match self.effective_token(host, token) {
            Ok(t) => t,
            Err(e) => {
                return RunsListOutcome::Failed(format!(
                    "no GitHub credential for host `{host}`: {e}"
                ))
            }
        };
        let per_page = GH_RUNS_PER_PAGE.to_string();
        let mut all = Vec::new();
        for page in 1..=max_pages {
            let page_s = page.to_string();
            let endpoint = format!("repos/{repo}/actions/runs?per_page={per_page}&page={page_s}");
            let out = match self.api_get(host, &endpoint, &gh_token, &[]) {
                Ok(out) => out,
                Err(e) => {
                    if !all.is_empty() {
                        break;
                    }
                    return RunsListOutcome::Failed(format!(
                        "running {} api {endpoint}: {e}",
                        self.gh
                    ));
                }
            };
            if !out.ok {
                if !all.is_empty() {
                    break;
                }
                return classify_gh_runs_error(&out.stderr, out.exit_code);
            }
            let entries = match crate::forge_log::parse_runs_list_entries(&out.stdout) {
                Ok(e) => e,
                Err(e) => {
                    if !all.is_empty() {
                        break;
                    }
                    return RunsListOutcome::Failed(format!("parsing gh api {endpoint}: {e}"));
                }
            };
            let short = entries.len() < GH_RUNS_PER_PAGE as usize;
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
        let gh_token = self
            .effective_token(host, token)
            .map_err(|e| format!("no GitHub credential for host `{host}`: {e}"))?;
        let per_page = GH_RUNS_PER_PAGE.to_string();
        for page in 1..=GH_RUN_LOOKUP_MAX_PAGES {
            let page_s = page.to_string();
            let endpoint = format!("repos/{repo}/actions/runs?per_page={per_page}&page={page_s}");
            let out = self
                .api_get(host, &endpoint, &gh_token, &[])
                .map_err(|e| format!("running {} api {endpoint}: {e}", self.gh))?;
            if !out.ok {
                return Err(format!(
                    "gh api exited {}: {}",
                    out.exit_code,
                    out.stderr
                        .lines()
                        .map(str::trim)
                        .find(|l| !l.is_empty())
                        .unwrap_or("no stderr")
                ));
            }
            if let Ok(t) = crate::forge_log::parse_run_timing(&out.stdout, run_number) {
                return Ok(t);
            }
            let entries =
                crate::forge_log::parse_runs_list_entries(&out.stdout).unwrap_or_default();
            if entries.len() < GH_RUNS_PER_PAGE as usize {
                break;
            }
        }
        Err(format!(
            "no workflow run with run_number {run_number} found in the {} most recent runs of {repo}",
            GH_RUNS_PER_PAGE * GH_RUN_LOOKUP_MAX_PAGES
        ))
    }
}

/// SPEC-3.5.1 through SPEC-3.5.18: GitHub-side workflow YAML read for `forge_log`'s analysis pass.
impl crate::forge_log::RepoFileClient for GhForgeReads {
    fn read_file(
        &self,
        host: &str,
        repo: &str,
        path: &str,
        git_ref: &str,
        token: Option<&str>,
    ) -> std::result::Result<String, String> {
        let gh_token = self
            .effective_token(host, token)
            .map_err(|e| format!("no GitHub credential for host `{host}`: {e}"))?;
        let endpoint = format!("repos/{repo}/contents/{path}?ref={git_ref}");
        let out = self
            .api_get(
                host,
                &endpoint,
                &gh_token,
                &["-H", "Accept: application/vnd.github.raw+json"],
            )
            .map_err(|e| format!("running {} api {endpoint}: {e}", self.gh))?;
        if out.ok {
            Ok(out.stdout)
        } else {
            Err(format!(
                "gh api exited {}: {}",
                out.exit_code,
                out.stderr
                    .lines()
                    .map(str::trim)
                    .find(|l| !l.is_empty())
                    .unwrap_or("no stderr")
            ))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::forge_log::ActionLogClient;
    use crate::provider::cli::testutil::StubRunner;
    use std::sync::{Arc, Mutex};

    /// Two concurrent scratch-file writers racing on the exact
    /// same logical key (here, a fixed prefix standing in for a PR number)
    /// must never land on the same path. Before the fix, `scratch_file`
    /// built a fixed `<prefix>.md` name, so both threads wrote, and one
    /// clobbered the other's body; `tempfile`'s atomic random-suffix
    /// creation makes every call land on a distinct path.
    #[test]
    fn scratch_file_is_unique_for_concurrent_calls_with_the_same_prefix() {
        let barrier = Arc::new(std::sync::Barrier::new(2));
        let b1 = Arc::clone(&barrier);
        let b2 = Arc::clone(&barrier);
        let t1 = std::thread::spawn(move || {
            b1.wait();
            scratch_file("claude-run-race-test-7", "one").unwrap()
        });
        let t2 = std::thread::spawn(move || {
            b2.wait();
            scratch_file("claude-run-race-test-7", "two").unwrap()
        });
        let p1 = t1.join().unwrap();
        let p2 = t2.join().unwrap();
        assert_ne!(p1.to_path_buf(), p2.to_path_buf());
        assert_eq!(std::fs::read_to_string(&p1).unwrap(), "one");
        assert_eq!(std::fs::read_to_string(&p2).unwrap(), "two");
    }

    /// Stub transport recording calls; `initialize` succeeds/fails per config and
    /// `call_tool` returns a canned result.
    struct StubTransport {
        init_ok: bool,
        result: Value,
        /// When set, `call_tool` errors with this message instead of
        /// returning `result` (simulates GitHub's REST 422
        /// "already exists" on `create_pull_request`).
        fail_call: Option<String>,
        pub calls: Mutex<Vec<String>>,
    }

    impl StubTransport {
        fn new(init_ok: bool, result: Value) -> Self {
            Self {
                init_ok,
                result,
                fail_call: None,
                calls: Mutex::new(Vec::new()),
            }
        }

        /// A transport whose `call_tool` always fails with `message`.
        fn failing_call(init_ok: bool, message: &str) -> Self {
            Self {
                init_ok,
                result: Value::Null,
                fail_call: Some(message.to_string()),
                calls: Mutex::new(Vec::new()),
            }
        }
    }

    impl McpTransport for StubTransport {
        fn initialize(&self, _endpoint: &str, _token: Option<&str>) -> Result<()> {
            self.calls.lock().unwrap().push("initialize".to_string());
            if self.init_ok {
                Ok(())
            } else {
                Err(Error::Other(anyhow::anyhow!("endpoint unreachable")))
            }
        }

        fn call_tool(
            &self,
            _endpoint: &str,
            _token: Option<&str>,
            name: &str,
            _arguments: Value,
        ) -> Result<Value> {
            self.calls.lock().unwrap().push(format!("call:{name}"));
            if let Some(message) = &self.fail_call {
                return Err(Error::Other(anyhow::anyhow!("{message}")));
            }
            Ok(self.result.clone())
        }
    }

    /// Register the git interrogation + push every `create_pr` issues.
    /// `push_remote == "origin"` registers the no-credential fallback shape
    /// (plain `push origin <refspec>`); anything else is treated
    /// as "a credential resolved", registering the credential-helper-prefixed
    /// authenticated shape instead (the token itself never appears in argv
    /// any more, so `push_remote`'s exact URL text only selects which shape
    /// to stub, not what argv to expect).
    fn with_git(runner: StubRunner, branch: &str, push_remote: &str) -> StubRunner {
        let refspec = format!("HEAD:{branch}");
        let push_args: Vec<&str> = if push_remote == "origin" {
            vec!["push", "--no-verify", "origin", &refspec]
        } else {
            vec![
                "-c",
                "credential.helper=",
                "-c",
                crate::provider::CREDENTIAL_HELPER,
                "push",
                "--no-verify",
                "origin",
                &refspec,
            ]
        };
        runner
            .ok(
                "git",
                &["remote", "get-url", "origin"],
                "https://github.com/octo/widget.git\n",
            )
            .ok("git", &["rev-parse", "--abbrev-ref", "HEAD"], branch)
            .ok(
                "git",
                &["rev-parse", "--abbrev-ref", "origin/HEAD"],
                "origin/main\n",
            )
            .ok("git", &["log", "-1", "--pretty=format:%s"], "feat: x")
            .ok(
                "git",
                &["log", "-1", "--pretty=format:%b"],
                "body text\n\n#PROJ-1\n",
            )
            .ok("git", &push_args, "")
    }

    const NO_WAIT: [std::time::Duration; 3] = [std::time::Duration::ZERO; 3];

    /// `GithubForge::push`'s failure must carry a hook's
    /// stdout tail, exactly as `CliBackend::push_branch` does for Forgejo.
    #[test]
    fn push_failure_carries_the_hook_stdout_and_the_git_stderr() {
        let mut full = crate::provider::credential_helper_args().to_vec();
        full.extend(["push", "--no-verify", "origin", "HEAD:feat/x"]);
        let runner = Arc::new(StubRunner::new().fail_with_stdout(
            "git",
            &full,
            1,
            "running 2 tests\nfailures:\n    web::the_failing_test\n",
            "error: failed to push some refs to 'origin'",
        ));
        let forge = GithubForge::with_transport(
            runner.clone(),
            Arc::new(StubTransport::new(false, json!({}))),
            "https://api.githubcopilot.com/mcp/".into(),
            Some("ghtoken".into()),
        )
        .with_git_retry_waits(NO_WAIT);
        let err = forge
            .push(Path::new("/tmp/wd"), "github.com", "octo/widget", "feat/x")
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
    fn push_failure_with_empty_stdout_keeps_its_stderr_text_unchanged() {
        let mut full = crate::provider::credential_helper_args().to_vec();
        full.extend(["push", "--no-verify", "origin", "HEAD:feat/x"]);
        let runner = Arc::new(StubRunner::new().fail("git", &full, 1, " boom \n"));
        let forge = GithubForge::with_transport(
            runner.clone(),
            Arc::new(StubTransport::new(false, json!({}))),
            "https://api.githubcopilot.com/mcp/".into(),
            Some("ghtoken".into()),
        )
        .with_git_retry_waits(NO_WAIT);
        match forge
            .push(Path::new("/tmp/wd"), "github.com", "octo/widget", "feat/x")
            .unwrap_err()
        {
            Error::CliFailed { stderr, .. } => assert_eq!(stderr, "boom"),
            other => panic!("expected CliFailed, got {other:?}"),
        }
    }

    #[test]
    fn push_retries_once_and_succeeds_on_second_attempt() {
        let runner = Arc::new(with_git(StubRunner::new(), "feat/x", "origin").fail_once(
            "git",
            &["push", "--no-verify", "origin", "HEAD:feat/x"],
            1,
            "connection reset",
        ));
        let transport = Arc::new(StubTransport::new(
            true,
            json!({"structuredContent": {"number": 11, "html_url": "https://github.com/octo/widget/pull/11"}}),
        ));
        let forge = GithubForge::with_transport(
            runner.clone(),
            transport,
            "https://api.githubcopilot.com/mcp/".into(),
            None,
        )
        .with_git_retry_waits(NO_WAIT);
        forge
            .create_pr(
                Path::new("/tmp/wd"),
                "github.com",
                crate::action::PrStrategy::Branch,
            )
            .unwrap();
        let calls = runner.calls.lock().unwrap();
        let push_calls = calls
            .iter()
            .filter(|c| c.as_str() == "git push --no-verify origin HEAD:feat/x")
            .count();
        assert_eq!(push_calls, 2, "{calls:?}");
    }

    /// SPEC-3.3.8 through SPEC-3.3.19: `GithubForge::final_push` pushes HEAD when it
    /// is ahead of the detected base.
    #[test]
    fn final_push_pushes_ahead_commits() {
        let runner = Arc::new(with_git(StubRunner::new(), "feat/x", "origin").ok(
            "git",
            &["rev-list", "--count", "origin/main..HEAD"],
            "2\n",
        ));
        let forge = GithubForge::with_transport(
            runner.clone(),
            Arc::new(StubTransport::new(false, json!({}))),
            "https://api.githubcopilot.com/mcp/".into(),
            None,
        )
        .with_git_retry_waits(NO_WAIT);
        let report = forge
            .final_push(Path::new("/tmp/wd"), "github.com")
            .unwrap()
            .expect("a branch ahead of base should push");
        assert_eq!(report.branch, "feat/x");
        let calls = runner.calls.lock().unwrap();
        assert!(
            calls
                .iter()
                .any(|c| c == "git push --no-verify origin HEAD:feat/x"),
            "{calls:?}"
        );
    }

    /// `final_push` degrades to `Ok(None)` ("nothing to push") when HEAD
    /// carries no commit the base lacks, without attempting a push.
    #[test]
    fn final_push_is_a_noop_when_head_is_not_ahead_of_base() {
        let runner = Arc::new(with_git(StubRunner::new(), "feat/x", "origin").ok(
            "git",
            &["rev-list", "--count", "origin/main..HEAD"],
            "0\n",
        ));
        let forge = GithubForge::with_transport(
            runner.clone(),
            Arc::new(StubTransport::new(false, json!({}))),
            "https://api.githubcopilot.com/mcp/".into(),
            None,
        )
        .with_git_retry_waits(NO_WAIT);
        let report = forge
            .final_push(Path::new("/tmp/wd"), "github.com")
            .unwrap();
        assert!(report.is_none(), "{report:?}");
        let calls = runner.calls.lock().unwrap();
        assert!(
            !calls.iter().any(|c| c.contains("push")),
            "no push should be attempted: {calls:?}"
        );
    }

    /// A failing `rev-list` (a lost clone, a missing `origin/<base>`, ...)
    /// must propagate as `Err` from `final_push`, never degrade to a silent
    /// "0 commits ahead" no-op: SPEC-3.3.10.
    #[test]
    fn final_push_propagates_a_failing_rev_list_instead_of_degrading_to_noop() {
        let runner = Arc::new(with_git(StubRunner::new(), "feat/x", "origin").fail(
            "git",
            &["rev-list", "--count", "origin/main..HEAD"],
            128,
            "fatal: bad revision 'origin/main..HEAD'",
        ));
        let forge = GithubForge::with_transport(
            runner.clone(),
            Arc::new(StubTransport::new(false, json!({}))),
            "https://api.githubcopilot.com/mcp/".into(),
            None,
        )
        .with_git_retry_waits(NO_WAIT);
        let err = forge
            .final_push(Path::new("/tmp/wd"), "github.com")
            .unwrap_err();
        assert!(format!("{err}").contains("bad revision"));
        let calls = runner.calls.lock().unwrap();
        assert!(
            !calls.iter().any(|c| c.contains("push")),
            "no push should be attempted: {calls:?}"
        );
    }

    #[test]
    fn create_pr_refuses_a_template_heading_subject_before_any_push() {
        // GitHub's create path must reject a tip subject that is
        // a template heading before pushing.
        let runner = Arc::new(
            with_git(
                StubRunner::new(),
                "feat/x",
                "https://github.com/octo/widget.git",
            )
            .ok("git", &["log", "-1", "--pretty=format:%s"], "## Summary"),
        );
        let forge = GithubForge::with_transport(
            runner.clone(),
            Arc::new(StubTransport::new(false, json!({}))),
            "https://api.githubcopilot.com/mcp/".into(),
            None,
        );
        let err = forge
            .create_pr(
                Path::new("/tmp/wd"),
                "github.com",
                crate::action::PrStrategy::Branch,
            )
            .unwrap_err()
            .to_string();
        assert!(err.contains("## Summary"), "{err}");
        assert!(err.contains("feat/x"), "{err}");
        let calls = runner.calls.lock().unwrap();
        assert!(
            !calls.iter().any(|c| c.starts_with("git push")),
            "no push before the subject guard runs: {calls:?}"
        );
    }

    fn scan_forge(runner: Arc<StubRunner>) -> GithubForge {
        GithubForge::with_transport(
            runner,
            Arc::new(StubTransport::new(false, json!({}))),
            "https://api.githubcopilot.com/mcp/".into(),
            None,
        )
    }

    fn scan_runner(branch: &str, log: &str) -> StubRunner {
        StubRunner::new()
            .ok("git", &["rev-parse", "--abbrev-ref", "HEAD"], branch)
            .ok(
                "git",
                &["rev-parse", "--abbrev-ref", "origin/HEAD"],
                "origin/main\n",
            )
            .ok("git", &["log", "--format=%B", "origin/main..HEAD"], log)
    }

    #[test]
    fn scan_tracker_refs_is_empty_for_a_clean_branch() {
        let forge = scan_forge(Arc::new(scan_runner("feat/widget\n", "Add the widget.\n")));
        let hits = forge
            .scan_tracker_refs(Path::new("/tmp/wd"), Some(("Add widget", "A body.")))
            .unwrap();
        assert!(hits.is_empty(), "{hits:?}");
    }

    #[test]
    fn scan_tracker_refs_reports_each_key_once_from_branch_commits_and_pr_text() {
        let forge = scan_forge(Arc::new(scan_runner(
            "feat/ABC-1-widget\n",
            "Add it.\n\n#DEF-2\n",
        )));
        let hits = forge
            .scan_tracker_refs(Path::new("/tmp/wd"), Some(("ABC-1 title", "see GHI-3")))
            .unwrap();
        assert_eq!(hits, ["ABC-1", "DEF-2", "GHI-3"]);
    }

    #[test]
    fn scan_tracker_refs_propagates_a_git_failure() {
        let runner = Arc::new(StubRunner::new().fail(
            "git",
            &["rev-parse", "--abbrev-ref", "HEAD"],
            128,
            "fatal: not a git repository",
        ));
        let err = scan_forge(runner)
            .scan_tracker_refs(Path::new("/tmp/wd"), None)
            .unwrap_err()
            .to_string();
        assert!(err.contains("not a git repository"), "{err}");
    }

    #[test]
    fn repo_visibility_reads_is_private() {
        use crate::action::RepoVisibility;
        let args = ["repo", "view", "octo/widget", "--json", "isPrivate"];
        for (json, want) in [
            (r#"{"isPrivate":true}"#, RepoVisibility::Private),
            (r#"{"isPrivate":false}"#, RepoVisibility::Public),
        ] {
            let runner = Arc::new(StubRunner::new().ok("gh", &args, json));
            let forge = GithubForge::with_transport(
                runner,
                Arc::new(StubTransport::new(false, json!({}))),
                "https://api.githubcopilot.com/mcp/".into(),
                None,
            );
            assert_eq!(
                forge.repo_visibility("github.com", "octo/widget").unwrap(),
                want
            );
        }
    }

    #[test]
    fn repo_visibility_errors_on_a_missing_flag() {
        let args = ["repo", "view", "octo/widget", "--json", "isPrivate"];
        let runner = Arc::new(StubRunner::new().ok("gh", &args, r#"{"name":"x"}"#));
        let forge = GithubForge::with_transport(
            runner,
            Arc::new(StubTransport::new(false, json!({}))),
            "https://api.githubcopilot.com/mcp/".into(),
            None,
        );
        let err = forge
            .repo_visibility("github.com", "octo/widget")
            .unwrap_err()
            .to_string();
        assert!(err.contains("octo/widget"), "{err}");
    }

    #[test]
    fn refresh_pr_text_is_a_no_op_when_not_a_real_draft() {
        // A resumed-but-already-ready PR (isDraft: false) is left
        // untouched; no git reads, no `gh pr edit`.
        let runner = Arc::new(StubRunner::new().ok(
            "gh",
            &[
                "pr",
                "view",
                "7",
                "--repo",
                "octo/widget",
                "--json",
                "isDraft",
            ],
            r#"{"isDraft":false}"#,
        ));
        let forge = GithubForge::with_transport(
            runner.clone(),
            Arc::new(StubTransport::new(false, json!({}))),
            "https://api.githubcopilot.com/mcp/".into(),
            None,
        );
        forge
            .refresh_pr_text(Path::new("/tmp/wd"), "github.com", "octo/widget", 7)
            .unwrap();
        let calls = runner.calls.lock().unwrap();
        assert!(
            !calls.iter().any(|c| c.contains("pr edit")),
            "a non-draft PR must not be edited: {calls:?}"
        );
        assert!(
            !calls.iter().any(|c| c.starts_with("git")),
            "a non-draft PR's tip must never be read: {calls:?}"
        );
    }

    #[test]
    fn refresh_pr_text_overwrites_a_draft_prs_title_and_body() {
        // A real GitHub draft (isDraft: true) gets its title and
        // body overwritten from HEAD's current tip in one combined edit.
        let runner = Arc::new(
            StubRunner::new()
                .ok(
                    "gh",
                    &[
                        "pr",
                        "view",
                        "7",
                        "--repo",
                        "octo/widget",
                        "--json",
                        "isDraft",
                    ],
                    r#"{"isDraft":true}"#,
                )
                .ok("git", &["rev-parse", "--abbrev-ref", "HEAD"], "feat/x")
                .ok(
                    "git",
                    &["log", "-1", "--pretty=format:%s"],
                    "feat: the real thing",
                )
                .ok(
                    "git",
                    &["log", "-1", "--pretty=format:%b"],
                    "Finished.\n\n#MX-16",
                )
                .ok_prefix(
                    &format!(
                        "gh pr edit 7 --repo octo/widget --title feat: the real thing --body-file {}",
                        std::env::temp_dir()
                            .join("claude-run-pr-refresh-7-")
                            .display()
                    ),
                    "",
                ),
        );
        let forge = GithubForge::with_transport(
            runner.clone(),
            Arc::new(StubTransport::new(false, json!({}))),
            "https://api.githubcopilot.com/mcp/".into(),
            None,
        );
        forge
            .refresh_pr_text(Path::new("/tmp/wd"), "github.com", "octo/widget", 7)
            .unwrap();
        let calls = runner.calls.lock().unwrap();
        assert!(
            calls.iter().any(|c| c.starts_with(
                "gh pr edit 7 --repo octo/widget --title feat: the real thing --body-file"
            )),
            "the draft PR must be overwritten with HEAD's own title and body: {calls:?}"
        );
    }

    #[test]
    fn refresh_pr_text_refuses_a_template_heading_subject() {
        // The same subject guard `create_pr` applies also runs
        // here, so a HEAD that regressed to a bad subject refuses rather
        // than overwriting the PR with it.
        let runner = Arc::new(
            StubRunner::new()
                .ok(
                    "gh",
                    &[
                        "pr",
                        "view",
                        "7",
                        "--repo",
                        "octo/widget",
                        "--json",
                        "isDraft",
                    ],
                    r#"{"isDraft":true}"#,
                )
                .ok("git", &["rev-parse", "--abbrev-ref", "HEAD"], "feat/x")
                .ok("git", &["log", "-1", "--pretty=format:%s"], "## Summary"),
        );
        let forge = GithubForge::with_transport(
            runner.clone(),
            Arc::new(StubTransport::new(false, json!({}))),
            "https://api.githubcopilot.com/mcp/".into(),
            None,
        );
        let err = forge
            .refresh_pr_text(Path::new("/tmp/wd"), "github.com", "octo/widget", 7)
            .unwrap_err()
            .to_string();
        assert!(err.contains("## Summary"), "{err}");
        let calls = runner.calls.lock().unwrap();
        assert!(
            !calls.iter().any(|c| c.contains("pr edit")),
            "a bad subject must never reach gh pr edit: {calls:?}"
        );
    }

    #[test]
    fn is_github_host_matches_dotcom_and_configured_ghe() {
        assert!(is_github_host("github.com", &[]));
        assert!(is_github_host("GitHub.com", &[]));
        assert!(!is_github_host("dev.a8n.run", &[]));
        let ghe = vec!["ghe.example.com".to_string()];
        assert!(is_github_host("ghe.example.com", &ghe));
        assert!(!is_github_host("other.example.com", &ghe));
    }

    #[test]
    fn pr_web_url_uses_pull_for_github_and_pulls_for_forgejo() {
        assert_eq!(
            pr_web_url("github.com", "octo/widget", 42, &[]),
            "https://github.com/octo/widget/pull/42"
        );
        let ghe = vec!["ghe.example.com".to_string()];
        assert_eq!(
            pr_web_url("ghe.example.com", "octo/widget", 42, &ghe),
            "https://ghe.example.com/octo/widget/pull/42"
        );
        assert_eq!(
            pr_web_url("dev.a8n.run", "contoso/claude-run", 7, &[]),
            "https://dev.a8n.run/contoso/claude-run/pulls/7"
        );
    }

    #[test]
    fn parse_owner_repo_handles_https_and_ssh() {
        assert_eq!(
            parse_owner_repo("https://github.com/octo/widget.git").as_deref(),
            Some("octo/widget")
        );
        assert_eq!(
            parse_owner_repo("https://github.com/octo/widget").as_deref(),
            Some("octo/widget")
        );
        assert_eq!(
            parse_owner_repo("git@github.com:octo/widget.git").as_deref(),
            Some("octo/widget")
        );
        assert_eq!(parse_owner_repo("not-a-url"), None);
    }

    #[test]
    fn parse_pr_from_gh_pulls_url_and_number() {
        let pr = parse_pr_from_gh("\nhttps://github.com/octo/widget/pull/42\n");
        assert_eq!(pr.number, Some(42));
        assert_eq!(pr.url, "https://github.com/octo/widget/pull/42");
    }

    #[test]
    fn parse_pr_from_mcp_reads_structured_then_text() {
        // structuredContent wins.
        let v = json!({"structuredContent": {"number": 7, "html_url": "u7"}});
        let pr = parse_pr_from_mcp(&v).unwrap();
        assert_eq!(pr.number, Some(7));
        assert_eq!(pr.url, "u7");
        // content[].text JSON is parsed when no structuredContent.
        let v =
            json!({"content": [{"type": "text", "text": "{\"number\":9,\"html_url\":\"u9\"}"}]});
        let pr = parse_pr_from_mcp(&v).unwrap();
        assert_eq!(pr.number, Some(9));
        assert_eq!(pr.url, "u9");
    }

    #[test]
    fn create_pr_prefers_mcp() {
        // MCP reachable -> create_pull_request used; the PR itself never
        // consults gh, though the push below falls back to the daemon's own
        // `gh` login since no action token_ref is set.
        let push_remote = "https://x-access-token:ghp_from_login@github.com/octo/widget.git";
        let body_arg = std::env::temp_dir()
            .join("claude-run-push-comment-11-initial_push__PR_opened_.md")
            .to_string_lossy()
            .to_string();
        let runner = Arc::new(
            with_git(StubRunner::new(), "feat/x", push_remote)
                .ok(
                    "gh",
                    &["auth", "token", "--hostname", "github.com"],
                    "ghp_from_login\n",
                )
                .ok("gh", &list_open_prs_args("octo/widget"), "[]")
                .ok(
                    "gh",
                    &[
                        "pr",
                        "comment",
                        "11",
                        "--repo",
                        "octo/widget",
                        "--body-file",
                        &body_arg,
                    ],
                    "",
                ),
        );
        let transport = Arc::new(StubTransport::new(
            true,
            json!({"structuredContent": {"number": 11, "html_url": "https://github.com/octo/widget/pull/11"}}),
        ));
        let forge = GithubForge::with_transport(
            runner.clone(),
            transport.clone(),
            "https://api.githubcopilot.com/mcp/".into(),
            None,
        );
        let pr = forge
            .create_pr(
                Path::new("/tmp/wd"),
                "github.com",
                crate::action::PrStrategy::Branch,
            )
            .unwrap();
        assert_eq!(pr.number, Some(11));
        assert_eq!(pr.url, "https://github.com/octo/widget/pull/11");
        let tcalls = transport.calls.lock().unwrap();
        assert!(
            tcalls.iter().any(|c| c == "call:create_pull_request"),
            "{tcalls:?}"
        );
        // The branch was pushed to `origin`, authenticated per invocation
        // through the credential-helper mechanism with the token resolved via
        // the daemon's own `gh` login; the token itself never appears in
        // argv. PR creation never consulted `gh` itself.
        let calls = runner.calls.lock().unwrap();
        assert!(
            calls.iter().any(|c| c.contains("credential.helper=")
                && c.ends_with("push --no-verify origin HEAD:feat/x")),
            "{calls:?}"
        );
        for call in calls.iter() {
            assert!(!call.contains("ghp_from_login"), "{call}");
        }
        // PR creation itself never consulted `gh`; the only other `gh` calls
        // are the open-PR lookup (empty, so no adoption) and the
        // push comment posted after the push succeeded.
        assert!(
            !calls.iter().any(|c| c.starts_with("gh ")
                && c != "gh auth token --hostname github.com"
                && !c.starts_with("gh pr list")
                && !c.starts_with("gh pr comment 11")),
            "{calls:?}"
        );
        assert!(
            calls.iter().any(|c| c.starts_with("gh pr comment 11")),
            "the push comment must be posted after a successful push: {calls:?}"
        );
        drop(calls);
        let envs = runner.envs.lock().unwrap();
        assert!(
            envs.iter().any(|(bin, env)| bin == "git"
                && env
                    .iter()
                    .any(|(k, v)| k == "CLAUDE_RUN_GIT_PASSWORD" && v == "ghp_from_login")),
            "the token resolved via gh auth token must reach the push via env: {envs:?}"
        );
    }

    #[test]
    fn create_pr_falls_back_to_gh_when_mcp_unreachable() {
        let runner = Arc::new(
            with_git(StubRunner::new(), "feat/x", "origin")
                .ok("gh", &["--version"], "gh version 2.0.0")
                .ok(
                    "gh",
                    &[
                        "pr",
                        "create",
                        "--head",
                        "feat/x",
                        "--base",
                        "main",
                        "--title",
                        "feat: x",
                        "--body",
                        "body text\n\n#PROJ-1",
                    ],
                    "https://github.com/octo/widget/pull/5\n",
                ),
        );
        let transport = Arc::new(StubTransport::new(false, Value::Null));
        let forge = GithubForge::with_transport(
            runner.clone(),
            transport,
            "https://api.githubcopilot.com/mcp/".into(),
            None,
        );
        let pr = forge
            .create_pr(
                Path::new("/tmp/wd"),
                "github.com",
                crate::action::PrStrategy::Branch,
            )
            .unwrap();
        assert_eq!(pr.number, Some(5));
        assert_eq!(pr.url, "https://github.com/octo/widget/pull/5");
        let calls = runner.calls.lock().unwrap();
        assert!(
            calls.iter().any(|c| c.starts_with("gh pr create")),
            "{calls:?}"
        );
    }

    #[test]
    fn create_pr_marks_resumed_run_push_when_remote_already_has_the_branch() {
        // A non-empty `ls-remote` before the push means this
        // branch was pushed before, so the event is `resumed-run push`, not
        // `initial push (PR opened)`.
        let body_arg = std::env::temp_dir()
            .join("claude-run-push-comment-5-resumed-run_push.md")
            .to_string_lossy()
            .to_string();
        let runner = Arc::new(
            with_git(StubRunner::new(), "feat/x", "origin")
                .ok(
                    "git",
                    &["ls-remote", "--heads", "origin", "feat/x"],
                    "abc123\trefs/heads/feat/x\n",
                )
                .ok("git", &["rev-parse", "HEAD"], "def456\n")
                .ok(
                    "git",
                    &["log", "--format=%s", "abc123..def456"],
                    "feat: x\n",
                )
                .ok("gh", &["--version"], "gh version 2.0.0")
                .ok(
                    "gh",
                    &[
                        "pr",
                        "create",
                        "--head",
                        "feat/x",
                        "--base",
                        "main",
                        "--title",
                        "feat: x",
                        "--body",
                        "body text\n\n#PROJ-1",
                    ],
                    "https://github.com/octo/widget/pull/5\n",
                )
                .ok(
                    "gh",
                    &[
                        "pr",
                        "comment",
                        "5",
                        "--repo",
                        "octo/widget",
                        "--body-file",
                        &body_arg,
                    ],
                    "",
                ),
        );
        let transport = Arc::new(StubTransport::new(false, Value::Null));
        let forge = GithubForge::with_transport(
            runner.clone(),
            transport,
            "https://api.githubcopilot.com/mcp/".into(),
            None,
        );
        let pr = forge
            .create_pr(
                Path::new("/tmp/wd"),
                "github.com",
                crate::action::PrStrategy::Branch,
            )
            .unwrap();
        assert_eq!(pr.number, Some(5));
        assert_eq!(pr.push_comment_failure, None);
        let calls = runner.calls.lock().unwrap();
        assert!(
            calls.iter().any(|c| c.starts_with("gh pr comment 5")),
            "the resumed-run push comment must be posted: {calls:?}"
        );
    }

    #[test]
    fn create_pr_with_draft_posts_timeout_salvage_push_comment() {
        // `draft` always overrides the event to `timeout
        // salvage push`, regardless of whether the remote already had the
        // branch.
        let body_arg = std::env::temp_dir()
            .join("claude-run-push-comment-9-timeout_salvage_push.md")
            .to_string_lossy()
            .to_string();
        let runner = Arc::new(
            with_git(StubRunner::new(), "feat/x", "origin")
                .ok("git", &["ls-remote", "--heads", "origin", "feat/x"], "")
                .ok("git", &["rev-parse", "HEAD"], "def456\n")
                .ok("gh", &["--version"], "gh version 2.0.0")
                .ok(
                    "gh",
                    &[
                        "pr",
                        "create",
                        "--head",
                        "feat/x",
                        "--base",
                        "main",
                        "--title",
                        "feat: x",
                        "--body",
                        "salvage body",
                        "--draft",
                    ],
                    "https://github.com/octo/widget/pull/9\n",
                )
                .ok(
                    "gh",
                    &[
                        "pr",
                        "comment",
                        "9",
                        "--repo",
                        "octo/widget",
                        "--body-file",
                        &body_arg,
                    ],
                    "",
                ),
        );
        let transport = Arc::new(StubTransport::new(false, Value::Null));
        let forge = GithubForge::with_transport(
            runner.clone(),
            transport,
            "https://api.githubcopilot.com/mcp/".into(),
            None,
        );
        let pr = forge
            .create_pr_with_draft(
                Path::new("/tmp/wd"),
                "github.com",
                crate::action::PrStrategy::Branch,
                true,
                Some("salvage body"),
            )
            .unwrap();
        assert_eq!(pr.number, Some(9));
        assert_eq!(pr.push_comment_failure, None);
        let calls = runner.calls.lock().unwrap();
        assert!(
            calls.iter().any(|c| c.starts_with("gh pr comment 9")),
            "the timeout salvage push comment must be posted: {calls:?}"
        );
    }

    #[test]
    fn create_pr_errors_no_backend_when_neither_available() {
        // MCP unreachable and gh absent -> NoBackend listing both attempts.
        let runner = Arc::new(with_git(StubRunner::new(), "feat/x", "origin").missing("gh"));
        let transport = Arc::new(StubTransport::new(false, Value::Null));
        let forge = GithubForge::with_transport(
            runner,
            transport,
            "https://api.githubcopilot.com/mcp/".into(),
            None,
        );
        match forge
            .create_pr(
                Path::new("/tmp/wd"),
                "github.com",
                crate::action::PrStrategy::Branch,
            )
            .unwrap_err()
        {
            Error::NoBackend(tried) => {
                assert!(tried.contains("mcp:"), "{tried}");
                assert!(tried.contains("gh:"), "{tried}");
            }
            other => panic!("expected NoBackend, got {other:?}"),
        }
    }

    /// The two GitHub preflight probes for `repo`, as arg lists.
    fn view_args(repo: &str) -> Vec<&str> {
        vec!["repo", "view", repo, "--json", "nameWithOwner"]
    }

    fn pr_list_args(repo: &str) -> Vec<&str> {
        vec![
            "pr", "list", "--repo", repo, "--state", "open", "--limit", "1", "--json", "number",
        ]
    }

    #[test]
    fn repo_access_probes_gh_with_the_pat_and_names_host_and_repo() {
        // Both reads run `gh` with the action's PAT as GH_TOKEN, so
        // they test the identity that will open the PR. The second
        // read exercises the pull-request capability a fine-grained PAT scopes
        // separately from repo metadata. A denial names the host and `owner/repo`.
        let ok_runner = Arc::new(
            StubRunner::new()
                .ok(
                    "gh",
                    &view_args("octo/widget"),
                    r#"{"nameWithOwner":"octo/widget"}"#,
                )
                .ok("gh", &pr_list_args("octo/widget"), "[]"),
        );
        let forge = GithubForge::new(
            ok_runner.clone(),
            "https://api.githubcopilot.com/mcp/".into(),
            Some("ghp_secret".into()),
        );
        forge.repo_access("github.com", "octo/widget").unwrap();
        let envs = ok_runner.envs.lock().unwrap();
        assert_eq!(envs.len(), 2);
        for (bin, env) in envs.iter() {
            assert_eq!(bin, "gh");
            assert_eq!(
                *env,
                vec![("GH_TOKEN".to_string(), "ghp_secret".to_string())]
            );
        }
        drop(envs);

        let denied = GithubForge::new(
            Arc::new(StubRunner::new().fail(
                "gh",
                &view_args("octo/secret"),
                1,
                "GraphQL: Could not resolve to a Repository",
            )),
            "https://api.githubcopilot.com/mcp/".into(),
            Some("ghp_secret".into()),
        );
        let err = denied
            .repo_access("github.com", "octo/secret")
            .unwrap_err()
            .to_string();
        assert!(err.contains("octo/secret"), "got {err}");
        assert!(err.contains("github.com"), "got {err}");
        assert!(err.contains("permission"), "got {err}");
        assert!(err.contains("not visible"), "got {err}");
    }

    #[test]
    fn repo_access_fails_when_only_the_pull_request_probe_is_denied() {
        // A PAT with repo metadata but no pull-request read passes
        // `gh repo view` and is refused `gh pr list`. The error names the failing
        // capability, the status, and the `pull_request` scope to add.
        let forge = GithubForge::new(
            Arc::new(
                StubRunner::new()
                    .ok(
                        "gh",
                        &view_args("octo/widget"),
                        r#"{"nameWithOwner":"octo/widget"}"#,
                    )
                    .fail(
                        "gh",
                        &pr_list_args("octo/widget"),
                        1,
                        "HTTP 403: Resource not accessible by personal access token",
                    ),
            ),
            "https://api.githubcopilot.com/mcp/".into(),
            Some("ghp_secret".into()),
        );
        let err = forge
            .repo_access("github.com", "octo/widget")
            .unwrap_err()
            .to_string();
        assert!(err.contains("pr list"), "got {err}");
        assert!(err.contains("403"), "got {err}");
        assert!(err.contains("pull_request"), "got {err}");
        assert!(err.contains("unit permission"), "got {err}");
        assert!(!err.contains("not visible"), "got {err}");
    }

    #[test]
    fn create_pr_pushes_with_token_to_authenticated_url() {
        // A token routes the push through the credential helper, never a
        // token-bearing URL in argv.
        let push_remote = "https://x-access-token:ghp_secret@github.com/octo/widget.git";
        let runner = Arc::new(with_git(StubRunner::new(), "feat/x", push_remote));
        let transport = Arc::new(StubTransport::new(
            true,
            json!({"structuredContent": {"number": 1, "html_url": "u1"}}),
        ));
        let forge = GithubForge::with_transport(
            runner.clone(),
            transport,
            "https://api.githubcopilot.com/mcp/".into(),
            Some("ghp_secret".into()),
        );
        forge
            .create_pr(
                Path::new("/tmp/wd"),
                "github.com",
                crate::action::PrStrategy::Branch,
            )
            .unwrap();
        let calls = runner.calls.lock().unwrap();
        assert!(
            calls.iter().any(|c| c.contains("credential.helper=")
                && c.ends_with("push --no-verify origin HEAD:feat/x")),
            "{calls:?}"
        );
        for call in calls.iter() {
            assert!(!call.contains("ghp_secret"), "{call}");
        }
        drop(calls);
        let envs = runner.envs.lock().unwrap();
        assert!(
            envs.iter().any(|(bin, env)| bin == "git"
                && env
                    .iter()
                    .any(|(k, v)| k == "CLAUDE_RUN_GIT_PASSWORD" && v == "ghp_secret")),
            "the configured token must reach the push via env, not argv: {envs:?}"
        );
    }

    /// `gh pr create`'s args for the standard `with_git` fixture (branch
    /// `feat/x`, base `main`, title `feat: x`, body `body text\n\n#PROJ-1`).
    fn create_args() -> Vec<&'static str> {
        vec![
            "pr",
            "create",
            "--head",
            "feat/x",
            "--base",
            "main",
            "--title",
            "feat: x",
            "--body",
            "body text\n\n#PROJ-1",
        ]
    }

    #[test]
    fn create_pr_adopts_an_existing_open_pr_on_the_gh_path_with_no_create_call() {
        // (a) An open PR already exists for `feat/x`: adopted with no `gh pr
        // create` call, even though the `gh` backend is the only one
        // configured (proves adoption runs before the backend walk).
        let open_pr = r#"[{"number":42,"title":"feat: x","headRefOid":"abc123","headRefName":"feat/x","baseRefName":"main","author":{"login":"claude-run"},"url":"https://github.com/octo/widget/pull/42"}]"#;
        let body_arg = std::env::temp_dir()
            .join("claude-run-push-comment-42-initial_push__PR_opened_.md")
            .to_string_lossy()
            .to_string();
        let runner = Arc::new(
            with_git(StubRunner::new(), "feat/x", "origin")
                .ok("gh", &list_open_prs_args("octo/widget"), open_pr)
                .ok(
                    "gh",
                    &[
                        "pr",
                        "comment",
                        "42",
                        "--repo",
                        "octo/widget",
                        "--body-file",
                        &body_arg,
                    ],
                    "",
                ),
        );
        let transport = Arc::new(StubTransport::new(false, Value::Null));
        let forge = GithubForge::with_transport(
            runner.clone(),
            transport,
            "https://api.githubcopilot.com/mcp/".into(),
            None,
        )
        .with_priority(vec![BackendKind::Gh]);
        let pr = forge
            .create_pr(
                Path::new("/tmp/wd"),
                "github.com",
                crate::action::PrStrategy::Branch,
            )
            .unwrap();
        assert_eq!(pr.number, Some(42));
        assert_eq!(pr.url, "https://github.com/octo/widget/pull/42");
        assert_eq!(pr.head_branch, Some("feat/x".to_string()));
        let calls = runner.calls.lock().unwrap();
        assert!(
            !calls.iter().any(|c| c.starts_with("gh pr create")),
            "adoption must issue no create call: {calls:?}"
        );
        assert!(
            calls.iter().any(|c| c.starts_with("gh pr comment 42")),
            "the push comment must still be posted: {calls:?}"
        );
    }

    #[test]
    fn create_pr_adopts_an_existing_open_pr_on_the_mcp_path_with_no_create_call() {
        // (b) Same as (a), but with the MCP backend preferred: adoption runs
        // before the backend walk regardless of which backend would have
        // been used, so no `create_pull_request` call is issued either.
        let open_pr = r#"[{"number":42,"title":"feat: x","headRefOid":"abc123","headRefName":"feat/x","baseRefName":"main","author":{"login":"claude-run"},"url":"https://github.com/octo/widget/pull/42"}]"#;
        let body_arg = std::env::temp_dir()
            .join("claude-run-push-comment-42-initial_push__PR_opened_.md")
            .to_string_lossy()
            .to_string();
        let runner = Arc::new(
            with_git(StubRunner::new(), "feat/x", "origin")
                .ok("gh", &list_open_prs_args("octo/widget"), open_pr)
                .ok(
                    "gh",
                    &[
                        "pr",
                        "comment",
                        "42",
                        "--repo",
                        "octo/widget",
                        "--body-file",
                        &body_arg,
                    ],
                    "",
                ),
        );
        let transport = Arc::new(StubTransport::new(
            true,
            json!({"structuredContent": {"number": 999, "html_url": "https://github.com/octo/widget/pull/999"}}),
        ));
        let forge = GithubForge::with_transport(
            runner.clone(),
            transport.clone(),
            "https://api.githubcopilot.com/mcp/".into(),
            None,
        )
        .with_priority(vec![BackendKind::Mcp]);
        let pr = forge
            .create_pr(
                Path::new("/tmp/wd"),
                "github.com",
                crate::action::PrStrategy::Branch,
            )
            .unwrap();
        assert_eq!(pr.number, Some(42), "the EXISTING pr is adopted, not 999");
        let tcalls = transport.calls.lock().unwrap();
        assert!(
            !tcalls.iter().any(|c| c == "call:create_pull_request"),
            "adoption must issue no create call: {tcalls:?}"
        );
    }

    #[test]
    fn create_pr_creates_when_no_open_pr_exists() {
        // (c) No existing open PR for `feat/x`: the create path runs
        // unchanged, exactly as it did.
        let runner = Arc::new(
            with_git(StubRunner::new(), "feat/x", "origin")
                .ok("gh", &list_open_prs_args("octo/widget"), "[]")
                .ok("gh", &["--version"], "gh version 2.0.0")
                .ok(
                    "gh",
                    &create_args(),
                    "https://github.com/octo/widget/pull/5\n",
                ),
        );
        let transport = Arc::new(StubTransport::new(false, Value::Null));
        let forge = GithubForge::with_transport(
            runner.clone(),
            transport,
            "https://api.githubcopilot.com/mcp/".into(),
            None,
        );
        let pr = forge
            .create_pr(
                Path::new("/tmp/wd"),
                "github.com",
                crate::action::PrStrategy::Branch,
            )
            .unwrap();
        assert_eq!(pr.number, Some(5));
        let calls = runner.calls.lock().unwrap();
        assert!(
            calls.iter().any(|c| c.starts_with("gh pr create")),
            "{calls:?}"
        );
    }

    #[test]
    fn contract_adopts_existing_open_pr() {
        // The shared `crate::provider::contract` assertion,
        // exercised here with a `GithubForge` double, mirrors the same
        // assertion run against `CliBackend` in `cli.rs`'s own test module.
        let open_pr = r#"[{"number":777,"title":"feat: x","headRefOid":"abc123","headRefName":"feat/x","baseRefName":"main","author":{"login":"claude-run"},"url":"https://github.com/octo/widget/pull/777"}]"#;
        let body_arg = std::env::temp_dir()
            .join("claude-run-push-comment-777-initial_push__PR_opened_.md")
            .to_string_lossy()
            .to_string();
        let runner = Arc::new(
            with_git(StubRunner::new(), "feat/x", "origin")
                .ok("gh", &list_open_prs_args("octo/widget"), open_pr)
                .ok(
                    "gh",
                    &[
                        "pr",
                        "comment",
                        "777",
                        "--repo",
                        "octo/widget",
                        "--body-file",
                        &body_arg,
                    ],
                    "",
                ),
        );
        let transport = Arc::new(StubTransport::new(false, Value::Null));
        let forge = GithubForge::with_transport(
            runner,
            transport,
            "https://api.githubcopilot.com/mcp/".into(),
            None,
        );
        crate::provider::contract::assert_adopts_existing_open_pr(
            &forge,
            Path::new("/tmp/wd"),
            "github.com",
            777,
        );
    }

    #[test]
    fn contract_creates_when_no_open_pr() {
        // The other half of the shared contract, run against
        // `GithubForge`.
        let runner = Arc::new(
            with_git(StubRunner::new(), "feat/x", "origin")
                .ok("gh", &list_open_prs_args("octo/widget"), "[]")
                .ok("gh", &["--version"], "gh version 2.0.0")
                .ok(
                    "gh",
                    &create_args(),
                    "https://github.com/octo/widget/pull/5\n",
                ),
        );
        let transport = Arc::new(StubTransport::new(false, Value::Null));
        let forge = GithubForge::with_transport(
            runner,
            transport,
            "https://api.githubcopilot.com/mcp/".into(),
            None,
        );
        crate::provider::contract::assert_creates_when_no_open_pr(
            &forge,
            Path::new("/tmp/wd"),
            "github.com",
            5,
        )
        .unwrap();
    }

    #[test]
    fn create_pr_creates_when_the_open_pr_lookup_fails() {
        // (d) The lookup is an optimization: a failure degrades to "assume
        // no open PR", still creates the PR, and records an operator-visible
        // notice naming the cause.
        let runner = Arc::new(
            with_git(StubRunner::new(), "feat/x", "origin")
                .fail(
                    "gh",
                    &list_open_prs_args("octo/widget"),
                    1,
                    "HTTP 403: Resource not accessible by integration",
                )
                .ok("gh", &["--version"], "gh version 2.0.0")
                .ok(
                    "gh",
                    &create_args(),
                    "https://github.com/octo/widget/pull/5\n",
                ),
        );
        let transport = Arc::new(StubTransport::new(false, Value::Null));
        let forge = GithubForge::with_transport(
            runner.clone(),
            transport,
            "https://api.githubcopilot.com/mcp/".into(),
            None,
        )
        .with_gh_read_retry_waits(NO_WAIT);
        let pr = forge
            .create_pr(
                Path::new("/tmp/wd"),
                "github.com",
                crate::action::PrStrategy::Branch,
            )
            .unwrap();
        assert_eq!(pr.number, Some(5), "a failed lookup must not abort");
        let notices = forge.take_notices();
        assert_eq!(notices.len(), 1, "{notices:?}");
        assert!(notices[0].contains("octo/widget"), "{}", notices[0]);
        assert!(
            notices[0].contains("Resource not accessible"),
            "{}",
            notices[0]
        );
        assert!(forge.take_notices().is_empty(), "drained");
        let calls = runner.calls.lock().unwrap();
        assert!(
            calls.iter().any(|c| c.starts_with("gh pr create")),
            "must fall through to create: {calls:?}"
        );
    }

    #[test]
    fn create_pr_retries_the_lookup_once_when_gh_says_a_pr_already_exists() {
        // (e) The race the degraded path exposes: the first lookup fails, the
        // create runs, and `gh` rejects it because a PR for this head
        // already exists. Exactly one lookup retry follows, and it now
        // succeeds, so the existing PR is adopted instead of the run
        // failing.
        let open_pr = r#"[{"number":42,"title":"feat: x","headRefOid":"abc123","headRefName":"feat/x","baseRefName":"main","author":{"login":"claude-run"},"url":"https://github.com/octo/widget/pull/42"}]"#;
        let body_arg = std::env::temp_dir()
            .join("claude-run-push-comment-42-initial_push__PR_opened_.md")
            .to_string_lossy()
            .to_string();
        let runner = Arc::new(
            with_git(StubRunner::new(), "feat/x", "origin")
                .fail_once(
                    "gh",
                    &list_open_prs_args("octo/widget"),
                    1,
                    "HTTP 403: Resource not accessible by integration",
                )
                .ok("gh", &list_open_prs_args("octo/widget"), open_pr)
                .ok("gh", &["--version"], "gh version 2.0.0")
                .fail(
                    "gh",
                    &create_args(),
                    1,
                    "GraphQL: a pull request for branch \"feat/x\" into branch \"main\" already \
                     exists: octo/widget#42",
                )
                .ok(
                    "gh",
                    &[
                        "pr",
                        "comment",
                        "42",
                        "--repo",
                        "octo/widget",
                        "--body-file",
                        &body_arg,
                    ],
                    "",
                ),
        );
        let transport = Arc::new(StubTransport::new(false, Value::Null));
        let forge = GithubForge::with_transport(
            runner.clone(),
            transport,
            "https://api.githubcopilot.com/mcp/".into(),
            None,
        )
        .with_gh_read_retry_waits(NO_WAIT);
        let pr = forge
            .create_pr(
                Path::new("/tmp/wd"),
                "github.com",
                crate::action::PrStrategy::Branch,
            )
            .unwrap();
        assert_eq!(pr.number, Some(42), "the retry adopts the existing PR");
        let calls = runner.calls.lock().unwrap();
        let searches = calls.iter().filter(|c| c.starts_with("gh pr list")).count();
        assert_eq!(searches, 2, "exactly one retry: {calls:?}");
    }

    #[test]
    fn create_pr_names_both_causes_when_the_lookup_and_the_already_exists_retry_both_fail() {
        // (f) The lookup fails both times: once before the create, once on
        // the already-exists retry. The error names BOTH causes, so "could
        // not check whether a PR existed" is never reported as a bare "PR
        // creation failed".
        let runner = Arc::new(
            with_git(StubRunner::new(), "feat/x", "origin")
                .fail(
                    "gh",
                    &list_open_prs_args("octo/widget"),
                    1,
                    "HTTP 403: Resource not accessible by integration",
                )
                .ok("gh", &["--version"], "gh version 2.0.0")
                .fail(
                    "gh",
                    &create_args(),
                    1,
                    "GraphQL: a pull request for branch \"feat/x\" into branch \"main\" already \
                     exists: octo/widget#42",
                ),
        );
        let transport = Arc::new(StubTransport::new(false, Value::Null));
        let forge = GithubForge::with_transport(
            runner.clone(),
            transport,
            "https://api.githubcopilot.com/mcp/".into(),
            None,
        )
        .with_gh_read_retry_waits(NO_WAIT);
        let err = forge
            .create_pr(
                Path::new("/tmp/wd"),
                "github.com",
                crate::action::PrStrategy::Branch,
            )
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("already exists"),
            "names the create cause: {err}"
        );
        assert!(
            err.contains("Resource not accessible"),
            "names the lookup cause: {err}"
        );
    }

    #[test]
    fn create_pr_retries_the_lookup_once_when_the_mcp_tool_says_a_pr_already_exists() {
        // (e)/(mcp variant): the MCP `create_pull_request` tool surfaces
        // GitHub's REST 422 "already exists" text; the same retry-and-adopt
        // path applies as the `gh` variant above.
        let open_pr = r#"[{"number":42,"title":"feat: x","headRefOid":"abc123","headRefName":"feat/x","baseRefName":"main","author":{"login":"claude-run"},"url":"https://github.com/octo/widget/pull/42"}]"#;
        let body_arg = std::env::temp_dir()
            .join("claude-run-push-comment-42-initial_push__PR_opened_.md")
            .to_string_lossy()
            .to_string();
        let runner = Arc::new(
            with_git(StubRunner::new(), "feat/x", "origin")
                .fail_once(
                    "gh",
                    &list_open_prs_args("octo/widget"),
                    1,
                    "HTTP 403: Resource not accessible by integration",
                )
                .ok("gh", &list_open_prs_args("octo/widget"), open_pr)
                .ok(
                    "gh",
                    &[
                        "pr",
                        "comment",
                        "42",
                        "--repo",
                        "octo/widget",
                        "--body-file",
                        &body_arg,
                    ],
                    "",
                ),
        );
        let transport = Arc::new(StubTransport::failing_call(
            true,
            "A pull request already exists for octo:feat/x.",
        ));
        let forge = GithubForge::with_transport(
            runner.clone(),
            transport,
            "https://api.githubcopilot.com/mcp/".into(),
            None,
        )
        .with_gh_read_retry_waits(NO_WAIT);
        let pr = forge
            .create_pr(
                Path::new("/tmp/wd"),
                "github.com",
                crate::action::PrStrategy::Branch,
            )
            .unwrap();
        assert_eq!(pr.number, Some(42), "the retry adopts the existing PR");
    }

    #[test]
    fn create_pr_does_not_adopt_an_open_pr_for_a_different_head_branch() {
        // (g) An open PR exists, but for a different head branch: not
        // adopted, and the create path runs as if no PR had been found.
        let other_branch_pr = r#"[{"number":9,"title":"other","headRefOid":"zzz","headRefName":"some/other-branch","baseRefName":"main","author":{"login":"claude-run"},"url":"https://github.com/octo/widget/pull/9"}]"#;
        let runner = Arc::new(
            with_git(StubRunner::new(), "feat/x", "origin")
                .ok("gh", &list_open_prs_args("octo/widget"), other_branch_pr)
                .ok("gh", &["--version"], "gh version 2.0.0")
                .ok(
                    "gh",
                    &create_args(),
                    "https://github.com/octo/widget/pull/5\n",
                ),
        );
        let transport = Arc::new(StubTransport::new(false, Value::Null));
        let forge = GithubForge::with_transport(
            runner.clone(),
            transport,
            "https://api.githubcopilot.com/mcp/".into(),
            None,
        );
        let pr = forge
            .create_pr(
                Path::new("/tmp/wd"),
                "github.com",
                crate::action::PrStrategy::Branch,
            )
            .unwrap();
        assert_eq!(
            pr.number,
            Some(5),
            "PR #9 for a different branch is not adopted"
        );
        let calls = runner.calls.lock().unwrap();
        assert!(
            calls.iter().any(|c| c.starts_with("gh pr create")),
            "{calls:?}"
        );
    }

    /// The args `list_open_prs` passes to `gh pr list`.
    fn list_open_prs_args(repo: &str) -> Vec<&str> {
        vec![
            "pr",
            "list",
            "--repo",
            repo,
            "--state",
            "open",
            "--limit",
            "1000",
            "--json",
            "number,title,headRefOid,headRefName,baseRefName,author,url,isDraft",
        ]
    }

    #[test]
    fn list_open_prs_parses_gh_json_and_maps_every_field() {
        let json = r#"[{"number":52,"title":"feat: x","headRefOid":"abc123","headRefName":"feat/x","baseRefName":"main","author":{"login":"octocat"},"url":"https://github.com/octo/widget/pull/52"}]"#;
        let runner = Arc::new(StubRunner::new().ok("gh", &list_open_prs_args("octo/widget"), json));
        let forge = GithubForge::new(
            runner,
            "https://api.githubcopilot.com/mcp/".into(),
            Some("ghp_secret".into()),
        );
        let prs = forge.list_open_prs("github.com", "octo/widget").unwrap();
        assert_eq!(prs.len(), 1);
        assert_eq!(prs[0].number, 52);
        assert_eq!(prs[0].title, "feat: x");
        assert_eq!(prs[0].head_sha, "abc123");
        assert_eq!(prs[0].head_ref, "feat/x");
        assert_eq!(prs[0].base_ref, "main");
        assert_eq!(prs[0].author, "octocat");
        assert_eq!(prs[0].html_url, "https://github.com/octo/widget/pull/52");
        assert_eq!(prs[0].draft, None);
    }

    /// `isDraft` maps to `ForgePullRequest::draft`, distinct from
    /// an unreported flag.
    #[test]
    fn list_open_prs_maps_is_draft_to_draft() {
        let json = r#"[{"number":52,"headRefOid":"abc123","headRefName":"feat/x","baseRefName":"main","author":{"login":"octocat"},"url":"https://github.com/octo/widget/pull/52","isDraft":true}]"#;
        let runner = Arc::new(StubRunner::new().ok("gh", &list_open_prs_args("octo/widget"), json));
        let forge = GithubForge::new(
            runner,
            "https://api.githubcopilot.com/mcp/".into(),
            Some("ghp_secret".into()),
        );
        let prs = forge.list_open_prs("github.com", "octo/widget").unwrap();
        assert_eq!(prs[0].draft, Some(true));
    }

    #[test]
    fn pr_detail_parses_gh_json_and_lowercases_state() {
        let json = r#"{"number":7,"title":"Add feature","body":"desc","state":"MERGED","merged":true,"headRefName":"feature","baseRefName":"main","url":"https://github.com/octo/widget/pull/7"}"#;
        let runner = Arc::new(StubRunner::new().ok(
            "gh",
            &[
                "pr",
                "view",
                "7",
                "--repo",
                "octo/widget",
                "--json",
                "number,title,body,state,merged,headRefName,baseRefName,url",
            ],
            json,
        ));
        let forge = GithubForge::new(
            runner,
            "https://api.githubcopilot.com/mcp/".into(),
            Some("ghp_secret".into()),
        );
        let detail = forge.pr_detail("github.com", "octo/widget", 7).unwrap();
        assert_eq!(detail.number, 7);
        assert_eq!(detail.title, "Add feature");
        assert_eq!(detail.body, "desc");
        assert_eq!(detail.state, "merged");
        assert!(detail.merged);
        assert_eq!(detail.head_ref, "feature");
        assert_eq!(detail.base_ref, "main");
        assert_eq!(detail.html_url, "https://github.com/octo/widget/pull/7");
    }

    #[test]
    fn pr_diff_returns_the_raw_diff_text() {
        let diff = "diff --git a/f b/f\n+added\n";
        let runner = Arc::new(StubRunner::new().ok(
            "gh",
            &["pr", "diff", "7", "--repo", "octo/widget"],
            diff,
        ));
        let forge = GithubForge::new(
            runner,
            "https://api.githubcopilot.com/mcp/".into(),
            Some("ghp_secret".into()),
        );
        let out = forge.pr_diff("github.com", "octo/widget", 7).unwrap();
        assert_eq!(out, diff);
    }

    #[test]
    fn list_open_prs_passes_the_token_as_gh_token() {
        let runner = Arc::new(StubRunner::new().ok("gh", &list_open_prs_args("octo/widget"), "[]"));
        let forge = GithubForge::new(
            runner.clone(),
            "https://api.githubcopilot.com/mcp/".into(),
            Some("ghp_secret".into()),
        );
        forge.list_open_prs("github.com", "octo/widget").unwrap();
        let envs = runner.envs.lock().unwrap();
        assert_eq!(envs.len(), 1);
        let (bin, env) = &envs[0];
        assert_eq!(bin, "gh");
        assert_eq!(
            *env,
            vec![("GH_TOKEN".to_string(), "ghp_secret".to_string())]
        );
    }

    #[test]
    fn clone_url_falls_back_to_gh_auth_token_when_no_token_ref() {
        // No action token: `clone_url` resolves through `gh auth token`.
        let runner = Arc::new(StubRunner::new().ok(
            "gh",
            &["auth", "token", "--hostname", "github.com"],
            "ghp_from_login\n",
        ));
        let transport = Arc::new(StubTransport::new(true, json!({})));
        let forge = GithubForge::with_transport(
            runner.clone(),
            transport,
            "https://api.githubcopilot.com/mcp/".into(),
            None,
        );
        let url = forge.clone_url("github.com", "octo/widget").unwrap();
        assert_eq!(
            url,
            "https://x-access-token:ghp_from_login@github.com/octo/widget.git"
        );
        let calls = runner.calls.lock().unwrap();
        assert_eq!(
            calls
                .iter()
                .filter(|c| c.starts_with("gh auth token"))
                .count(),
            1
        );
    }

    #[test]
    fn list_open_prs_errors_on_nonzero_exit() {
        let runner = Arc::new(StubRunner::new().fail(
            "gh",
            &list_open_prs_args("octo/widget"),
            1,
            "HTTP 404: Not Found",
        ));
        let forge = GithubForge::new(
            runner,
            "https://api.githubcopilot.com/mcp/".into(),
            Some("ghp_secret".into()),
        );
        let err = forge
            .list_open_prs("github.com", "octo/widget")
            .unwrap_err();
        match err {
            Error::CliFailed { exit_code, .. } => assert_eq!(exit_code, 1),
            other => panic!("expected CliFailed, got {other:?}"),
        }
    }

    #[test]
    fn list_open_prs_errors_on_unparseable_json() {
        let runner =
            Arc::new(StubRunner::new().ok("gh", &list_open_prs_args("octo/widget"), "not json"));
        let forge = GithubForge::new(
            runner,
            "https://api.githubcopilot.com/mcp/".into(),
            Some("ghp_secret".into()),
        );
        let err = forge
            .list_open_prs("github.com", "octo/widget")
            .unwrap_err()
            .to_string();
        assert!(err.contains("gh pr list --json"), "got {err}");
    }

    #[test]
    fn list_open_prs_errors_when_exactly_at_the_limit() {
        let entries: Vec<String> = (0..1000)
            .map(|i| {
                format!(
                    r#"{{"number":{i},"title":"","headRefOid":"","headRefName":"","baseRefName":"","author":{{"login":""}},"url":""}}"#
                )
            })
            .collect();
        let json = format!("[{}]", entries.join(","));
        let runner =
            Arc::new(StubRunner::new().ok("gh", &list_open_prs_args("octo/widget"), &json));
        let forge = GithubForge::new(
            runner,
            "https://api.githubcopilot.com/mcp/".into(),
            Some("ghp_secret".into()),
        );
        let err = forge
            .list_open_prs("github.com", "octo/widget")
            .unwrap_err()
            .to_string();
        assert!(err.contains("truncated"), "got {err}");
    }

    #[test]
    fn clone_url_with_action_token_never_invokes_gh_auth_token() {
        // A token_ref on the action is used directly; `gh auth token` must not run.
        let runner = Arc::new(StubRunner::new());
        let transport = Arc::new(StubTransport::new(true, json!({})));
        let forge = GithubForge::with_transport(
            runner.clone(),
            transport,
            "https://api.githubcopilot.com/mcp/".into(),
            Some("ghp_action".into()),
        );
        let url = forge.clone_url("github.com", "octo/widget").unwrap();
        assert_eq!(
            url,
            "https://x-access-token:ghp_action@github.com/octo/widget.git"
        );
        let calls = runner.calls.lock().unwrap();
        assert!(
            !calls.iter().any(|c| c.starts_with("gh auth token")),
            "{calls:?}"
        );
    }

    #[test]
    fn clone_url_reports_gh_auth_token_failure_when_no_token_ref() {
        // No action token and `gh auth token` fails: the error names both misses.
        let runner = Arc::new(StubRunner::new().fail(
            "gh",
            &["auth", "token", "--hostname", "github.com"],
            1,
            "no oauth token found",
        ));
        let transport = Arc::new(StubTransport::new(true, json!({})));
        let forge = GithubForge::with_transport(
            runner,
            transport,
            "https://api.githubcopilot.com/mcp/".into(),
            None,
        );
        let err = forge
            .clone_url("github.com", "octo/widget")
            .unwrap_err()
            .to_string();
        assert!(err.contains("no github.token_ref"), "got {err}");
        assert!(err.contains("gh auth token"), "got {err}");
        assert!(err.contains("no oauth token found"), "got {err}");
    }

    /// The args `pr_status` passes to `gh pr view`.
    fn pr_view_args<'a>(repo: &'a str, number: &'a str) -> Vec<&'a str> {
        vec![
            "pr",
            "view",
            number,
            "--repo",
            repo,
            "--json",
            "state,mergeable,mergeStateStatus,headRefOid",
        ]
    }

    /// The args `pr_status` passes to `gh api .../actions/runs`.
    fn pr_runs_args(repo: &str, sha: &str) -> Vec<String> {
        vec![
            "api".to_string(),
            format!("repos/{repo}/actions/runs?head_sha={sha}"),
        ]
    }

    /// The args `pr_status` passes to `gh api .../commits/<sha>/status`.
    fn pr_commit_status_args(repo: &str, sha: &str) -> Vec<String> {
        vec![
            "api".to_string(),
            format!("repos/{repo}/commits/{sha}/status"),
        ]
    }

    /// Build a `StubRunner` answering the `pr view` call plus the two CI
    /// reads (workflow runs, combined commit status) for an open PR with
    /// head SHA `abc123`.
    fn pr_status_runner(view_json: &str, runs_json: &str, status_json: &str) -> Arc<StubRunner> {
        let runs_args = pr_runs_args("octo/widget", "abc123");
        let runs_args: Vec<&str> = runs_args.iter().map(String::as_str).collect();
        let status_args = pr_commit_status_args("octo/widget", "abc123");
        let status_args: Vec<&str> = status_args.iter().map(String::as_str).collect();
        Arc::new(
            StubRunner::new()
                .ok("gh", &pr_view_args("octo/widget", "42"), view_json)
                .ok("gh", &runs_args, runs_json)
                .ok("gh", &status_args, status_json),
        )
    }

    fn pr_status_forge(runner: Arc<StubRunner>) -> GithubForge {
        GithubForge::new(
            runner,
            "https://api.githubcopilot.com/mcp/".into(),
            Some("ghp_secret".into()),
        )
    }

    const EMPTY_RUNS: &str = r#"{"workflow_runs":[]}"#;
    const EMPTY_COMMIT_STATUS: &str = r#"{"statuses":[]}"#;

    #[test]
    fn pr_status_all_checks_green_and_clean() {
        let view = r#"{"state":"OPEN","mergeable":"MERGEABLE","mergeStateStatus":"CLEAN","headRefOid":"abc123"}"#;
        let runs = r#"{"workflow_runs":[{"workflow_id":1,"run_number":1,"created_at":"2026-01-01T00:00:00Z","status":"completed","conclusion":"success"}]}"#;
        let forge = pr_status_forge(pr_status_runner(view, runs, EMPTY_COMMIT_STATUS));
        let status = forge.pr_status("github.com", "octo/widget", 42).unwrap();
        assert_eq!(
            status,
            super::super::PrStatus {
                state: "success".to_string(),
                mergeable: Some(true),
                behind_base: Some(false),
                conflicted: None,
                head_sha: Some("abc123".to_string()),
            }
        );
    }

    #[test]
    fn pr_status_failed_check() {
        let view = r#"{"state":"OPEN","mergeable":"CONFLICTING","mergeStateStatus":"DIRTY","headRefOid":"abc123"}"#;
        let runs = r#"{"workflow_runs":[{"workflow_id":1,"run_number":1,"created_at":"2026-01-01T00:00:00Z","status":"completed","conclusion":"success"},{"workflow_id":2,"run_number":1,"created_at":"2026-01-01T00:00:00Z","status":"completed","conclusion":"failure"}]}"#;
        let forge = pr_status_forge(pr_status_runner(view, runs, EMPTY_COMMIT_STATUS));
        let status = forge.pr_status("github.com", "octo/widget", 42).unwrap();
        assert_eq!(status.state, "failure");
        assert_eq!(status.mergeable, Some(false));
        assert_eq!(status.behind_base, Some(false));
    }

    #[test]
    fn pr_status_failed_commit_status() {
        let view = r#"{"state":"OPEN","mergeable":"MERGEABLE","mergeStateStatus":"CLEAN","headRefOid":"abc123"}"#;
        let status = r#"{"statuses":[{"state":"failure"}]}"#;
        let forge = pr_status_forge(pr_status_runner(view, EMPTY_RUNS, status));
        let result = forge.pr_status("github.com", "octo/widget", 42).unwrap();
        assert_eq!(result.state, "failure");
    }

    #[test]
    fn pr_status_in_progress_check() {
        let view = r#"{"state":"OPEN","mergeable":"MERGEABLE","mergeStateStatus":"CLEAN","headRefOid":"abc123"}"#;
        let runs = r#"{"workflow_runs":[{"workflow_id":1,"run_number":1,"created_at":"2026-01-01T00:00:00Z","status":"in_progress","conclusion":null}]}"#;
        let forge = pr_status_forge(pr_status_runner(view, runs, EMPTY_COMMIT_STATUS));
        let status = forge.pr_status("github.com", "octo/widget", 42).unwrap();
        assert_eq!(status.state, "pending");
    }

    #[test]
    fn pr_status_empty_rollup_is_pending_never_success() {
        let view = r#"{"state":"OPEN","mergeable":"MERGEABLE","mergeStateStatus":"CLEAN","headRefOid":"abc123"}"#;
        let forge = pr_status_forge(pr_status_runner(view, EMPTY_RUNS, EMPTY_COMMIT_STATUS));
        let status = forge.pr_status("github.com", "octo/widget", 42).unwrap();
        assert_eq!(status.state, "pending");
    }

    #[test]
    fn pr_status_behind_base() {
        // `mergeable` stays `Some(true)` for a BEHIND PR, which is what
        // `apply_automerge_decision` expects (behind-base checked first).
        let view = r#"{"state":"OPEN","mergeable":"MERGEABLE","mergeStateStatus":"BEHIND","headRefOid":"abc123"}"#;
        let runs = r#"{"workflow_runs":[{"workflow_id":1,"run_number":1,"created_at":"2026-01-01T00:00:00Z","status":"completed","conclusion":"success"}]}"#;
        let forge = pr_status_forge(pr_status_runner(view, runs, EMPTY_COMMIT_STATUS));
        let status = forge.pr_status("github.com", "octo/widget", 42).unwrap();
        assert_eq!(status.behind_base, Some(true));
        assert_eq!(status.mergeable, Some(true));
    }

    #[test]
    fn pr_status_conflicting() {
        let view = r#"{"state":"OPEN","mergeable":"CONFLICTING","mergeStateStatus":"DIRTY","headRefOid":"abc123"}"#;
        let runs = r#"{"workflow_runs":[{"workflow_id":1,"run_number":1,"created_at":"2026-01-01T00:00:00Z","status":"completed","conclusion":"success"}]}"#;
        let forge = pr_status_forge(pr_status_runner(view, runs, EMPTY_COMMIT_STATUS));
        let status = forge.pr_status("github.com", "octo/widget", 42).unwrap();
        assert_eq!(status.mergeable, Some(false));
        assert_eq!(status.conflicted, Some(true), "DIRTY is a conflict verdict");
    }

    #[test]
    fn pr_status_non_dirty_leaves_conflicted_unknown() {
        let view = r#"{"state":"OPEN","mergeable":"MERGEABLE","mergeStateStatus":"CLEAN","headRefOid":"abc123"}"#;
        let runs = r#"{"workflow_runs":[{"workflow_id":1,"run_number":1,"created_at":"2026-01-01T00:00:00Z","status":"completed","conclusion":"success"}]}"#;
        let forge = pr_status_forge(pr_status_runner(view, runs, EMPTY_COMMIT_STATUS));
        let status = forge.pr_status("github.com", "octo/widget", 42).unwrap();
        assert_eq!(status.conflicted, None);
    }

    #[test]
    fn pr_status_unknown_mergeability() {
        let view = r#"{"state":"OPEN","mergeable":"UNKNOWN","mergeStateStatus":"UNKNOWN","headRefOid":"abc123"}"#;
        let runs = r#"{"workflow_runs":[{"workflow_id":1,"run_number":1,"created_at":"2026-01-01T00:00:00Z","status":"completed","conclusion":"success"}]}"#;
        let forge = pr_status_forge(pr_status_runner(view, runs, EMPTY_COMMIT_STATUS));
        let status = forge.pr_status("github.com", "octo/widget", 42).unwrap();
        assert_eq!(status.mergeable, None);
        assert_eq!(status.behind_base, None);
    }

    #[test]
    fn pr_status_merged() {
        // A merged PR short-circuits before the CI reads, so no runner
        // response is registered for them.
        let view = r#"{"state":"MERGED","mergeable":"UNKNOWN","mergeStateStatus":"UNKNOWN","headRefOid":"abc123"}"#;
        let runner = Arc::new(StubRunner::new().ok("gh", &pr_view_args("octo/widget", "42"), view));
        let forge = pr_status_forge(runner);
        let status = forge.pr_status("github.com", "octo/widget", 42).unwrap();
        assert_eq!(
            status,
            super::super::PrStatus {
                state: "merged".to_string(),
                mergeable: None,
                behind_base: None,
                conflicted: None,
                head_sha: None,
            }
        );
    }

    #[test]
    fn pr_status_closed() {
        // A closed PR short-circuits before the CI reads, so no runner
        // response is registered for them.
        let view = r#"{"state":"CLOSED","mergeable":"UNKNOWN","mergeStateStatus":"UNKNOWN","headRefOid":"abc123"}"#;
        let runner = Arc::new(StubRunner::new().ok("gh", &pr_view_args("octo/widget", "42"), view));
        let forge = pr_status_forge(runner);
        let status = forge.pr_status("github.com", "octo/widget", 42).unwrap();
        assert_eq!(status.state, "closed");
    }

    #[test]
    fn pr_status_unrecognised_run_conclusion_errors() {
        let view = r#"{"state":"OPEN","mergeable":"MERGEABLE","mergeStateStatus":"CLEAN","headRefOid":"abc123"}"#;
        let runs = r#"{"workflow_runs":[{"workflow_id":1,"run_number":1,"created_at":"2026-01-01T00:00:00Z","status":"completed","conclusion":"weird"}]}"#;
        let forge = pr_status_forge(pr_status_runner(view, runs, EMPTY_COMMIT_STATUS));
        let err = forge
            .pr_status("github.com", "octo/widget", 42)
            .unwrap_err()
            .to_string();
        assert!(err.contains("weird"), "got {err}");
    }

    // ---- skipped draft-time runs never pass a PR -------------

    #[test]
    fn pr_status_only_skipped_draft_time_runs_give_pending_never_success() {
        let view = r#"{"state":"OPEN","mergeable":"MERGEABLE","mergeStateStatus":"CLEAN","headRefOid":"abc123"}"#;
        let runs = r#"{"workflow_runs":[{"workflow_id":1,"run_number":1,"created_at":"2026-01-01T00:00:00Z","status":"completed","conclusion":"skipped"},{"workflow_id":2,"run_number":1,"created_at":"2026-01-01T00:00:00Z","status":"completed","conclusion":"skipped"}]}"#;
        let forge = pr_status_forge(pr_status_runner(view, runs, EMPTY_COMMIT_STATUS));
        let status = forge.pr_status("github.com", "octo/widget", 42).unwrap();
        assert_eq!(status.state, "pending");
    }

    #[test]
    fn pr_status_skipped_run_superseded_by_newer_success_gives_success() {
        let view = r#"{"state":"OPEN","mergeable":"MERGEABLE","mergeStateStatus":"CLEAN","headRefOid":"abc123"}"#;
        let runs = r#"{"workflow_runs":[{"workflow_id":1,"run_number":1,"created_at":"2026-01-01T00:00:00Z","status":"completed","conclusion":"skipped"},{"workflow_id":1,"run_number":2,"created_at":"2026-01-01T00:05:00Z","status":"completed","conclusion":"success"}]}"#;
        let forge = pr_status_forge(pr_status_runner(view, runs, EMPTY_COMMIT_STATUS));
        let status = forge.pr_status("github.com", "octo/widget", 42).unwrap();
        assert_eq!(status.state, "success");
    }

    #[test]
    fn pr_status_superseded_failure_followed_by_newer_success_gives_success() {
        let view = r#"{"state":"OPEN","mergeable":"MERGEABLE","mergeStateStatus":"CLEAN","headRefOid":"abc123"}"#;
        let runs = r#"{"workflow_runs":[{"workflow_id":1,"run_number":1,"created_at":"2026-01-01T00:00:00Z","status":"completed","conclusion":"failure"},{"workflow_id":1,"run_number":2,"created_at":"2026-01-01T00:05:00Z","status":"completed","conclusion":"success"}]}"#;
        let forge = pr_status_forge(pr_status_runner(view, runs, EMPTY_COMMIT_STATUS));
        let status = forge.pr_status("github.com", "octo/widget", 42).unwrap();
        assert_eq!(status.state, "success");
    }

    #[test]
    fn pr_status_newer_in_progress_run_over_older_skipped_gives_pending() {
        let view = r#"{"state":"OPEN","mergeable":"MERGEABLE","mergeStateStatus":"CLEAN","headRefOid":"abc123"}"#;
        let runs = r#"{"workflow_runs":[{"workflow_id":1,"run_number":1,"created_at":"2026-01-01T00:00:00Z","status":"completed","conclusion":"skipped"},{"workflow_id":1,"run_number":2,"created_at":"2026-01-01T00:05:00Z","status":"in_progress","conclusion":null}]}"#;
        let forge = pr_status_forge(pr_status_runner(view, runs, EMPTY_COMMIT_STATUS));
        let status = forge.pr_status("github.com", "octo/widget", 42).unwrap();
        assert_eq!(status.state, "pending");
    }

    #[test]
    fn pr_status_unrecognised_commit_status_state_errors() {
        let view = r#"{"state":"OPEN","mergeable":"MERGEABLE","mergeStateStatus":"CLEAN","headRefOid":"abc123"}"#;
        let status = r#"{"statuses":[{"state":"weird"}]}"#;
        let forge = pr_status_forge(pr_status_runner(view, EMPTY_RUNS, status));
        let err = forge
            .pr_status("github.com", "octo/widget", 42)
            .unwrap_err()
            .to_string();
        assert!(err.contains("weird"), "got {err}");
    }

    #[test]
    fn pr_status_failing_ci_read_surfaces_stderr_not_a_verdict() {
        let view = r#"{"state":"OPEN","mergeable":"MERGEABLE","mergeStateStatus":"CLEAN","headRefOid":"abc123"}"#;
        let runs_args = pr_runs_args("octo/widget", "abc123");
        let runs_args: Vec<&str> = runs_args.iter().map(String::as_str).collect();
        let runner = Arc::new(
            StubRunner::new()
                .ok("gh", &pr_view_args("octo/widget", "42"), view)
                .fail(
                    "gh",
                    &runs_args,
                    1,
                    "Resource not accessible by personal access token",
                ),
        );
        let forge = pr_status_forge(runner);
        let err = forge
            .pr_status("github.com", "octo/widget", 42)
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("Resource not accessible by personal access token"),
            "got {err}"
        );
    }

    #[test]
    fn pr_status_unrecognised_mergeable_errors() {
        let view = r#"{"state":"OPEN","mergeable":"WEIRD","mergeStateStatus":"CLEAN","headRefOid":"abc123"}"#;
        let runner = Arc::new(StubRunner::new().ok("gh", &pr_view_args("octo/widget", "42"), view));
        let forge = pr_status_forge(runner);
        let err = forge
            .pr_status("github.com", "octo/widget", 42)
            .unwrap_err()
            .to_string();
        assert!(err.contains("WEIRD"), "got {err}");
        assert!(err.contains("mergeable"), "got {err}");
    }

    #[test]
    fn pr_status_unrecognised_merge_state_status_errors() {
        let view = r#"{"state":"OPEN","mergeable":"MERGEABLE","mergeStateStatus":"WEIRD","headRefOid":"abc123"}"#;
        let runner = Arc::new(StubRunner::new().ok("gh", &pr_view_args("octo/widget", "42"), view));
        let forge = pr_status_forge(runner);
        let err = forge
            .pr_status("github.com", "octo/widget", 42)
            .unwrap_err()
            .to_string();
        assert!(err.contains("WEIRD"), "got {err}");
        assert!(err.contains("mergeStateStatus"), "got {err}");
    }

    #[test]
    fn pr_status_omits_gh_token_when_forge_has_none() {
        let view = r#"{"state":"OPEN","mergeable":"MERGEABLE","mergeStateStatus":"CLEAN","headRefOid":"abc123"}"#;
        let runner = pr_status_runner(view, EMPTY_RUNS, EMPTY_COMMIT_STATUS);
        let forge = GithubForge::new(
            runner.clone(),
            "https://api.githubcopilot.com/mcp/".into(),
            None,
        );
        forge.pr_status("github.com", "octo/widget", 42).unwrap();
        let envs = runner.envs.lock().unwrap();
        assert_eq!(envs.len(), 3);
        assert!(envs.iter().all(|e| e.1.is_empty()), "{:?}", envs);
    }

    #[test]
    fn merge_pr_invokes_gh_merge_with_merge_and_delete_branch() {
        let runner = Arc::new(StubRunner::new().ok(
            "gh",
            &[
                "pr",
                "merge",
                "42",
                "--repo",
                "octo/widget",
                "--merge",
                "--delete-branch",
            ],
            "",
        ));
        let forge = pr_status_forge(runner.clone());
        forge.merge_pr("github.com", "octo/widget", 42).unwrap();
        let envs = runner.envs.lock().unwrap();
        assert_eq!(envs.len(), 1);
        assert_eq!(
            envs[0].1,
            vec![("GH_TOKEN".to_string(), "ghp_secret".to_string())]
        );
    }

    #[test]
    fn merge_pr_omits_gh_token_when_forge_has_none_and_propagates_cli_failure() {
        let runner = Arc::new(StubRunner::new().fail(
            "gh",
            &[
                "pr",
                "merge",
                "42",
                "--repo",
                "octo/widget",
                "--merge",
                "--delete-branch",
            ],
            1,
            "pull request is not mergeable",
        ));
        let forge = GithubForge::new(
            runner.clone(),
            "https://api.githubcopilot.com/mcp/".into(),
            None,
        );
        let err = forge
            .merge_pr("github.com", "octo/widget", 42)
            .unwrap_err()
            .to_string();
        assert!(err.contains("pull request is not mergeable"), "got {err}");
        let envs = runner.envs.lock().unwrap();
        assert!(envs[0].1.is_empty(), "{:?}", envs[0]);
    }

    #[test]
    fn update_pr_branch_invokes_gh_update_branch_without_rebase() {
        let runner = Arc::new(StubRunner::new().ok(
            "gh",
            &["pr", "update-branch", "42", "--repo", "octo/widget"],
            "",
        ));
        let forge = pr_status_forge(runner.clone());
        forge
            .update_pr_branch("github.com", "octo/widget", 42)
            .unwrap();
        let calls = runner.calls.lock().unwrap();
        assert!(
            calls
                .iter()
                .any(|c| c == "gh pr update-branch 42 --repo octo/widget"),
            "{calls:?}"
        );
        assert!(!calls.iter().any(|c| c.contains("--rebase")), "{calls:?}");
    }

    #[test]
    fn update_pr_branch_conflict_failure_names_conflict() {
        let runner = Arc::new(StubRunner::new().fail(
            "gh",
            &["pr", "update-branch", "42", "--repo", "octo/widget"],
            1,
            "failed to update pull request branch: merge conflict between base and head",
        ));
        let forge = pr_status_forge(runner);
        let err = forge
            .update_pr_branch("github.com", "octo/widget", 42)
            .unwrap_err()
            .to_string();
        assert!(err.to_lowercase().contains("conflict"), "got {err}");
    }

    // ---- gh read-retry parity ----------------------------------

    #[test]
    fn identity_retries_once_and_succeeds_on_second_attempt() {
        let args = ["api", "user", "--jq", ".login"];
        let runner = Arc::new(
            StubRunner::new()
                .fail_once("gh", &args, 1, "connect timeout")
                .ok("gh", &args, "octocat\n"),
        );
        let forge = GithubForge::new(
            runner.clone(),
            "https://api.githubcopilot.com/mcp/".into(),
            Some("ghp_secret".into()),
        )
        .with_gh_read_retry_waits(NO_WAIT);
        let login = forge.identity("github.com").unwrap();
        assert_eq!(login, "octocat");
        assert_eq!(runner.calls.lock().unwrap().len(), 2);
    }

    #[test]
    fn identity_fails_all_four_attempts_and_returns_the_last_error() {
        let args = ["api", "user", "--jq", ".login"];
        let runner = Arc::new(StubRunner::new().fail("gh", &args, 7, "HTTP 401: Bad credentials"));
        let forge = GithubForge::new(
            runner.clone(),
            "https://api.githubcopilot.com/mcp/".into(),
            Some("ghp_secret".into()),
        )
        .with_gh_read_retry_waits(NO_WAIT);
        let err = forge.identity("github.com").unwrap_err();
        match err {
            Error::CliFailed {
                exit_code, stderr, ..
            } => {
                assert_eq!(exit_code, 7);
                assert!(stderr.contains("Bad credentials"), "got {stderr}");
            }
            other => panic!("expected CliFailed, got {other:?}"),
        }
        assert_eq!(runner.calls.lock().unwrap().len(), 4);
    }

    #[test]
    fn identity_spawn_error_is_not_retried() {
        let runner = Arc::new(StubRunner::new().missing("gh"));
        let forge = GithubForge::new(
            runner.clone(),
            "https://api.githubcopilot.com/mcp/".into(),
            Some("ghp_secret".into()),
        )
        .with_gh_read_retry_waits(NO_WAIT);
        let err = forge.identity("github.com").unwrap_err();
        assert!(matches!(err, Error::CliNotFound { .. }));
        assert_eq!(runner.calls.lock().unwrap().len(), 1);
    }

    #[test]
    fn repo_access_view_probe_retries_once_and_succeeds() {
        let runner = Arc::new(
            StubRunner::new()
                .fail_once("gh", &view_args("octo/widget"), 1, "connect timeout")
                .ok(
                    "gh",
                    &view_args("octo/widget"),
                    r#"{"nameWithOwner":"octo/widget"}"#,
                )
                .ok("gh", &pr_list_args("octo/widget"), "[]"),
        );
        let forge = GithubForge::new(
            runner.clone(),
            "https://api.githubcopilot.com/mcp/".into(),
            Some("ghp_secret".into()),
        )
        .with_gh_read_retry_waits(NO_WAIT);
        forge.repo_access("github.com", "octo/widget").unwrap();
        assert_eq!(runner.calls.lock().unwrap().len(), 3);
    }

    #[test]
    fn repo_access_pr_list_probe_retries_once_and_succeeds() {
        let runner = Arc::new(
            StubRunner::new()
                .ok(
                    "gh",
                    &view_args("octo/widget"),
                    r#"{"nameWithOwner":"octo/widget"}"#,
                )
                .fail_once("gh", &pr_list_args("octo/widget"), 1, "connect timeout")
                .ok("gh", &pr_list_args("octo/widget"), "[]"),
        );
        let forge = GithubForge::new(
            runner.clone(),
            "https://api.githubcopilot.com/mcp/".into(),
            Some("ghp_secret".into()),
        )
        .with_gh_read_retry_waits(NO_WAIT);
        forge.repo_access("github.com", "octo/widget").unwrap();
        assert_eq!(runner.calls.lock().unwrap().len(), 3);
    }

    #[test]
    fn list_open_prs_retries_once_and_succeeds_on_second_attempt() {
        let args = list_open_prs_args("octo/widget");
        let runner = Arc::new(
            StubRunner::new()
                .fail_once("gh", &args, 1, "connect timeout")
                .ok("gh", &args, "[]"),
        );
        let forge = GithubForge::new(
            runner.clone(),
            "https://api.githubcopilot.com/mcp/".into(),
            Some("ghp_secret".into()),
        )
        .with_gh_read_retry_waits(NO_WAIT);
        let prs = forge.list_open_prs("github.com", "octo/widget").unwrap();
        assert!(prs.is_empty());
        assert_eq!(runner.calls.lock().unwrap().len(), 2);
    }

    #[test]
    fn repo_permission_retries_once_and_succeeds_on_second_attempt() {
        let args = [
            "api",
            "repos/octo/widget/collaborators/octocat/permission",
            "--jq",
            ".permission",
        ];
        let runner = Arc::new(
            StubRunner::new()
                .fail_once("gh", &args, 1, "connect timeout")
                .ok("gh", &args, "write\n"),
        );
        let forge = GithubForge::new(
            runner.clone(),
            "https://api.githubcopilot.com/mcp/".into(),
            Some("ghp_secret".into()),
        )
        .with_gh_read_retry_waits(NO_WAIT);
        let perm = forge
            .repo_permission("github.com", "octo/widget", "octocat")
            .unwrap();
        assert_eq!(perm, "write");
        assert_eq!(runner.calls.lock().unwrap().len(), 2);
    }

    #[test]
    fn pr_status_retries_once_and_succeeds_on_second_attempt() {
        // CLOSED short-circuits before the CI reads, so the retry on the `pr
        // view` read is exercised without needing to stub them too.
        let json = r#"{"state":"CLOSED","mergeable":"UNKNOWN","mergeStateStatus":"UNKNOWN","headRefOid":"abc123"}"#;
        let runner = Arc::new(
            StubRunner::new()
                .fail_once(
                    "gh",
                    &pr_view_args("octo/widget", "42"),
                    1,
                    "connect timeout",
                )
                .ok("gh", &pr_view_args("octo/widget", "42"), json),
        );
        let forge = pr_status_forge(runner.clone()).with_gh_read_retry_waits(NO_WAIT);
        forge.pr_status("github.com", "octo/widget", 42).unwrap();
        assert_eq!(runner.calls.lock().unwrap().len(), 2);
    }

    #[test]
    fn refresh_pr_text_read_retries_once_and_succeeds_on_second_attempt() {
        let view_args = [
            "pr",
            "view",
            "42",
            "--repo",
            "octo/widget",
            "--json",
            "isDraft",
        ];
        let runner = Arc::new(
            StubRunner::new()
                .fail_once("gh", &view_args, 1, "connect timeout")
                .ok("gh", &view_args, r#"{"isDraft":false}"#),
        );
        let forge = GithubForge::new(
            runner.clone(),
            "https://api.githubcopilot.com/mcp/".into(),
            Some("ghp_secret".into()),
        )
        .with_gh_read_retry_waits(NO_WAIT);
        forge
            .refresh_pr_text(Path::new("/tmp/wd"), "github.com", "octo/widget", 42)
            .unwrap();
        // Not a real draft: the write (`gh pr edit`) never runs.
        assert_eq!(runner.calls.lock().unwrap().len(), 2);
    }

    /// No `gh` write is retried: a write that fails runs exactly
    /// once, unlike the reads above.
    #[test]
    fn gh_writes_run_exactly_once_on_failure() {
        let runner = Arc::new(
            StubRunner::new()
                .fail(
                    "gh",
                    &["pr", "ready", "42", "--repo", "octo/widget"],
                    1,
                    "boom",
                )
                .fail(
                    "gh",
                    &[
                        "pr",
                        "merge",
                        "42",
                        "--repo",
                        "octo/widget",
                        "--merge",
                        "--delete-branch",
                    ],
                    1,
                    "boom",
                )
                .fail(
                    "gh",
                    &["pr", "update-branch", "42", "--repo", "octo/widget"],
                    1,
                    "boom",
                )
                .fail(
                    "gh",
                    &[
                        "pr",
                        "comment",
                        "42",
                        "--repo",
                        "octo/widget",
                        "--body-file",
                        "/tmp/b.md",
                    ],
                    1,
                    "boom",
                ),
        );
        let forge = GithubForge::new(
            runner.clone(),
            "https://api.githubcopilot.com/mcp/".into(),
            None,
        )
        .with_gh_read_retry_waits(NO_WAIT);

        assert!(forge
            .mark_pr_ready("github.com", "octo/widget", 42)
            .is_err());
        assert!(forge.merge_pr("github.com", "octo/widget", 42).is_err());
        assert!(forge
            .update_pr_branch("github.com", "octo/widget", 42)
            .is_err());
        assert!(forge
            .pr_comment("github.com", "octo/widget", 42, Path::new("/tmp/b.md"))
            .is_err());

        // Mark_pr_ready reads the prior draft state
        // before the write; the isDraft read here is unstubbed and fails, so
        // mark_pr_ready errors there and never reaches the `gh pr ready`
        // write. One read call for mark_pr_ready plus the three other
        // writes.
        assert_eq!(runner.calls.lock().unwrap().len(), 4);
    }

    // ---- mark_pr_ready's return value and pre-read error -----

    #[test]
    fn mark_pr_ready_returns_true_when_the_pr_was_a_draft() {
        let view_args = [
            "pr",
            "view",
            "42",
            "--repo",
            "octo/widget",
            "--json",
            "isDraft",
        ];
        let ready_args = ["pr", "ready", "42", "--repo", "octo/widget"];
        let runner = Arc::new(
            StubRunner::new()
                .ok("gh", &view_args, r#"{"isDraft":true}"#)
                .ok("gh", &ready_args, ""),
        );
        let forge = pr_status_forge(runner);
        let was_draft = forge
            .mark_pr_ready("github.com", "octo/widget", 42)
            .unwrap();
        assert!(was_draft);
    }

    #[test]
    fn mark_pr_ready_returns_false_when_the_pr_was_already_ready() {
        let view_args = [
            "pr",
            "view",
            "42",
            "--repo",
            "octo/widget",
            "--json",
            "isDraft",
        ];
        let ready_args = ["pr", "ready", "42", "--repo", "octo/widget"];
        let runner = Arc::new(
            StubRunner::new()
                .ok("gh", &view_args, r#"{"isDraft":false}"#)
                .ok("gh", &ready_args, ""),
        );
        let forge = pr_status_forge(runner);
        let was_draft = forge
            .mark_pr_ready("github.com", "octo/widget", 42)
            .unwrap();
        assert!(!was_draft);
    }

    #[test]
    fn mark_pr_ready_fails_the_isdraft_preread_without_calling_gh_pr_ready() {
        let view_args = [
            "pr",
            "view",
            "42",
            "--repo",
            "octo/widget",
            "--json",
            "isDraft",
        ];
        let runner = Arc::new(StubRunner::new().fail("gh", &view_args, 1, "connect timeout"));
        let forge = pr_status_forge(runner.clone()).with_gh_read_retry_waits(NO_WAIT);
        let err = forge
            .mark_pr_ready("github.com", "octo/widget", 42)
            .unwrap_err()
            .to_string();
        assert!(err.contains("connect timeout"), "got {err}");
        let ready_calls = runner
            .calls
            .lock()
            .unwrap()
            .iter()
            .filter(|c| c.starts_with("gh pr ready"))
            .count();
        assert_eq!(
            ready_calls, 0,
            "gh pr ready must not run after a failed pre-read"
        );
    }

    #[test]
    fn mark_pr_ready_fails_an_unparseable_isdraft_preread_without_calling_gh_pr_ready() {
        let view_args = [
            "pr",
            "view",
            "42",
            "--repo",
            "octo/widget",
            "--json",
            "isDraft",
        ];
        let runner = Arc::new(StubRunner::new().ok("gh", &view_args, "not json"));
        let forge = pr_status_forge(runner.clone());
        let err = forge
            .mark_pr_ready("github.com", "octo/widget", 42)
            .unwrap_err()
            .to_string();
        assert!(err.contains("could not read"), "got {err}");
        let ready_calls = runner
            .calls
            .lock()
            .unwrap()
            .iter()
            .filter(|c| c.starts_with("gh pr ready"))
            .count();
        assert_eq!(
            ready_calls, 0,
            "gh pr ready must not run after a failed pre-read"
        );
    }

    /// `gh pr create` is a write: a failed open runs exactly
    /// once, never retried, since retrying risks a duplicate PR.
    #[test]
    fn open_via_gh_runs_exactly_once_on_failure() {
        let runner = Arc::new(StubRunner::new().fail(
            "gh",
            &[
                "pr",
                "create",
                "--head",
                "feat/x",
                "--base",
                "main",
                "--title",
                "feat: x",
                "--body",
                "body text",
            ],
            1,
            "boom",
        ));
        let forge = GithubForge::new(
            runner.clone(),
            "https://api.githubcopilot.com/mcp/".into(),
            None,
        );
        assert!(forge
            .open_via_gh(
                Path::new("/tmp/wd"),
                "feat/x",
                "main",
                "feat: x",
                "body text",
                false,
            )
            .is_err());
        let gh_calls = runner
            .calls
            .lock()
            .unwrap()
            .iter()
            .filter(|c| c.starts_with("gh pr create"))
            .count();
        assert_eq!(gh_calls, 1);
    }

    /// The `gh pr edit` half of `refresh_pr_text` is a write: a
    /// failed edit runs exactly once, never retried.
    #[test]
    fn refresh_pr_text_edit_runs_exactly_once_on_failure() {
        let runner = Arc::new(
            StubRunner::new()
                .ok(
                    "gh",
                    &[
                        "pr",
                        "view",
                        "7",
                        "--repo",
                        "octo/widget",
                        "--json",
                        "isDraft",
                    ],
                    r#"{"isDraft":true}"#,
                )
                .ok("git", &["rev-parse", "--abbrev-ref", "HEAD"], "feat/x")
                .ok(
                    "git",
                    &["log", "-1", "--pretty=format:%s"],
                    "feat: the real thing",
                )
                .ok(
                    "git",
                    &["log", "-1", "--pretty=format:%b"],
                    "Finished.\n\n#MX-16",
                )
                .fail_prefix(
                    &format!(
                        "gh pr edit 7 --repo octo/widget --title feat: the real thing --body-file {}",
                        std::env::temp_dir()
                            .join("claude-run-pr-refresh-7-")
                            .display()
                    ),
                    1,
                    "boom",
                ),
        );
        let forge = GithubForge::with_transport(
            runner.clone(),
            Arc::new(StubTransport::new(false, json!({}))),
            "https://api.githubcopilot.com/mcp/".into(),
            None,
        );
        assert!(forge
            .refresh_pr_text(Path::new("/tmp/wd"), "github.com", "octo/widget", 7)
            .is_err());
        let edit_calls = runner
            .calls
            .lock()
            .unwrap()
            .iter()
            .filter(|c| c.starts_with("gh pr edit"))
            .count();
        assert_eq!(edit_calls, 1);
    }

    // ---- GhForgeReads read-retry parity ------------------------

    #[test]
    fn gh_forge_reads_api_get_retries_once_and_succeeds_on_second_attempt() {
        let args = [
            "api",
            "--hostname",
            "github.com",
            "repos/octo/cat/actions/runs?per_page=100&page=1",
        ];
        let runner = Arc::new(
            StubRunner::new()
                .fail_once("gh", &args, 1, "connect timeout")
                .ok(
                    "gh",
                    &args,
                    r#"{"workflow_runs":[{"id":999,"run_number":42,"path":".github/workflows/ci.yml","head_branch":"main","status":"completed","conclusion":"failure","html_url":"https://github.com/octo/cat/actions/runs/999"}]}"#,
                )
                .ok(
                    "gh",
                    &[
                        "api",
                        "--hostname",
                        "github.com",
                        "repos/octo/cat/actions/runs/999/jobs?per_page=100",
                    ],
                    r#"{"jobs":[]}"#,
                ),
        );
        let logs =
            crate::provider::GhForgeReads::new(runner.clone()).with_gh_read_retry_waits(NO_WAIT);
        let out = logs.run_logs("github.com", "octo/cat", 42, Some("tok"));
        match out {
            crate::forge_log::RunLogsOutcome::Fetched(jobs) => assert!(jobs.is_empty()),
            other => panic!("expected Fetched, got {other:?}"),
        }
        assert_eq!(runner.calls.lock().unwrap().len(), 3);
    }

    #[test]
    fn gh_forge_reads_spawn_error_is_not_retried() {
        let runner = Arc::new(StubRunner::new().missing("gh"));
        let logs =
            crate::provider::GhForgeReads::new(runner.clone()).with_gh_read_retry_waits(NO_WAIT);
        let out = logs.run_logs("github.com", "octo/cat", 42, Some("tok"));
        match out {
            crate::forge_log::RunLogsOutcome::Failed(msg) => {
                assert!(msg.contains("octo/cat"), "got {msg}");
            }
            other => panic!("expected Failed, got {other:?}"),
        }
        assert_eq!(runner.calls.lock().unwrap().len(), 1);
    }
}
