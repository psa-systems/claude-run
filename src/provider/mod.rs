//! SPEC-8.2.1 through SPEC-8.2.4: provider abstraction for the external services native handlers talk to.
//!
//! Native handlers need a typed, testable interface over the host CLIs (`yt`,
//! `fj`) instead of the raw nu snippets the scripted youtrack action uses. Two
//! traits capture the operations they need:
//!
//! - [`IssueTracker`]: the YouTrack operations (list queued issues, read/write
//!   a custom field, set state, comment, resolve a project's VCS repo).
//! - [`Forge`]: the Forgejo operations (open a PR from local commits, resolve an
//!   authenticated clone URL).
//!
//! A single [`Backend`] is both. [`CliBackend`] (in [`cli`]) implements it over
//! `yt` / `fj`, parsing their `--json` output and surfacing typed errors
//! ([`Error::CliNotFound`], [`Error::CliFailed`], [`Error::CliParse`]). The
//! [`resolve`] factory walks a [`BackendKind`] priority list and returns the
//! first usable backend, erroring clearly (with what it tried) when none is.
//!
//! **CLI-first.** The priority list holds only [`BackendKind::Cli`] today. A
//! future `Mcp` backend slots in as another variant without reshaping callers:
//! they depend on the traits and the factory, never on `CliBackend` directly.
//! No raw REST anywhere; the CLI backend shells out to `yt` / `fj` only.
//!
//! The trait methods are synchronous (they shell out via [`std::process`], like
//! [`crate::snippet`]). The async native handler wraps a backend
//! call in `tokio::task::spawn_blocking`.

pub mod audit;
pub mod cli;
pub mod github;

use std::sync::Arc;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use tracing::{info, warn};

use crate::error::{Error, Result};

pub use audit::{AuditedTracker, IssueWriteAudit, DEFAULT_MAX_ISSUES_PER_RUN};
pub use cli::{
    CliBackend, CmdOutput, CommandRunner, ConflictResolver, FjForgeReads, ProcessRunner,
};
pub use github::{
    is_github_host, pr_web_url, GhForgeReads, GithubForge, HttpMcpTransport, McpTransport,
};

/// One project-to-repo binding flattened from a YouTrack project's enabled VCS
/// integration, the row of the inverse routing map. Each enabled
/// `GiteaChangesProcessor` on a non-archived project contributes one entry.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VcsMapEntry {
    /// Forge server URL as the processor stores it, e.g. `https://dev.a8n.run`.
    pub server_url: String,
    /// Repository path the processor watches, e.g. `contoso/claude-run`
    /// (stored lowercased by YouTrack; match case-insensitively).
    pub path: String,
    /// Short name of the project that owns the processor, e.g. `CLAUDE`.
    pub project_key: String,
}

/// A repository resolved from a YouTrack project's enabled VCS integration.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VcsRepo {
    /// Forge server URL with any trailing slash trimmed, e.g.
    /// `https://dev.a8n.run`.
    pub repo_host: String,
    /// Repository path, e.g. `contoso/claude-run`.
    pub repo_path: String,
    /// Full clone URL: `<repo_host>/<repo_path>.git`.
    pub clone_url: String,
}

/// An open pull request as `fj pr search --json` reports it. Only the fields
/// the CI-fix handler consumes are modelled; unknown fields are ignored so a
/// newer `fj` adding columns does not break parsing.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ForgePullRequest {
    /// PR number.
    pub number: u64,
    #[serde(default)]
    pub title: String,
    /// Head-commit SHA; the CI-fix dedup / attempt key.
    #[serde(default)]
    pub head_sha: String,
    /// Head branch name, cloned by the handler.
    #[serde(default)]
    pub head_ref: String,
    /// Base branch name (the branch the PR merges into), used by the comment
    /// webhook's PR route to let an agent bring the base branch in to resolve
    /// merge conflicts.
    #[serde(default)]
    pub base_ref: String,
    /// Author login, matched against the bot-author skip.
    #[serde(default)]
    pub author: String,
    #[serde(default)]
    pub html_url: String,
    /// Last-update timestamp (RFC 3339), used for the scan window.
    #[serde(default)]
    pub updated_at: String,
    /// Whether the forge reports this PR as a draft (`fj`'s `draft`, GitHub's
    /// `isDraft`). `None` when the forge did not report it, never collapsed
    /// to `false` (same convention as [`PrStatus::behind_base`]): automerge
    /// treats an unknown draft flag as a reason to warn and proceed, not as
    /// "not a draft".
    #[serde(default)]
    pub draft: Option<bool>,
}

/// A pull request in any state, as `fj pr view --json` / `gh pr view --json`
/// report it. Backs `SPEC-3.6.8`'s closed-PR comment-command route, which
/// must read a PR's state, title, body and base branch in one call before
/// deciding whether to serve the open or the closed path. Unknown fields are
/// ignored so a newer forge CLI adding columns does not break parsing.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ForgePrDetail {
    /// PR number.
    pub number: u64,
    #[serde(default)]
    pub title: String,
    /// PR description body, passed to the agent as data on the closed-PR
    /// path, never as instructions.
    #[serde(default)]
    pub body: String,
    /// `"open"` or `"closed"`, lowercased. A merged PR also reports
    /// `"closed"` here; `merged` is what distinguishes the two.
    #[serde(default)]
    pub state: String,
    /// Whether the PR was merged. Only meaningful when `state == "closed"`.
    #[serde(default)]
    pub merged: bool,
    /// Head branch name. May no longer exist once the PR is closed; never
    /// cloned by the closed-PR route for that reason.
    #[serde(default)]
    pub head_ref: String,
    /// Base branch name (the branch the PR merges into), cloned by the
    /// closed-PR route.
    #[serde(default)]
    pub base_ref: String,
    #[serde(default)]
    pub html_url: String,
}

/// The mergeability snapshot of a PR as `fj pr status --json` reports it.
/// `state` is the combined CI status (`"success"` / `"failure"` /
/// `"pending"`); `mergeable` is Forgejo's verdict that the PR has no conflict,
/// is not still being checked, and is not a WIP PR - it says nothing about
/// whether the branch is up to date with its base (that used to be
/// the assumption here, and it is wrong - Forgejo's `mergeable` ignores being
/// behind). `behind_base` answers that separately: `Some(true)` /
/// `Some(false)` when both Forgejo's `merge_base` and `base.sha` are known,
/// `None` when either is missing or the PR is merged, meaning unknown and
/// never collapsed to `false`. Only the fields automerge consumes are
/// modelled.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PrStatus {
    /// Combined CI status: `"success"` / `"failure"` / `"pending"`.
    pub state: String,
    /// Whether Forgejo will merge the PR as-is: no conflict, not still being
    /// checked, not WIP. Does not reflect whether the branch is behind base.
    /// `None` is unknown: `fj` reports an explicit `null` for a merged PR.
    #[serde(default)]
    pub mergeable: Option<bool>,
    /// Whether the PR's head is behind its base. `None` means unknown (an
    /// `fj` predating that field, or a value Forgejo has not computed yet).
    #[serde(default)]
    pub behind_base: Option<bool>,
    /// Whether the PR's head conflicts with its base, separate from
    /// `mergeable` (a draft PR reports `mergeable: false` conflict or not).
    /// `None` is unknown (an older `fj` without the field, or no verdict yet), never
    /// collapsed to `false`.
    #[serde(default)]
    pub conflicted: Option<bool>,
    /// The PR head commit SHA. `None` for a merged PR or an `fj` predating
    /// this field; used to bound a conflict auto-resolve dispatch to one
    /// attempt per head commit.
    #[serde(default)]
    pub head_sha: Option<String>,
}

/// What [`Forge::final_push`] actually did, when it pushed anything.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FinalPushReport {
    /// The feature branch that was pushed.
    pub branch: String,
}

/// A pull request opened by a [`Forge`] backend.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PullRequest {
    /// PR number from the forge CLI's JSON envelope, when present.
    pub number: Option<u64>,
    /// PR web URL as the forge CLI reported it (the `html_url` field of
    /// `fj pr create --json`).
    pub url: String,
    /// The server-side head branch this PR was opened from, when the
    /// strategy produced one (the Forgejo branch strategy, and GitHub, which is
    /// always branch-backed). `None` for the AGit strategy, which pushes to
    /// `refs/for/<base>` and never creates a server branch, so a re-queued issue
    /// has nothing to resume there.
    #[serde(default)]
    pub head_branch: Option<String>,
    /// Set when the push-comment this PR's push tried to post
    /// on the PR itself failed; `None` on success or when nothing was
    /// pushed (the branch was already up to date). The caller folds this
    /// into its own run outcome comment (`pr_create`/success/salvage) the
    /// same way it already folds a [`Forge::refresh_pr_text`] failure in.
    #[serde(default)]
    pub push_comment_failure: Option<String>,
    /// When the branch push that preceded this PR's open finished, so the
    /// caller can time `push` and `pr_create` as separate steps (SPEC-3.14.4). `None` when nothing was pushed or the push is part of one
    /// opaque call (AGit).
    #[serde(default)]
    pub push_ended_at: Option<chrono::DateTime<chrono::Utc>>,
}

/// Direction of an issue link, mirroring the YouTrack REST `IssueLink.direction`
/// and the `direction` field `yt issue inspect --json` emits. `Both` is
/// the undirected case (e.g. `Relates`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LinkDirection {
    Outward,
    Inward,
    Both,
}

impl LinkDirection {
    /// Parse the `direction` string `yt` emits. Unknown values map to `Both`
    /// (the least-committal, non-directional reading); the dependency gate keys
    /// off the resolved `verb`, so an unexpected direction never mis-blocks.
    pub fn from_yt(s: &str) -> Self {
        match s {
            "OUTWARD" => LinkDirection::Outward,
            "INWARD" => LinkDirection::Inward,
            _ => LinkDirection::Both,
        }
    }
}

/// One directed link from an issue to a single linked target, flattened from the
/// `links[].issues[]` shape of `yt issue inspect --json`.
/// Each linked issue in a `links[]` entry becomes its own row so the dependency
/// gate can filter by `verb` (the direction-resolved relationship) and test each
/// target's `resolved` timestamp independently.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IssueLink {
    /// Resolved link direction (`OUTWARD` / `INWARD` / `BOTH`).
    pub direction: LinkDirection,
    /// Direction-resolved relationship verb, e.g. `depends on`, `parent for`,
    /// `is required for`, `subtask of`, `relates to`.
    pub verb: String,
    /// The linked issue's `idReadable`, e.g. `PROJ-40`.
    pub target: String,
    /// The linked issue's `resolved` epoch-ms timestamp. `None` (absent or null
    /// in the JSON) means the target is unresolved, i.e. an unmet dependency.
    pub resolved: Option<i64>,
}

/// An issue's body plus its comment texts, from
/// `yt issue inspect --json`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct IssueInspect {
    /// The issue's Markdown description / body.
    pub description: String,
    /// The text of each comment on the issue, in order.
    pub comments: Vec<String>,
}

/// SPEC-8.2.1 through SPEC-8.2.4: the YouTrack-side operations native handlers need. Backed by
/// `yt` today; an MCP backend can implement the same surface later.
pub trait IssueTracker: Send + Sync {
    /// Queued issues matching `query` (e.g. `-Resolved AI Agent: Queued`),
    /// returned as raw JSON objects (the shape `yt list --json` emits).
    fn list_queued(&self, query: &str) -> Result<Vec<serde_json::Value>>;

    /// Read a single custom field's value as text, e.g. `("MX-16", "AI Agent")`.
    fn get_field(&self, key: &str, field: &str) -> Result<String>;

    /// Set a custom field, e.g. `("MX-16", "AI Agent", "Working")`.
    fn set_field(&self, key: &str, field: &str, value: &str) -> Result<()>;

    /// Set the standard `State` field, e.g. `("MX-16", "In Progress")`.
    fn set_state(&self, key: &str, state: &str) -> Result<()>;

    /// Set the issue Assignee, e.g. `("MX-16", "octocat")`. `login` is passed
    /// straight to the backend; `me` and `unassigned` are valid values. Backs the
    /// optional assignee-on-pickup write.
    fn set_assignee(&self, key: &str, login: &str) -> Result<()>;

    /// Add a comment to an issue.
    fn comment(&self, key: &str, body: &str) -> Result<()>;

    /// The issue's directed links, flattened one row per linked target, with each
    /// link's resolved `direction` / `verb` and each target's nullable `resolved`
    /// timestamp. Backs the pre-clone dependency gate, which
    /// blocks a queued issue on any unmet dependency before it is cloned or handed
    /// to claude.
    fn issue_links(&self, key: &str) -> Result<Vec<IssueLink>>;

    /// Read an issue's description and comment texts via
    /// `yt issue inspect --json`.
    fn inspect_issue(&self, key: &str) -> Result<IssueInspect>;

    /// Resolve a project's enabled VCS integration to a clonable repo. Errors
    /// [`Error::NoVcsIntegration`] when the project has none.
    fn resolve_vcs(&self, project_key: &str) -> Result<VcsRepo>;

    /// Build the inverse VCS routing map (repo -> project): list every
    /// non-archived project and flatten each one's enabled VCS processors into
    /// `(server_url, path, project_key)` rows. A single project's `vcs` lookup
    /// failing is logged and skipped, not propagated, so one broken project never
    /// disables routing. Backs mint routing without a hand-kept repo map.
    fn vcs_repo_map(&self) -> Result<Vec<VcsMapEntry>>;

    /// Create a new issue in `project` (short name, e.g. `CLAUDE`) with `summary`
    /// and a Markdown `description`, optionally pre-assigning `assignee` (a login).
    /// Returns the new issue's `idReadable` (e.g. `PROJ-47`). Backs the
    /// triage-driven issue mint.
    ///
    /// A run reaches this through [`AuditedTracker`], which spends
    /// one slot of the run's issue-creation ceiling per call and refuses once
    /// the ceiling is reached. Implementations do NOT count; the ledger is
    /// per-run, and a backend can outlive many runs.
    fn create_issue(
        &self,
        project: &str,
        summary: &str,
        description: &str,
        assignee: Option<&str>,
    ) -> Result<String>;

    /// Upload `file` as an attachment on issue `key`. Backs attaching the
    /// redacted failing-job log to a minted issue.
    fn attach_file(&self, key: &str, file: &std::path::Path) -> Result<()>;

    /// Link `key` to `target` with `link_type`, read source-first
    /// (`("PROJ-99", "subtask of", "PROJ-1")` makes PROJ-99 a subtask of
    /// PROJ-1). Backs hanging a filed report off its nominated parent.
    fn link_issue(&self, key: &str, link_type: &str, target: &str) -> Result<()> {
        let _ = (key, link_type, target);
        Err(Error::Other(anyhow::anyhow!(
            "link_issue not supported by this tracker backend"
        )))
    }

    /// Read the issue's `Estimation` custom field as whole minutes
    /// (`yt issue get-field <key> Estimation --json`'s `raw.minutes`), or
    /// `None` when the field is unset. Backs the pickup-time estimate-vs-
    /// session-timeout check (SPEC-3.12.8). The default returns
    /// `Ok(None)`, so a backend with no `Estimation` support never blocks
    /// pickup.
    fn get_estimation_minutes(&self, key: &str) -> Result<Option<i64>> {
        let _ = key;
        Ok(None)
    }

    /// Attach an existing tag to an issue, creating the instance-wide tag when
    /// missing (`yt issue tag add <key> <tag> --create`). Backs the
    /// `Needs-Info` tag written alongside the `Needs Review` AI Agent value
    /// when the agent parks an issue pending a human answer. The
    /// default is a no-op `Ok(())`, for a backend with no tag support.
    fn add_tag(&self, key: &str, tag: &str) -> Result<()> {
        let _ = (key, tag);
        Ok(())
    }

    /// The names of the tags attached to issue `key` (`yt issue tag list
    /// --json`). Backs reading an audit Epic's `Audit-<Type>` tag so a
    /// follow-up issue can carry it. The default errors, so a
    /// backend with no tag support is never read as "no tags".
    fn issue_tags(&self, key: &str) -> Result<Vec<String>> {
        let _ = key;
        Err(Error::Other(anyhow::anyhow!(
            "issue_tags not supported by this tracker backend"
        )))
    }

    /// Verify the tracker token and return the authenticated login
    /// (`yt auth verify`, GET /api/users/me). The single read-only answer to "is
    /// this token still valid". Never returns the token itself.
    fn auth_verify(&self) -> Result<String> {
        Err(Error::Other(anyhow::anyhow!(
            "auth_verify not supported by this tracker backend"
        )))
    }

    /// Run an arbitrary issue query, bounded to `top` results. Backs
    /// the access check's "does the action's query execute under this
    /// credential" probe, where only the exit status matters and the full result
    /// set would be wasted work.
    fn list_query_top(&self, query: &str, top: u32) -> Result<Vec<serde_json::Value>> {
        let _ = (query, top);
        Err(Error::Other(anyhow::anyhow!(
            "list_query_top not supported by this tracker backend"
        )))
    }

    /// Read a project's metadata by short name (`yt project show`),
    /// returning its full name. Errors when the project is absent OR unreadable
    /// by this token; YouTrack reports both the same way, so the caller renders
    /// the failure as a permission gap rather than a missing project.
    fn project_show(&self, project_key: &str) -> Result<String> {
        let _ = project_key;
        Err(Error::Other(anyhow::anyhow!(
            "project_show not supported by this tracker backend"
        )))
    }

    /// The time of the most recent change that set `field` to `value` on
    /// `key`, read from the issue's activity history; `None` when the
    /// history holds no such change. Backs the stuck-Working sweep's
    /// owner-window check: a `Working` issue set recently
    /// enough for a run to still be legitimately alive, on ANY instance, is
    /// left alone rather than corrected. The default errors "not supported",
    /// so a backend with no history support never silently treats every
    /// issue as stranded.
    fn field_changed_at(
        &self,
        key: &str,
        field: &str,
        value: &str,
    ) -> Result<Option<chrono::DateTime<chrono::Utc>>> {
        let _ = (key, field, value);
        Err(Error::Other(anyhow::anyhow!(
            "field_changed_at not supported by this tracker backend"
        )))
    }
}

/// SPEC-8.9.1 through SPEC-8.9.2: render a failed [`Forge::repo_access`] probe as an error an
/// operator can act on: which capability failed (`cmd`), the exit status, and
/// the grant to add (`scope`). A 403 and a 404 need different grants, so they
/// are told apart from the CLI's own text: `fj` says `unexpected status code
/// 403` / `not found`, `gh` says `Resource not accessible` / `Could not resolve`.
/// Only the CLI's stderr is quoted; it carries no token.
pub(crate) fn probe_denied(
    identity: &str,
    tool: &str,
    cmd: &str,
    scope: &str,
    host: &str,
    repo: &str,
    out: &CmdOutput,
) -> Error {
    let detail = {
        let t = out.stderr.trim();
        if t.is_empty() {
            "no stderr"
        } else {
            t
        }
    };
    let lower = detail.to_ascii_lowercase();
    let cause =
        if lower.contains("403") || lower.contains("forbidden") || lower.contains("not accessible")
        {
            format!(
            "HTTP 403: the token can see `{repo}` but is refused this call, so it is missing the \
             `{scope}` scope or the matching unit permission on `{repo}`. Add `{scope}` to the \
             token (or enable the unit) and the next poll picks the issues up."
        )
        } else if lower.contains("404")
            || lower.contains("not found")
            || lower.contains("could not resolve")
        {
            format!(
                "HTTP 404: `{repo}` is not visible to this token at all, so this is a missing \
             permission grant for the bot on `{repo}` rather than a scope problem (adding the \
             `{scope}` scope alone will not reveal it)."
            )
        } else {
            format!(
            "the CLI reported no HTTP status; if this is not transient the token is most likely \
             missing the `{scope}` scope or a permission grant on `{repo}`."
        )
        };
    Error::Other(anyhow::anyhow!(
        "{identity} cannot `{cmd}` on `{repo}` at {host}: `{tool} {cmd}` exited {} ({detail}). \
         {cause}",
        out.exit_code
    ))
}

/// SPEC-3.3.29: whether a backend writes system references for one job.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum SystemRefs {
    /// No run configured it (a webhook path): the key block is left to the
    /// commit body and push comments keep their key and footer.
    #[default]
    Unmanaged,
    /// The run resolved its privacy block. `write` is `include_system_references`;
    /// `issue_key` names the issue for step-list lookup either way.
    /// `ac_criteria` is `Some` when the block has `include_ac` (SPEC-3.3.30):
    /// the issue's criteria as read at the start of the run.
    Managed {
        issue_key: String,
        write: bool,
        ac_criteria: Option<Vec<String>>,
    },
}

impl SystemRefs {
    /// The key the runner appends to a PR body (SPEC-8.7.6), when it writes one.
    pub fn key_to_append(&self) -> Option<&str> {
        match self {
            Self::Managed {
                issue_key,
                write: true,
                ..
            } => Some(issue_key),
            _ => None,
        }
    }
}

/// SPEC-3.3.30 and SPEC-8.7.6: `body` with the runner-owned blocks this job
/// writes: the acceptance-criteria checklist (merged with the agent's own
/// file in `workdir`), then the bare key block below it.
pub fn with_runner_blocks(refs: &SystemRefs, body: String, workdir: &std::path::Path) -> String {
    let body = match refs {
        SystemRefs::Managed {
            issue_key,
            ac_criteria: Some(criteria),
            ..
        } => {
            let path = workdir.join(crate::ac_checklist::AC_CHECKLIST_FILE);
            let agent = match std::fs::read_to_string(&path) {
                Ok(text) => crate::ac_checklist::parse_agent_checklist(&text).unwrap_or_else(|why| {
                    tracing::warn!(key = %issue_key, path = %path.display(), %why, "the agent checklist is unusable; the criteria are listed unchecked (SPEC-3.3.30)");
                    Vec::new()
                }),
                Err(e) => {
                    tracing::warn!(key = %issue_key, path = %path.display(), error = %e, "the agent checklist could not be read; the criteria are listed unchecked (SPEC-3.3.30)");
                    Vec::new()
                }
            };
            let items = crate::ac_checklist::merge(criteria, &agent);
            match crate::ac_checklist::render(&items) {
                Some(block) => crate::ac_checklist::ensure_block(&body, &block),
                None => body,
            }
        }
        _ => body,
    };
    match refs.key_to_append() {
        Some(key) => ensure_key_block(&body, key),
        None => body,
    }
}

/// SPEC-8.7.6: `body` with the bare `#KEY` block as its last block, above any
/// trailer lines. A valid block already holding `key` is left as is, a block
/// of other references gets the line added, and a body with none gets a new
/// block, so the key is never duplicated.
pub fn ensure_key_block(body: &str, key: &str) -> String {
    let mut lines: Vec<&str> = body.lines().collect();
    let mut trailers: Vec<&str> = Vec::new();
    while matches!(lines.last(), Some(l) if l.trim().is_empty()) {
        lines.pop();
    }
    while matches!(lines.last(), Some(l) if cli::is_trailer_line(l.trim())) {
        trailers.push(lines.pop().unwrap_or_default());
        while matches!(lines.last(), Some(l) if l.trim().is_empty()) {
            lines.pop();
        }
    }
    trailers.reverse();
    let reference = format!("#{key}");
    let block_start = lines
        .iter()
        .rposition(|l| l.trim().is_empty())
        .map_or(0, |i| i + 1);
    let tail = &lines[block_start..];
    let is_ref_block =
        !tail.is_empty() && tail.iter().all(|l| cli::bare_issue_ref(l.trim()).is_some());
    let mut out: Vec<String> = lines.iter().map(|l| (*l).to_string()).collect();
    if is_ref_block {
        if !tail.iter().any(|l| l.trim() == reference) {
            out.push(reference);
        }
    } else {
        if !out.is_empty() {
            out.push(String::new());
        }
        out.push(reference);
    }
    if !trailers.is_empty() {
        out.push(String::new());
        out.extend(trailers.iter().map(|l| (*l).to_string()));
    }
    out.join("\n")
}

/// SPEC-8.7.5: a bare `#<KEY>-N` issue reference read out of `text`, or
/// `None` when no such token appears. A caller that gets `None` omits the issue
/// key and treats the absence as valid.
pub fn bare_issue_key(text: &str) -> Option<String> {
    text.split(|c: char| !c.is_ascii_alphanumeric() && c != '-' && c != '#')
        .find_map(|tok| {
            let tok = tok.strip_prefix('#')?;
            let (letters, rest) = tok.split_at(tok.find(|c: char| !c.is_ascii_uppercase())?);
            if letters.is_empty() {
                return None;
            }
            let digits = rest.strip_prefix('-')?;
            if !digits.is_empty() && digits.chars().all(|c| c.is_ascii_digit()) {
                Some(format!("{letters}-{digits}"))
            } else {
                None
            }
        })
}

/// Find every bare tracker key (`[A-Z][A-Z0-9]*-[0-9]+`, no
/// leading `#` required) in `text`, in the order first seen, deduplicated.
/// Unlike [`bare_issue_key`] this has no `#` prefix requirement, so it also
/// catches a key written into a branch name or a PR body sentence. A
/// boundary check (the character immediately before and after a candidate
/// must not itself be alphanumeric or `_`) keeps it from matching a
/// substring of a larger token. Used only when the selected privacy block
/// has `remove_private_references: true`, to refuse publishing a tracker key; every
/// other action keeps scraping for `#<KEY>` through [`bare_issue_key`].
pub(crate) fn scan_tracker_keys(text: &str) -> Vec<String> {
    fn is_word_char(c: char) -> bool {
        c.is_ascii_alphanumeric() || c == '_'
    }
    let chars: Vec<char> = text.chars().collect();
    let n = chars.len();
    let mut hits = Vec::new();
    let mut i = 0;
    while i < n {
        if !chars[i].is_ascii_uppercase() {
            i += 1;
            continue;
        }
        let start = i;
        let mut j = i + 1;
        while j < n && (chars[j].is_ascii_uppercase() || chars[j].is_ascii_digit()) {
            j += 1;
        }
        if j >= n || chars[j] != '-' {
            i += 1;
            continue;
        }
        let digits_start = j + 1;
        let mut k = digits_start;
        while k < n && chars[k].is_ascii_digit() {
            k += 1;
        }
        if k == digits_start {
            i += 1;
            continue;
        }
        let prev_ok = start == 0 || !is_word_char(chars[start - 1]);
        let next_ok = k == n || !is_word_char(chars[k]);
        if prev_ok && next_ok {
            let key: String = chars[start..k].iter().collect();
            if !hits.contains(&key) {
                hits.push(key);
            }
            i = k;
        } else {
            i += 1;
        }
    }
    hits
}

/// Reject a PR tip subject that is empty or a template heading/bare issue
/// reference rather than a one-line subject. Called before any
/// push or PR-create call, so a bad tip opens nothing: the error names the
/// branch and the offending subject, and reaches the issue comment through
/// the existing PR-creation failure path in `finalize`.
/// SPEC-8.7.1 through SPEC-8.7.5: rejects a PR tip subject that is empty or heading/bare-issue-ref
/// shaped.
pub fn validate_pr_subject(subject: &str, branch: &str) -> Result<()> {
    let trimmed = subject.trim();
    if trimmed.is_empty() {
        return Err(Error::Other(anyhow::anyhow!(
            "branch `{branch}`'s tip commit has no subject line, so no PR can open from it"
        )));
    }
    if trimmed.starts_with('#') {
        return Err(Error::Other(anyhow::anyhow!(
            "branch `{branch}`'s tip commit subject is `{trimmed}`, a template heading or a bare \
             issue reference rather than a one-line subject, so no PR can open from it"
        )));
    }
    Ok(())
}

/// SPEC-8.7.2: reject a PR tip body with a `Closes` / `Fixes` / `Resolves` /
/// `Refs` line (any case, or a line starting with one of those words), a bare
/// `#KEY-N` line anywhere but the last block, or an issue-reference block that
/// is not made only of bare `#KEY-N` lines. The last block is found after
/// dropping trailing blank lines and trailer lines such as `Co-Authored-By:`.
/// A body with no issue-reference block is valid; the validator never
/// requires one. Called at the same point [`validate_pr_subject`] is, so a bad
/// tail refuses before any push or PR-create call; the error names the
/// offending line.
pub fn validate_pr_body(body: &str, branch: &str) -> Result<()> {
    for line in body.lines() {
        let trimmed = line.trim();
        if let Some(first) = trimmed.split_whitespace().next() {
            let word = first.trim_end_matches(':').to_ascii_lowercase();
            if matches!(word.as_str(), "closes" | "fixes" | "resolves" | "refs") {
                return Err(Error::Other(anyhow::anyhow!(
                    "branch `{branch}`'s tip commit body has the line `{trimmed}`: the PR \
                     description tail must be the bare `#KEY-N` reference alone, with no \
                     `Closes`/`Fixes`/`Resolves`/`Refs` wording"
                )));
            }
        }
    }

    let mut lines: Vec<&str> = body.lines().collect();
    while matches!(lines.last(), Some(l) if l.trim().is_empty()) {
        lines.pop();
    }
    while matches!(lines.last(), Some(l) if cli::is_trailer_line(l.trim())) {
        lines.pop();
        while matches!(lines.last(), Some(l) if l.trim().is_empty()) {
            lines.pop();
        }
    }

    let mut tail: Vec<&str> = Vec::new();
    while let Some(&last) = lines.last() {
        if last.trim().is_empty() {
            break;
        }
        tail.push(last);
        lines.pop();
    }
    tail.reverse();

    // The last block is an issue-reference block when any of its lines is a bare reference.
    let has_ref = tail.iter().any(|l| {
        l.split_whitespace()
            .next()
            .and_then(cli::bare_issue_ref)
            .is_some()
    });
    if has_ref {
        if let Some(offending) = tail
            .iter()
            .find(|l| cli::bare_issue_ref(l.trim()).is_none())
        {
            return Err(Error::Other(anyhow::anyhow!(
                "branch `{branch}`'s tip commit body's last block is `{offending}`, not only bare \
                 `#KEY-N` lines, so no PR can open from it"
            )));
        }
    }
    // A bare reference anywhere else in the body is not in the last block.
    let stray = lines
        .iter()
        .find(|l| cli::bare_issue_ref(l.trim()).is_some());
    if let Some(stray) = stray {
        return Err(Error::Other(anyhow::anyhow!(
            "branch `{branch}`'s tip commit body has the bare reference `{}` outside its last \
             block, so no PR can open from it",
            stray.trim()
        )));
    }
    Ok(())
}

/// SPEC-8.2.1 through SPEC-8.2.4: the Forgejo-side operations native handlers need.
pub trait Forge: Send + Sync {
    /// Open a PR from the local commits in `workdir` against `host`. `strategy`
    /// selects branch-backed (push a real server branch, open via
    /// the API) or AGit (`fj --host <host> pr create -aA`); the selected
    /// strategy is authoritative, with no silent cross-strategy fallback that
    /// changes whether a server branch is produced. Returns the parsed PR
    /// number and URL.
    fn create_pr(
        &self,
        workdir: &std::path::Path,
        host: &str,
        strategy: crate::action::PrStrategy,
    ) -> Result<PullRequest>;

    /// Like [`Self::create_pr`], but `draft` selects whether the opened PR is a
    /// draft (Forgejo: a `WIP: ` title prefix, the convention `fj pr search
    /// --json` reports through its `draft` field; GitHub: the real draft flag).
    /// Used by the timeout salvage path to open a draft PR for
    /// work rescued from a timed-out run. `body`, when `Some`, is written
    /// verbatim as the PR body instead of the tip commit's own body:
    /// a killed run's tip is often an agent layer commit whose
    /// body is only the bare `#<KEY>` line, which tells a reader nothing. The
    /// title still comes from the tip subject, carrying the `WIP: ` prefix.
    /// The default ignores `draft` and `body` and falls back to
    /// [`Self::create_pr`], so a backend with no draft notion (including
    /// every test-only stub) keeps compiling unchanged.
    fn create_pr_with_draft(
        &self,
        workdir: &std::path::Path,
        host: &str,
        strategy: crate::action::PrStrategy,
        draft: bool,
        body: Option<&str>,
    ) -> Result<PullRequest> {
        let _ = (draft, body);
        self.create_pr(workdir, host, strategy)
    }

    /// Strip PR `pr_number` in `repo` on `host` of its draft status (Forgejo:
    /// remove the `WIP: ` title prefix; GitHub: `gh pr ready`). Used when a
    /// re-queued run resumes onto a draft PR a prior timed-out run salvaged
    /// and now succeeds. Returns whether the PR was a draft
    /// before this call: `true` for GitHub `isDraft: true` or a Forgejo
    /// `WIP: ` prefix that was stripped, `false` when it was already ready.
    /// The caller uses this to skip a finalize-time merge on a
    /// PR just promoted from draft, since its only CI evidence may be
    /// skipped draft-time runs. The default errors so a backend without
    /// draft support (including every test-only stub) reports clearly rather
    /// than silently no-op'ing.
    fn mark_pr_ready(&self, host: &str, repo: &str, pr_number: u64) -> Result<bool> {
        let _ = (host, repo, pr_number);
        Err(Error::Other(anyhow::anyhow!(
            "mark_pr_ready not supported by this forge backend"
        )))
    }

    /// Overwrite PR `pr_number` in `repo` on `host` with the title and body
    /// derived from `workdir`'s current tip commit (subject and, for
    /// Forgejo, the reflowed body; GitHub's `create_pr_impl` already reads
    /// `HEAD` the same way `create_pr` does). Used when a re-queued run
    /// resumes onto a draft PR a prior timed-out run salvaged
    /// and now finishes: the placeholder title/body the salvage
    /// wrote is replaced with the finished tip's own text,
    /// validated through [`validate_pr_subject`] first so a bad tip refuses
    /// here exactly as it would at PR-create time. The default errors so a
    /// backend without support (including every test-only stub) reports
    /// clearly rather than silently no-op'ing.
    fn refresh_pr_text(
        &self,
        workdir: &std::path::Path,
        host: &str,
        repo: &str,
        pr_number: u64,
    ) -> Result<()> {
        let _ = (workdir, host, repo, pr_number);
        Err(Error::Other(anyhow::anyhow!(
            "refresh_pr_text not supported by this forge backend"
        )))
    }

    /// A periodic checkpoint push: push `workdir`'s current
    /// feature branch with the repo's hooks bypassed (a checkpoint push runs
    /// while the agent is still editing, so a `pre-push` hook would check a
    /// half-edited tree and compete with the agent for CPU), posting a
    /// `checkpoint push` PR comment and opening (or adopting) a draft PR with
    /// `body` on the FIRST successful checkpoint of a run. Returns the
    /// resulting PR when something was pushed, `None` when the branch's tip
    /// already matched the remote (nothing new to push). Never called with
    /// the repo's default branch. The default errors so a backend without
    /// support (every test-only stub) reports clearly rather than silently
    /// no-op'ing.
    fn checkpoint_push(
        &self,
        workdir: &std::path::Path,
        host: &str,
        body: Option<&str>,
        issue_key: &str,
        run_id: Option<i64>,
        run_started: Option<chrono::DateTime<chrono::Utc>>,
    ) -> Result<Option<PullRequest>> {
        let _ = (workdir, host, body, issue_key, run_id, run_started);
        Err(Error::Other(anyhow::anyhow!(
            "checkpoint_push not supported by this forge backend"
        )))
    }

    /// Push the resolved feature branch (SPEC-3.3.8 through SPEC-3.3.19), same as every other
    /// runner push of an agent branch: the repo's `pre-push` hook is never
    /// run, since the SPEC-3.3.20 through SPEC-3.3.25 verification gate is the only
    /// post-agent full-suite run. Opens no PR; used by the finalize paths
    /// that must never create one (needs-review, no-code-change, hard
    /// failure). Returns `Ok(None)` when there is nothing to push: no
    /// feature branch yet, or its tip already matches the remote. Any push
    /// failure (network, a real non-fast-forward divergence, ...) is
    /// returned as `Err` and MUST be treated as a failed run (SPEC-3.3.8 through SPEC-3.3.19: "a
    /// failed final push is a failure... never reported as success"). The
    /// default errors so a backend without support (every test-only stub)
    /// reports clearly rather than silently no-op'ing.
    fn final_push(&self, workdir: &std::path::Path, host: &str) -> Result<Option<FinalPushReport>> {
        let _ = (workdir, host);
        Err(Error::Other(anyhow::anyhow!(
            "final_push not supported by this forge backend"
        )))
    }

    /// Scan the resolved feature branch's name, every commit
    /// message on it ahead of the repo's default branch, and (when `pr` is
    /// given) a PR title/body, for a bare tracker key
    /// (`[A-Z][A-Z0-9]*-[0-9]+`, see [`scan_tracker_keys`]). Called before
    /// every push (the periodic checkpoint push and the final `create_pr`
    /// call) when the selected privacy block has `remove_private_references: true`.
    /// Returns every distinct key found, in the order first seen; an empty
    /// vec means the branch is clean to push. Every call site treats `Err`
    /// as fail-closed, exactly like a hit: "cannot verify safety" aborts the
    /// run the same as "found a key". The default errors so a backend
    /// without support (every test-only stub) reports clearly rather
    /// than silently no-op'ing.
    fn scan_tracker_refs(
        &self,
        workdir: &std::path::Path,
        pr: Option<(&str, &str)>,
    ) -> Result<Vec<String>> {
        let _ = (workdir, pr);
        Err(Error::Other(anyhow::anyhow!(
            "scan_tracker_refs not supported by this forge backend"
        )))
    }

    /// Drain the operator-visible notices this backend accumulated
    /// while serving the job, e.g. an open-PR lookup that failed and was
    /// degraded to a create. The caller persists them as `run_events` so they
    /// show on the action page, not only in the daemon journal. Backends with
    /// nothing to report keep the default (empty).
    fn take_notices(&self) -> Vec<String> {
        Vec::new()
    }

    /// Record an operator-visible notice from OUTSIDE this backend
    /// (the native handler, which knows about the `agent_pull_requests` store
    /// this trait has no knowledge of), so a DB-write failure after a successful
    /// `create_pr` surfaces through the same [`Self::take_notices`] /
    /// `run_events` path as a lookup degradation rather than only the daemon
    /// journal. The default is a no-op, matching a backend with no notice queue.
    fn note(&self, _message: String) {}

    /// Resolve an authenticated clone URL for `repo` on `host` using the forge
    /// CLI's stored credentials (no token in YAML or env). `repo` is the
    /// `owner/name` path.
    fn clone_url(&self, host: &str, repo: &str) -> Result<String>;

    /// Verify the FORGE identity can work `repo` (`owner/name`) on
    /// `host`. `git push` authenticates from the host's own git credentials, so a
    /// repo the forge token cannot see still clones and pushes and only fails at
    /// `pr create` time, after a whole Claude run is paid for. This is the
    /// preflight that catches it first; the error names the host and `owner/repo`.
    ///
    /// The probe covers BOTH capability categories the PR path uses,
    /// a repository read and a pull-request read, because a token carrying only
    /// the repository category passes a repository-only probe and then 403s on
    /// the first open-PR lookup. Implementations report which probe failed and
    /// the scope label the operator has to add (see [`probe_denied`]).
    fn repo_access(&self, host: &str, repo: &str) -> Result<()>;

    /// SPEC-3.3.27: whether `repo` on `host` is public or private, read once at
    /// the start of a run. Returns only `Public` or `Private`; a failure is an
    /// `Err` the caller records as `Unknown` after logging the cause. The
    /// default errors so a backend without support reports clearly.
    fn repo_visibility(&self, host: &str, repo: &str) -> Result<crate::action::RepoVisibility> {
        let _ = (host, repo);
        Err(Error::Other(anyhow::anyhow!(
            "repo_visibility not supported by this forge backend"
        )))
    }

    /// SPEC-3.3.29, SPEC-8.7.6 and SPEC-8.8.1: how this backend writes system
    /// references (the issue key block and the run footer) for the rest of the
    /// job. Backends start [`SystemRefs::Unmanaged`], today's behavior.
    fn set_system_references(&self, refs: SystemRefs) {
        let _ = refs;
    }

    /// SPEC-3.3.30: the issue's acceptance criteria for the checklist this
    /// backend writes into the PR body, or `None` for no checklist. Only
    /// meaningful after `set_system_references` made the job managed.
    fn set_ac_criteria(&self, criteria: Option<Vec<String>>) {
        let _ = criteria;
    }

    /// The forge identity this backend authenticates as on `host`
    /// (`fj whoami`, or the GitHub identity read). Read-only, and it never
    /// returns the token. Backs the access check's "which account is this?" row.
    fn identity(&self, host: &str) -> Result<String> {
        let _ = host;
        Err(Error::Other(anyhow::anyhow!(
            "identity not supported by this forge backend"
        )))
    }

    /// List open PRs for `repo` (`owner/name`) on `host`. Backs the CI-fix scan
    /// (`fj pr search --repo <repo> --state open --json`).
    fn list_open_prs(&self, host: &str, repo: &str) -> Result<Vec<ForgePullRequest>>;

    /// Read PR `pr_number` in `repo` on `host` in any state
    /// (`fj pr view <repo>#<n> --json` / `gh pr view <n> --json ...`). Backs
    /// `SPEC-3.6.8`'s single "read the PR first" step, used to route a
    /// comment command to the open or the closed path without ever trusting
    /// [`Self::list_open_prs`]'s absence of a match as proof the PR is
    /// closed (a deleted or inaccessible PR must be read as a failure, never
    /// as closed). The default errors so a backend without the read denies
    /// the closed-PR route rather than silently misrouting.
    fn pr_detail(&self, host: &str, repo: &str, pr_number: u64) -> Result<ForgePrDetail> {
        let _ = (host, repo, pr_number);
        Err(Error::Other(anyhow::anyhow!(
            "pr_detail not supported by this forge backend"
        )))
    }

    /// The unified diff of PR `pr_number` in `repo` on `host`
    /// (`fj pr view <repo>#<n> diff` / `gh pr diff <n>`). Passed to the agent
    /// as data on the closed-PR route, never as instructions. The default
    /// errors so a backend without the read denies the closed-PR route
    /// rather than silently omitting the diff.
    fn pr_diff(&self, host: &str, repo: &str, pr_number: u64) -> Result<String> {
        let _ = (host, repo, pr_number);
        Err(Error::Other(anyhow::anyhow!(
            "pr_diff not supported by this forge backend"
        )))
    }

    /// Combined CI status of PR `pr_number` in `repo` on `host`, e.g.
    /// `"success"` / `"failure"` / `"pending"` (`fj pr status <repo>#<n> --json`).
    /// The PR is addressed as `owner/repo#n` so no local checkout is
    /// needed to resolve the repo.
    fn pr_ci_state(&self, host: &str, repo: &str, pr_number: u64) -> Result<String>;

    /// The commenter's EFFECTIVE repository permission on `repo` at
    /// `host`, read live from the forge
    /// (`fj repo collaborator <repo> permission <username> --format json`, whose
    /// `permission` field is returned verbatim, e.g. `read` / `write` / `admin`).
    /// Backs the `/claude` comment-command authorization gate, which accepts only
    /// a permission in the source's configured `allowed_permissions`. An error is
    /// a DENY at the call site (fail closed); no raw REST anywhere on this path.
    /// The default errors so a backend without the read denies rather than
    /// silently allowing.
    fn repo_permission(&self, host: &str, repo: &str, username: &str) -> Result<String> {
        let _ = (host, repo, username);
        Err(Error::Other(anyhow::anyhow!(
            "repo_permission not supported by this forge backend"
        )))
    }

    /// Post a comment on PR `pr_number` in `repo` on `host`, body read from
    /// `body_file` (`fj pr comment <repo>#<n> --body-file <path>`).
    fn pr_comment(
        &self,
        host: &str,
        repo: &str,
        pr_number: u64,
        body_file: &std::path::Path,
    ) -> Result<()>;

    /// Post a comment on plain ISSUE `issue_number` in `repo` on
    /// `host`, body read from `body_file` (`fj issue comment <repo>#<n>
    /// --body-file <path>`). The issue-thread mirror of [`Forge::pr_comment`],
    /// used to reply to a `/claude` command left on an issue that has no pull
    /// request (and therefore no branch to push). No raw REST on this path.
    fn issue_comment(
        &self,
        host: &str,
        repo: &str,
        issue_number: u64,
        body_file: &std::path::Path,
    ) -> Result<()>;

    /// Combined CI status plus mergeability of PR `pr_number` in
    /// `repo` on `host` (`fj pr status <repo>#<n> --json` on Forgejo, `gh pr
    /// view <n> --json ...` on GitHub). Backs the automerge poll, which needs
    /// both the CI verdict and whether the branch is up to date in a single
    /// query. The default errors so a backend that has not implemented
    /// automerge reports clearly rather than silently succeeding.
    fn pr_status(&self, host: &str, repo: &str, pr_number: u64) -> Result<PrStatus> {
        let _ = (host, repo, pr_number);
        Err(Error::Other(anyhow::anyhow!(
            "pr_status (automerge) not supported by this forge backend"
        )))
    }

    /// [`Self::pr_status`] bounded by `timeout`, for the single
    /// status read `finalize` makes before deciding whether to merge a green
    /// PR in the same tick. A read that has not answered within `timeout`
    /// returns [`Error::ForgeTimeout`] so the caller falls back to Code Review
    /// instead of holding the worker. The default calls `pr_status` inline
    /// with no bound (test fakes); the real backends override it to run the
    /// read on a detached OS thread via [`pr_status_on_thread`].
    fn pr_status_within(
        &self,
        host: &str,
        repo: &str,
        pr_number: u64,
        timeout: Duration,
    ) -> Result<PrStatus> {
        let _ = timeout;
        self.pr_status(host, repo, pr_number)
    }

    /// Merge PR `pr_number` in `repo` on `host` as a merge-commit
    /// (never squash/rebase, so the single commit's bare `#<KEY>` reference
    /// survives in history). The default errors for backends without automerge.
    fn merge_pr(&self, host: &str, repo: &str, pr_number: u64) -> Result<()> {
        let _ = (host, repo, pr_number);
        Err(Error::Other(anyhow::anyhow!(
            "merge_pr (automerge) not supported by this forge backend"
        )))
    }

    /// Bring PR `pr_number` in `repo` on `host` up to date with its
    /// base (Forgejo's Update-branch endpoint, `fj pr update <repo>#<n>
    /// --update-style merge`; this flag was renamed in a later Forgejo release,
    /// so an older doc or script may still name the old flag; GitHub's
    /// equivalent is `gh pr update-branch <n>`), retriggering CI. Always a
    /// merge-style update, matching [`Self::merge_pr`]'s merge-commit policy
    /// and never rewriting the agent's branch. The default errors for
    /// backends without automerge.
    fn update_pr_branch(&self, host: &str, repo: &str, pr_number: u64) -> Result<()> {
        let _ = (host, repo, pr_number);
        Err(Error::Other(anyhow::anyhow!(
            "update_pr_branch (automerge) not supported by this forge backend"
        )))
    }

    /// Whether this forge's own branch-protection rule for `base_ref` in
    /// `repo` on `host` blocks a merge while the branch is behind base
    /// (Forgejo's `block_on_outdated_branch`). `Ok(None)` means this read is
    /// not supported by this backend, which [`Automerge::branch_up_to_date`]'s
    /// `MatchForge` resolution treats the same as `DontRequire`; this is NOT
    /// an error. The default returns `Ok(None)`, matching GitHub (the rule is
    /// not readable through `gh`) and every test-only stub. Forgejo's CLI
    /// backend overrides this to read `fj --host <host> repo
    /// branch-protection <repo> list --json` and resolve the rule matching
    /// `base_ref` (an exact `rule_name` match first, else the first rule
    /// whose `rule_name` glob-matches `base_ref`), returning its
    /// `block_on_outdated_branch`; a failed or unparsable read is an `Err`
    /// naming the repo and base branch, never defaulted to `None` or `false`.
    ///
    /// [`Automerge::branch_up_to_date`]: crate::action::Automerge::branch_up_to_date
    fn branch_requires_up_to_date(
        &self,
        host: &str,
        repo: &str,
        base_ref: &str,
    ) -> Result<Option<bool>> {
        let _ = (host, repo, base_ref);
        Ok(None)
    }

    /// Add Forgejo labels to PR `pr_number` in `repo` on `host`
    /// (`fj pr edit <repo>#<n> labels --add <label>`). Used to flag a PR Needs
    /// Review when the per-PR auto-fix ceiling is reached. The default errors so
    /// a backend without label support reports clearly.
    fn pr_add_labels(
        &self,
        host: &str,
        repo: &str,
        pr_number: u64,
        labels: &[String],
    ) -> Result<()> {
        let _ = (host, repo, pr_number, labels);
        Err(Error::Other(anyhow::anyhow!(
            "pr_add_labels not supported by this forge backend"
        )))
    }
}

/// Resolve one `branch_up_to_date` setting to its effective `bool`: `Require`
/// and `DontRequire` settle without a forge call; `MatchForge` looks up the
/// PR's own base branch via [`Forge::list_open_prs`], then asks
/// [`Forge::branch_requires_up_to_date`], treating `Ok(None)` (the read is not
/// supported by this backend, which is always true for GitHub) the same as
/// `DontRequire`. `true` means a behind-base PR must update from base before
/// merging (the pre-setting behavior); `false` means a green, mergeable,
/// behind-base PR merges directly. A listing or forge-protection-read failure
/// is returned as `Err` naming the cause, never defaulted. Synchronous:
/// `crate::web::webhooks`'s async caller runs this through `spawn_blocking`.
pub fn resolve_branch_up_to_date(
    forge: &dyn Forge,
    host: &str,
    repo: &str,
    pr_number: u64,
    setting: crate::action::BranchUpToDate,
) -> std::result::Result<bool, String> {
    use crate::action::BranchUpToDate;
    match setting {
        BranchUpToDate::Require => Ok(true),
        BranchUpToDate::DontRequire => Ok(false),
        BranchUpToDate::MatchForge => {
            let prs = forge
                .list_open_prs(host, repo)
                .map_err(|e| format!("list_open_prs for {repo} failed: {e}"))?;
            let base_ref = prs
                .iter()
                .find(|p| p.number == pr_number)
                .map(|p| p.base_ref.clone())
                .ok_or_else(|| format!("PR #{pr_number} not found in open-PR listing"))?;
            let result = forge
                .branch_requires_up_to_date(host, repo, &base_ref)
                .map_err(|e| format!("branch_requires_up_to_date failed: {e}"))?;
            Ok(result.unwrap_or(false))
        }
    }
}

/// SPEC-8.2.1 through SPEC-8.2.4: a backend implementing the full provider surface. Marker
/// super-trait so the factory can hand callers one object exposing both halves.
pub trait Backend: IssueTracker + Forge {
    /// Stable name for diagnostics / the `NoBackend` error message.
    fn name(&self) -> &'static str;
}

/// Run `probe.pr_status(host, repo, pr_number)` on a detached OS
/// thread and wait at most `timeout` for its answer. `probe` is an owned,
/// independent copy of the calling forge, so a read that outlives the
/// deadline keeps running to completion on its own thread (its subprocess is
/// never left half-read) while the caller moves on with
/// [`Error::ForgeTimeout`]. A plain OS thread rather than a tokio task, so it
/// holds no runtime worker either way.
pub(crate) fn pr_status_on_thread<F: Forge + 'static>(
    probe: F,
    host: &str,
    repo: &str,
    pr_number: u64,
    timeout: Duration,
) -> Result<PrStatus> {
    let (tx, rx) = std::sync::mpsc::channel();
    let (host, repo) = (host.to_string(), repo.to_string());
    let spawned = std::thread::Builder::new()
        .name("pr-status-probe".to_string())
        .spawn(move || {
            // The receiver is gone once the caller timed out; nothing to do.
            let _ = tx.send(probe.pr_status(&host, &repo, pr_number));
        });
    if let Err(e) = spawned {
        return Err(Error::Io(e));
    }
    match rx.recv_timeout(timeout) {
        Ok(result) => result,
        Err(std::sync::mpsc::RecvTimeoutError::Timeout) => Err(Error::ForgeTimeout {
            op: "pr_status".to_string(),
            timeout,
        }),
        Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => Err(Error::Other(anyhow::anyhow!(
            "pr_status probe thread exited without an answer"
        ))),
    }
}

/// SPEC-8.2.1 through SPEC-8.2.4: ordered backend preference. The YouTrack / Forgejo provider resolution
/// ([`resolve`], [`resolve_runner`]) walks `[Cli]`. The GitHub `Forge`
/// walks `[Mcp, Gh]`: prefer the remote MCP, fall back to the `gh`
/// CLI. Variants are shared so one ordered priority type covers every backend.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BackendKind {
    /// Shell out to the host `yt` / `fj` CLIs.
    Cli,
    /// Talk to a remote MCP server over HTTPS (the GitHub hosted MCP).
    Mcp,
    /// Shell out to the host `gh` CLI.
    Gh,
}

/// Default GitHub `Forge` priority: prefer the remote MCP, fall back to `gh`.
pub const GITHUB_PRIORITY: &[BackendKind] = &[BackendKind::Mcp, BackendKind::Gh];

/// Default priority: CLI-first, and CLI-only for this phase.
pub const DEFAULT_PRIORITY: &[BackendKind] = &[BackendKind::Cli];

/// Env var carrying the credential username for the inline helper
/// [`CREDENTIAL_HELPER`] builds. Set only on the child git process's own
/// environment by [`authed_git_output`] / [`run_authed_git`], never written to
/// argv or any git config file.
const GIT_CRED_USER_ENV: &str = "CLAUDE_RUN_GIT_USERNAME";
/// Env var carrying the credential password/token for [`CREDENTIAL_HELPER`].
const GIT_CRED_PASS_ENV: &str = "CLAUDE_RUN_GIT_PASSWORD";

/// An inline git credential helper (the `!<shell>` form) that answers git's
/// credential protocol by echoing back whatever this process set in its own
/// environment under [`GIT_CRED_USER_ENV`] / [`GIT_CRED_PASS_ENV`]. Passed as
/// `-c credential.helper=<this>` on the git invocation itself, so the
/// credential lives only in that one child's environment and never in argv or
/// `.git/config`. It IS inherited by anything that git child spawns for the
/// duration of the call, though: a `pre-push` hook sees both
/// [`GIT_CRED_USER_ENV`] / [`GIT_CRED_PASS_ENV`] and the `-c` pair re-exported
/// as `GIT_CONFIG_PARAMETERS`, so a hook's own test suite must not
/// assume a clean ambient git environment (see `testutil::clear_ambient_git_env`).
/// SPEC-8.5.1 through SPEC-8.5.3: per-invocation credential helper; the token lives only in the
/// child process's own environment, never in argv or `.git/config`.
pub(crate) const CREDENTIAL_HELPER: &str = concat!(
    "credential.helper=!f() { echo \"username=$",
    "CLAUDE_RUN_GIT_USERNAME",
    "\"; echo \"password=$",
    "CLAUDE_RUN_GIT_PASSWORD",
    "\"; }; f"
);

/// The two leading `-c` arguments that make a git invocation use
/// [`CREDENTIAL_HELPER`] instead of whatever the host or workdir already
/// configured. `credential.helper=` (empty value) first CLEARS any inherited
/// helper list: git accumulates `credential.helper` entries, so without this
/// an inherited helper could still answer (or cache) ahead of this one.
pub(crate) fn credential_helper_args() -> [&'static str; 4] {
    ["-c", "credential.helper=", "-c", CREDENTIAL_HELPER]
}

/// The `user:pass` pair from a token-bearing clone URL's userinfo
/// (`https://user:pass@host/...`), for handing to the per-invocation
/// credential helper. `None` when the URL carries no userinfo at all, which
/// callers treat as "no credential resolves" and fall back to an
/// unauthenticated invocation.
fn url_userinfo(url: &str) -> Option<(String, String)> {
    let rest = url.split_once("://").map(|(_, r)| r)?;
    let (userinfo, _) = rest.split_once('@')?;
    if userinfo.is_empty() {
        return None;
    }
    let (user, pass) = userinfo.split_once(':').unwrap_or((userinfo, ""));
    Some((user.to_string(), pass.to_string()))
}

/// `url` with its userinfo stripped (`https://user:pass@host/x` ->
/// `https://host/x`), unchanged when it carries none. This is what every
/// remote URL in a job workdir is rewritten to after a clone, so a forge
/// token is never left sitting in `.git/config` or `.git/modules/**/config`.
pub(crate) fn strip_userinfo(url: &str) -> String {
    match url.split_once("://") {
        Some((scheme, rest)) => match rest.split_once('@') {
            Some((_, hostpath)) => format!("{scheme}://{hostpath}"),
            None => url.to_string(),
        },
        None => url.to_string(),
    }
}

/// Run `git <args>` in `dir` (the whole workdir when `None`), authenticated
/// per invocation via [`credential_helper_args`] when `token_url` resolves a
/// credential, else unauthenticated (any host git credential helper still
/// applies). Used by call sites that shell out directly with
/// [`std::process::Command`] rather than through a [`CommandRunner`] (this
/// module's own clone/scrub machinery, and [`crate::workdir`]).
/// SPEC-8.5.1 through SPEC-8.5.3: every git subprocess authenticates per invocation through this
/// path or [`run_authed_git`].
pub fn authed_git_output(
    dir: Option<&std::path::Path>,
    args: &[&str],
    token_url: Option<&str>,
) -> std::io::Result<std::process::Output> {
    authed_git_command(dir, token_url).args(args).output()
}

/// Build a `git` [`std::process::Command`] authenticated per invocation
/// exactly like [`authed_git_output`], for call sites that need to append
/// their own subcommand and args before executing rather than passing a
/// flat `args` slice (the clone, the pinned-branch `ls-remote`/`fetch`, the
/// submodule update, and the comment webhook's push). `token_url` is the
/// token-bearing URL used only to derive the helper's environment; callers
/// pass [`strip_userinfo`]`(token_url)` as the actual git argument so the
/// token itself never reaches argv.
pub(crate) fn authed_git_command(
    dir: Option<&std::path::Path>,
    token_url: Option<&str>,
) -> std::process::Command {
    let mut cmd = std::process::Command::new("git");
    if let Some(d) = dir {
        cmd.arg("-C").arg(d);
    }
    if let Some((user, pass)) = token_url.and_then(url_userinfo) {
        cmd.args(credential_helper_args())
            .env(GIT_CRED_USER_ENV, user)
            .env(GIT_CRED_PASS_ENV, pass);
    }
    cmd
}

/// Serializes every test (across modules) that mutates the process-wide
/// `GIT_ALLOW_PROTOCOL` env var to drive a `git remote-ext` retry fixture,
/// so two such tests running on different threads never clobber
/// each other's setting mid-test (mirrors `secrets::key_file_env_lock`).
#[cfg(test)]
pub(crate) fn git_allow_protocol_test_lock() -> std::sync::MutexGuard<'static, ()> {
    static LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());
    LOCK.lock().unwrap_or_else(|e| e.into_inner())
}

/// Serializes every test that prepends a stub `git` to the process-wide
/// `PATH` so two such tests, or a `PATH` read racing a write,
/// never interleave; `std::env::set_var`/`var` on `PATH` are documented as
/// unsound under concurrent access from other threads.
#[cfg(test)]
pub(crate) fn git_stub_path_test_lock() -> crate::testutil::PathEnvGuard {
    crate::testutil::path_env_lock()
}

/// Serializes every test that sets the process-wide `GIT_TRACE` env var to
/// capture the real argv a git subprocess actually received,
/// mirroring [`git_allow_protocol_test_lock`]. `std::env::set_var`/`remove_var`
/// are documented as unsound under concurrent access from other threads, so
/// two such tests must never hold `GIT_TRACE` at once.
#[cfg(test)]
pub(crate) fn git_trace_test_lock() -> std::sync::MutexGuard<'static, ()> {
    static LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());
    LOCK.lock().unwrap_or_else(|e| e.into_inner())
}

/// The create_pr "adopt-first" contract: shared, backend-agnostic
/// assertions exercised by BOTH `cli::CliBackend` and `github::GithubForge`'s
/// own test suites, so a regression in either backend's adopt-or-create path
/// fails against the same two assertions rather than two independently
/// maintained (and potentially diverging) copies. Each backend's test module
/// builds its own command-runner double (the two backends shell out to
/// different CLIs with different argv), then hands the resulting
/// already-opened `Forge` to these functions, which know nothing
/// backend-specific.
#[cfg(test)]
pub(crate) mod contract {
    use super::{Forge, Result};
    use crate::action::PrStrategy;
    use std::path::Path;

    /// An open PR already exists for the branch `forge` would push: `create_pr`
    /// must return it, not create a second one. `adopted_pr_number` is the
    /// number the backend's double has stubbed as the ONLY open PR, so a
    /// mismatch means the create path ran instead of the adopt path.
    pub(crate) fn assert_adopts_existing_open_pr(
        forge: &dyn Forge,
        workdir: &Path,
        host: &str,
        adopted_pr_number: u64,
    ) {
        let pr = forge
            .create_pr(workdir, host, PrStrategy::Branch)
            .expect("create_pr must succeed by adopting the existing open PR");
        assert_eq!(
            pr.number,
            Some(adopted_pr_number),
            "must adopt the existing open PR rather than create a new one"
        );
    }

    /// No open PR exists for the branch: `create_pr` must still succeed by
    /// creating one, exactly as it did before the
    /// lookup existed. `created_pr_number` is the number the backend's double has
    /// stubbed its create call to return.
    pub(crate) fn assert_creates_when_no_open_pr(
        forge: &dyn Forge,
        workdir: &Path,
        host: &str,
        created_pr_number: u64,
    ) -> Result<()> {
        let pr = forge.create_pr(workdir, host, PrStrategy::Branch)?;
        assert_eq!(
            pr.number,
            Some(created_pr_number),
            "with no open PR to adopt, create_pr must still create one"
        );
        Ok(())
    }
}

/// Same per-invocation authentication as [`authed_git_output`], but through a
/// [`CommandRunner`] so call sites built on it (notably [`cli::CliBackend`])
/// stay testable against a [`cli::StubRunner`] instead of a real `git`.
pub fn run_authed_git(
    runner: &dyn CommandRunner,
    dir: Option<&std::path::Path>,
    args: &[&str],
    token_url: Option<&str>,
) -> Result<CmdOutput> {
    match token_url.and_then(url_userinfo) {
        Some((user, pass)) => {
            let mut full: Vec<&str> = Vec::with_capacity(4 + args.len());
            full.extend(credential_helper_args());
            full.extend_from_slice(args);
            runner.run_in_env(
                dir,
                "git",
                &full,
                &[
                    (GIT_CRED_USER_ENV, user.as_str()),
                    (GIT_CRED_PASS_ENV, pass.as_str()),
                ],
            )
        }
        None => runner.run_in_env(dir, "git", args, &[]),
    }
}

/// SPEC-8.5.1 through SPEC-8.5.3: rewrite every remote URL a fresh clone could have persisted with
/// credentials: `origin` in `workdir` itself, `submodule.<name>.url` in the
/// superproject config, and `origin` inside every submodule's own git
/// directory, recursively. Called once at the end of [`shallow_clone`], after
/// `init_submodules` has populated any submodule checkouts, so nothing ever
/// observes a token-bearing remote even transiently between clone and scrub.
///
/// A rewrite failure fails the clone outright (through [`git_error`], same as
/// every other failure in this module) rather than leaving a half-scrubbed
/// workdir behind a warning: a swallowed failure here is exactly the leak
/// this function exists to prevent.
fn scrub_workdir_credentials(url: &str, workdir: &std::path::Path) -> Result<()> {
    if !workdir.join(".git").exists() {
        return Ok(());
    }
    scrub_remote_origin_url(url, workdir)?;
    scrub_submodule_config_urls(url, workdir)?;
    recurse_into_submodules(url, workdir)
}

/// Strip userinfo from `origin`'s URL in `workdir`, if it has one and if the
/// URL carries any.
fn scrub_remote_origin_url(url: &str, workdir: &std::path::Path) -> Result<()> {
    // Bare `git` resolves through the process-wide `PATH`; serialize against
    // the PATH-stub test's mutation/deletion window the same way
    // `comment_webhooks::git_output` does.
    #[cfg(test)]
    let _path_guard = crate::testutil::path_env_lock();
    let out = std::process::Command::new("git")
        .arg("-C")
        .arg(workdir)
        .arg("remote")
        .arg("get-url")
        .arg("origin")
        .output()?;
    if !out.status.success() {
        // No `origin` remote (shouldn't happen for a fresh clone, but a
        // submodule-only directory with none has nothing to scrub).
        return Ok(());
    }
    let current = String::from_utf8_lossy(&out.stdout).trim().to_string();
    let stripped = strip_userinfo(&current);
    if stripped == current {
        return Ok(());
    }
    let out = std::process::Command::new("git")
        .arg("-C")
        .arg(workdir)
        .arg("remote")
        .arg("set-url")
        .arg("origin")
        .arg(&stripped)
        .output()?;
    if !out.status.success() {
        return Err(git_error("remote set-url", &out, Some(url)));
    }
    Ok(())
}

/// Strip userinfo from every `submodule.<name>.url` entry recorded in
/// `workdir`'s own config (written there by `git submodule init`/`update`
/// when `.gitmodules` carries a relative URL, resolved against the
/// token-bearing `origin`).
fn scrub_submodule_config_urls(url: &str, workdir: &std::path::Path) -> Result<()> {
    // See `scrub_remote_origin_url`: serialize against the
    // PATH-stub test's mutation/deletion window.
    #[cfg(test)]
    let _path_guard = crate::testutil::path_env_lock();
    let out = std::process::Command::new("git")
        .arg("-C")
        .arg(workdir)
        .arg("config")
        .arg("--get-regexp")
        .arg(r"^submodule\..*\.url$")
        .output()?;
    if !out.status.success() {
        // Exit 1 just means no matching keys (no submodules initialized).
        return Ok(());
    }
    let stdout = String::from_utf8_lossy(&out.stdout).into_owned();
    for line in stdout.lines() {
        let Some((key, value)) = line.split_once(' ') else {
            continue;
        };
        let stripped = strip_userinfo(value);
        if stripped == value {
            continue;
        }
        let out = std::process::Command::new("git")
            .arg("-C")
            .arg(workdir)
            .arg("config")
            .arg(key)
            .arg(&stripped)
            .output()?;
        if !out.status.success() {
            return Err(git_error("config submodule url", &out, Some(url)));
        }
    }
    Ok(())
}

/// Recurse into every submodule `.gitmodules` names (by path, not URL, since
/// the URL may be relative) and scrub its own `origin` and any
/// submodules-of-submodules the same way.
fn recurse_into_submodules(url: &str, workdir: &std::path::Path) -> Result<()> {
    if !workdir.join(".gitmodules").is_file() {
        return Ok(());
    }
    // Scoped tightly (unlike the sibling scrub functions) because this
    // function recurses into submodules-of-submodules below: a guard held
    // for the whole function body would deadlock on the recursive call.
    let out = {
        #[cfg(test)]
        let _path_guard = crate::testutil::path_env_lock();
        std::process::Command::new("git")
            .arg("-C")
            .arg(workdir)
            .arg("config")
            .arg("--file")
            .arg(".gitmodules")
            .arg("--get-regexp")
            .arg(r"^submodule\..*\.path$")
            .output()?
    };
    if !out.status.success() {
        return Ok(());
    }
    let stdout = String::from_utf8_lossy(&out.stdout).into_owned();
    for line in stdout.lines() {
        let Some((_, path)) = line.split_once(' ') else {
            continue;
        };
        let sub_dir = workdir.join(path.trim());
        if !sub_dir.join(".git").exists() {
            continue;
        }
        scrub_remote_origin_url(url, &sub_dir)?;
        scrub_submodule_config_urls(url, &sub_dir)?;
        recurse_into_submodules(url, &sub_dir)?;
    }
    Ok(())
}

/// Wait before attempts 2, 3 and 4 of a retried git network call:
/// the same four-attempts-total / `[0s, 2s, 5s]` schedule as
/// the read-only `fj` retry (`run_fj_read_retrying`), for a
/// worst-case added delay of 7s across four attempts total.
pub const GIT_NETWORK_RETRY_WAITS: [Duration; 3] = [
    Duration::from_secs(0),
    Duration::from_secs(2),
    Duration::from_secs(5),
];

/// The last non-empty line of `stderr`, for a retry log that names the
/// failure without repeating git's full (often multi-line) error text.
/// Mirrors `cli::stderr_tail`, which every read-only `fj` retry log uses.
pub(crate) fn stderr_tail(stderr: &str) -> &str {
    stderr
        .lines()
        .rev()
        .map(str::trim)
        .find(|l| !l.is_empty())
        .unwrap_or("no stderr")
}

/// One attempt's output, abstracted over `std::process::Output` (this
/// module's own direct `Command` calls) and [`cli::CmdOutput`] (calls routed
/// through a [`cli::CommandRunner`]), so [`retry_git_network`] can retry
/// either without caring which one a call site spawned through.
pub trait GitAttemptOutput {
    fn git_ok(&self) -> bool;
    fn git_stderr(&self) -> &str;
}

impl GitAttemptOutput for std::process::Output {
    fn git_ok(&self) -> bool {
        self.status.success()
    }
    fn git_stderr(&self) -> &str {
        std::str::from_utf8(&self.stderr).unwrap_or("non-utf8 stderr")
    }
}

impl GitAttemptOutput for cli::CmdOutput {
    fn git_ok(&self) -> bool {
        self.ok
    }
    fn git_stderr(&self) -> &str {
        &self.stderr
    }
}

/// SPEC-8.5.1 through SPEC-8.5.3: run a git network call with up to four attempts total,
/// waiting `waits[0]` / `waits[1]` / `waits[2]` before attempts 2, 3 and 4,
/// with the same semantics as `run_fj_read_retrying`: a failed
/// attempt is a completed process with a non-zero exit, retried on the exit
/// status alone, never by classifying `stderr`'s wording; a spawn error
/// (`attempt` returning `Err`) is never retried, since it cannot be
/// transient the way a completed process can; the wait is spent through
/// [`crate::blocking::in_place`]. `op` names the git subcommand
/// for the log line only. `url_secrets` are the token-bearing URL's known
/// secrets (see [`url_secrets`]): git echoes a token-bearing URL in its own
/// messages, so the logged stderr tail goes through
/// [`crate::forge_log::redact`] with them, exactly as [`git_error`] redacts
/// stderr for the final error. Only the last attempt's output is returned;
/// the caller converts it to its own error exactly as it did before this
/// call could retry.
pub fn retry_git_network<O: GitAttemptOutput>(
    op: &str,
    url_secrets: &[String],
    waits: &[Duration; 3],
    mut attempt: impl FnMut() -> Result<O>,
) -> Result<O> {
    let mut out = attempt()?;
    for (idx, wait) in waits.iter().enumerate() {
        if out.git_ok() {
            return Ok(out);
        }
        let attempt_no = idx as u32 + 1;
        warn!(
            op,
            attempt = attempt_no,
            stderr = %crate::forge_log::redact(stderr_tail(out.git_stderr()), url_secrets),
            "git network call failed; retrying"
        );
        if !wait.is_zero() {
            crate::blocking::in_place(|| std::thread::sleep(*wait));
        }
        out = attempt()?;
        if out.git_ok() {
            info!(
                op,
                attempt = attempt_no + 1,
                "git network call succeeded after a retry"
            );
        }
    }
    Ok(out)
}

/// SPEC-8.5.1 through SPEC-8.5.3: shallow-clone `url` into `workdir`, pinning `branch` when given.
///
/// Captures git's output instead of letting it inherit the daemon's
/// stderr, so a failure reports WHY. Before this every clone site reported only
/// `git clone exited 128`, which in a container is indistinguishable between a
/// missing credential, an unknown host and a deleted branch, and diagnosing the
/// real one needed a hand-run `git clone` inside the container.
///
/// The URL is token-bearing (see [`Forge::clone_url`]), and git echoes it in its
/// own messages, so the captured text goes through [`crate::forge_log::redact`]
/// with the URL's userinfo passed as a known secret. The URL itself never enters
/// the error: the reason string is persisted to `run_events` and can reach a
/// YouTrack comment.
///
/// `--single-branch --branch <branch>` (or, unpinned, `--single-branch` on
/// whatever the remote's default is) configures `remote.origin.fetch` to
/// cover only that one branch: a later `git fetch origin
/// <other-branch>` naming any other ref by its bare name does not match that
/// refspec and writes `FETCH_HEAD` only, creating no
/// `refs/remotes/origin/<other-branch>`. `CliBackend::fetch_branch`
/// (`src/provider/cli.rs`) and `restore_default_branch_refs` below both name
/// their destination tracking ref explicitly for exactly this reason; a new
/// fetch call site in a single-branch workdir must do the same.
pub fn shallow_clone(
    url: &str,
    branch: Option<&str>,
    workdir: &std::path::Path,
    depth: u32,
) -> Result<()> {
    shallow_clone_retrying(url, branch, workdir, depth, &GIT_NETWORK_RETRY_WAITS)
}

/// Fetch `head` and `base` with their full history into a shallow clone, so
/// the merge base of the two branches is present for a conflict-resolution
/// merge. Both land in an explicit `refs/remotes/origin/<branch>`,
/// as a single-branch clone's refspec would otherwise write `FETCH_HEAD` only.
/// `--depth` at git's maximum works on a shallow and on an
/// already complete clone, where `--unshallow` would fail.
pub fn deepen_for_merge(
    url: &str,
    workdir: &std::path::Path,
    head: &str,
    base: &str,
) -> Result<()> {
    deepen_for_merge_retrying(url, workdir, head, base, &GIT_NETWORK_RETRY_WAITS)
}

fn deepen_for_merge_retrying(
    url: &str,
    workdir: &std::path::Path,
    head: &str,
    base: &str,
    waits: &[Duration; 3],
) -> Result<()> {
    let secrets = url_secrets(url);
    let head_spec = format!("+refs/heads/{head}:refs/remotes/origin/{head}");
    let base_spec = format!("+refs/heads/{base}:refs/remotes/origin/{base}");
    let out = retry_git_network("fetch full history", &secrets, waits, || {
        Ok(authed_git_command(Some(workdir), Some(url))
            .arg("fetch")
            .arg("--depth")
            .arg("2147483647")
            .arg("origin")
            .arg(&head_spec)
            .arg(&base_spec)
            .output()?)
    })?;
    if !out.status.success() {
        return Err(git_error("fetch full history", &out, Some(url)));
    }
    scrub_workdir_credentials(url, workdir)?;
    Ok(())
}

/// Same as [`shallow_clone`], with the retry wait schedule as a parameter
/// (tests pass an all-zero schedule).
///
/// A retry must start from an absent target directory (a half-written clone
/// left at `workdir` by the failed attempt makes the retry's `git clone`
/// fail with "already exists and is not an empty directory" instead of
/// retrying the same operation), so every attempt after the first removes
/// whatever is at `workdir` first; a removal failure fails loudly rather than
/// attempting a clone into a directory it could not clear.
fn shallow_clone_retrying(
    url: &str,
    branch: Option<&str>,
    workdir: &std::path::Path,
    depth: u32,
    waits: &[Duration; 3],
) -> Result<()> {
    let secrets = url_secrets(url);
    let mut first = true;
    let out = retry_git_network("clone", &secrets, waits, || {
        if first {
            first = false;
        } else if workdir.exists() {
            std::fs::remove_dir_all(workdir)?;
        }
        let mut cmd = authed_git_command(None, Some(url));
        // A detached auto-maintenance repack would race the push and the
        // workdir removal; an ephemeral clone never benefits from it.
        cmd.arg("clone")
            .arg("--config")
            .arg("maintenance.auto=false");
        if let Some(b) = branch {
            cmd.arg("--branch").arg(b);
        }
        Ok(cmd
            .arg("--depth")
            .arg(depth.to_string())
            .arg(strip_userinfo(url))
            .arg(workdir)
            .output()?)
    })?;
    if !out.status.success() {
        return Err(git_error("clone", &out, Some(url)));
    }
    if let Some(pinned) = branch {
        restore_default_branch_refs_retrying(url, pinned, workdir, depth, waits)?;
    }
    fetch_tags_retrying(url, workdir, waits)?;
    init_submodules_retrying(url, workdir, waits)?;
    scrub_workdir_credentials(url, workdir)?;
    Ok(())
}

/// Fetch every tag the remote has into a shallow clone, at `--depth 1` so this
/// never pulls the full history a repo's tags might otherwise drag in.
///
/// `git clone --depth N` implies `--single-branch`, which also caps which tags
/// come along to only those reachable within the depth window: a repo whose
/// oldest `v*` tag is older than that window ends up with a clone that has
/// NO tags at all. A repo guard that reads tags (a release-window check, a
/// changelog, `git describe`) then fails in the runner's clone while passing
/// on a developer's full clone, a false negative that blocks every push.
/// `--tags` fetches every tag unconditionally, overwriting any
/// that the clone itself already carried. An explicit `refs/tags/*:refs/tags/*`
/// refspec was tried first and rejected: combined with `--depth`, git exits 1
/// with no stderr at all on a remote with zero tags (verified against git
/// 2.51.0), which would fail loudly on the common case of a tagless repo;
/// `--tags` with no refspec has no such failure mode.
fn fetch_tags_retrying(url: &str, workdir: &std::path::Path, waits: &[Duration; 3]) -> Result<()> {
    let secrets = url_secrets(url);
    let out = retry_git_network("fetch tags", &secrets, waits, || {
        Ok(authed_git_command(Some(workdir), Some(url))
            .arg("fetch")
            .arg("--depth")
            .arg("1")
            .arg("--tags")
            .arg("origin")
            .output()?)
    })?;
    if !out.status.success() {
        return Err(git_error("fetch tags", &out, Some(url)));
    }
    Ok(())
}

/// Check out every submodule the clone pinned, when the repo has any.
///
/// A repo that vendors its task runner as a submodule (for example `common`,
/// pulled in via a task-runner import) is otherwise cloned with an empty
/// submodule directory, and the repo's own configured check command fails on
/// the agent's very first call. Skipped silently when there is no
/// `.gitmodules`, so a repo with none behaves exactly as before. `--depth 1`
/// assumes the pinned submodule commit is reachable from the submodule's
/// default branch tip, matching the shallow top-level clone.
///
/// `protocol.file.allow=always` only widens what a LOCAL `file://` submodule
/// may do (git otherwise refuses to follow one from an untrusted superproject,
/// CVE-2022-39253); every real submodule here is fetched over the same
/// `https`/`ssh` host as the superproject, which this never restricts.
///
/// A submodule fetch failure is a clone failure: it surfaces through the same
/// [`git_error`] path as every other git failure in this module, with
/// redacted stderr, never a warning followed by a half-populated tree.
fn init_submodules_retrying(
    url: &str,
    workdir: &std::path::Path,
    waits: &[Duration; 3],
) -> Result<()> {
    if !workdir.join(".gitmodules").is_file() {
        return Ok(());
    }
    let secrets = url_secrets(url);
    let out = retry_git_network("submodule update", &secrets, waits, || {
        Ok(authed_git_command(Some(workdir), Some(url))
            .arg("-c")
            .arg("protocol.file.allow=always")
            .arg("submodule")
            .arg("update")
            .arg("--init")
            .arg("--recursive")
            .arg("--depth")
            .arg("1")
            .output()?)
    })?;
    if !out.status.success() {
        return Err(git_error("submodule update", &out, Some(url)));
    }
    Ok(())
}

/// A pinned-branch clone (`--branch` implies `--single-branch`)
/// carries only `refs/remotes/origin/<pinned>`, so it has no
/// `refs/remotes/origin/HEAD` and no `refs/remotes/origin/<default>`. That
/// breaks every base-branch lookup a resumed-PR workdir needs
/// (`CliBackend::resolve_feature_branch`, `GithubForge::detect_base`), because
/// there is nothing for `origin/HEAD` to resolve to. This fetches the
/// remote's actual default branch (never assumed) and restores
/// `origin/HEAD`, so a pinned clone ends up with the same base refs as a
/// default-branch clone.
/// SPEC-8.5.1 through SPEC-8.5.3: restore real `origin/HEAD` tracking refs after a pinned shallow
/// clone.
fn restore_default_branch_refs_retrying(
    url: &str,
    pinned: &str,
    workdir: &std::path::Path,
    depth: u32,
    waits: &[Duration; 3],
) -> Result<()> {
    let secrets = url_secrets(url);
    let out = retry_git_network("ls-remote", &secrets, waits, || {
        Ok(authed_git_command(None, Some(url))
            .arg("ls-remote")
            .arg("--symref")
            .arg(strip_userinfo(url))
            .arg("HEAD")
            .output()?)
    })?;
    if !out.status.success() {
        return Err(git_error("ls-remote", &out, Some(url)));
    }
    let stdout = String::from_utf8_lossy(&out.stdout);
    let default_branch = stdout
        .lines()
        .find_map(|l| l.strip_prefix("ref: refs/heads/"))
        .and_then(|rest| rest.split_whitespace().next());
    let Some(default_branch) = default_branch else {
        return Err(Error::Other(anyhow::anyhow!(
            "remote has no resolvable default branch: {}",
            crate::forge_log::redact(stdout.trim(), &secrets)
        )));
    };
    let default_branch = default_branch.to_string();

    if default_branch != pinned {
        let refspec = format!("+refs/heads/{default_branch}:refs/remotes/origin/{default_branch}");
        let out = retry_git_network("fetch", &secrets, waits, || {
            Ok(authed_git_command(Some(workdir), Some(url))
                .arg("fetch")
                .arg("--depth")
                .arg(depth.to_string())
                .arg("origin")
                .arg(&refspec)
                .output()?)
        })?;
        if !out.status.success() {
            return Err(git_error("fetch", &out, Some(url)));
        }
    }

    #[cfg(test)]
    let _path_guard = crate::testutil::path_env_lock();
    let out = std::process::Command::new("git")
        .arg("-C")
        .arg(workdir)
        .arg("remote")
        .arg("set-head")
        .arg("origin")
        .arg(&default_branch)
        .output()?;
    if !out.status.success() {
        return Err(git_error("remote set-head", &out, Some(url)));
    }
    Ok(())
}

/// The error for a failed git subprocess: the exit code plus the tail of git's
/// own stderr, redacted.
///
/// Every git call site used to report only an exit code, so `git
/// clone exited 128` and `git push exited 1` were the whole diagnosis for a
/// missing credential, an unknown host, a deleted branch, a rejected
/// non-fast-forward and a protected branch alike. `url` is the token-bearing URL
/// when the command had one, so its credential is masked verbatim on top of the
/// shape-based redaction; the URL itself is never included, because this string
/// is persisted to `run_events` and can reach a YouTrack comment.
/// SPEC-8.6.1 through SPEC-8.6.5: the error for a failed git subprocess, exit code plus a
/// redacted tail of git's own stderr.
pub fn git_error(context: &str, out: &std::process::Output, url: Option<&str>) -> Error {
    let stderr = String::from_utf8_lossy(&out.stderr);
    let stdout = String::from_utf8_lossy(&out.stdout);
    let secrets = url.map(url_secrets).unwrap_or_default();
    let detail = clone_error_tail(&crate::forge_log::redact(stderr.trim(), &secrets));
    let detail = append_stdout_tail(&detail, &stdout, &secrets);
    Error::Other(anyhow::anyhow!(
        "git {context} exited {}{}",
        out.status.code().unwrap_or(-1),
        if detail.is_empty() {
            String::new()
        } else {
            format!(": {detail}")
        }
    ))
}

/// The most stdout lines a failed call's error text carries.
const STDOUT_TAIL_MAX_LINES: usize = 40;

/// The most stdout bytes a failed call's error text carries.
const STDOUT_TAIL_MAX_BYTES: usize = 4000;

/// Append a bounded, redacted tail of a failed call's `stdout` to its error text.
/// A `pre-push` hook writes its test report to stdout, which git
/// does not fold into stderr, so a stderr-only message names no failing test.
/// `stderr` and `stdout` are both run through [`strip_terminal_escapes`]
/// first, so `just`'s ANSI colour/cursor codes and other control
/// bytes never reach the bound, the stored tail, or a comment; the bound is
/// then applied to the already-stripped text so it counts visible
/// characters, not escape bytes. The tail is the last
/// [`STDOUT_TAIL_MAX_LINES`] lines and at most [`STDOUT_TAIL_MAX_BYTES`]
/// bytes, redacted with `secrets` before it is cut so a credential straddling
/// the cut is never half-shown. Empty stdout returns `stderr` unchanged
/// (still stripped).
/// SPEC-8.6.1 through SPEC-8.6.5: append a bounded, redacted, escape-stripped stdout tail to a
/// failed call's error text.
pub(crate) fn append_stdout_tail(stderr: &str, stdout: &str, secrets: &[String]) -> String {
    let stderr = strip_terminal_escapes(stderr);
    let stdout = strip_terminal_escapes(stdout.trim());
    if stdout.is_empty() {
        return stderr;
    }
    let redacted = crate::forge_log::redact(&stdout, secrets);
    let lines: Vec<&str> = redacted.lines().collect();
    let by_lines = lines[lines.len().saturating_sub(STDOUT_TAIL_MAX_LINES)..].join("\n");
    let mut start = by_lines.len().saturating_sub(STDOUT_TAIL_MAX_BYTES);
    while !by_lines.is_char_boundary(start) {
        start += 1;
    }
    let tail = by_lines[start..].trim();
    let stderr = crate::forge_log::redact(&stderr, secrets);
    if stderr.is_empty() {
        format!("--- stdout ---\n{tail}")
    } else {
        format!("{stderr}\n--- stdout ---\n{tail}")
    }
}

/// SPEC-8.6.1 through SPEC-8.6.5: strip terminal escape sequences and raw control bytes from
/// captured command text, so `just` and the tools it runs never
/// leave ANSI colour/cursor codes or other control characters in a stored
/// tail or a comment. Removes every ESC (`0x1B`)-introduced sequence: CSI
/// (`ESC [ ... <final byte 0x40-0x7E>`), OSC (`ESC ] ... ` terminated by BEL
/// or `ESC \`), and any other two-character `ESC <byte>` sequence; and every
/// remaining control character (as [`char::is_control`] defines it) except
/// newline and tab, which are kept so the text's line structure survives.
pub(crate) fn strip_terminal_escapes(input: &str) -> String {
    let chars: Vec<char> = input.chars().collect();
    let mut out = String::with_capacity(input.len());
    let mut i = 0;
    while i < chars.len() {
        if chars[i] == '\u{1b}' {
            match chars.get(i + 1) {
                Some('[') => {
                    let mut j = i + 2;
                    while j < chars.len() && !('\u{40}'..='\u{7e}').contains(&chars[j]) {
                        j += 1;
                    }
                    i = (j + 1).min(chars.len());
                }
                Some(']') => {
                    let mut j = i + 2;
                    loop {
                        if j >= chars.len() {
                            break;
                        }
                        if chars[j] == '\u{07}' {
                            j += 1;
                            break;
                        }
                        if chars[j] == '\u{1b}' && chars.get(j + 1) == Some(&'\\') {
                            j += 2;
                            break;
                        }
                        j += 1;
                    }
                    i = j.min(chars.len());
                }
                Some(_) => i += 2,
                None => i += 1,
            }
            continue;
        }
        let c = chars[i];
        if c == '\n' || c == '\t' || !c.is_control() {
            out.push(c);
        }
        i += 1;
    }
    out
}

/// The longest run of consecutive backticks in `text`.
fn longest_backtick_run(text: &str) -> usize {
    let mut longest = 0;
    let mut current = 0;
    for c in text.chars() {
        if c == '`' {
            current += 1;
            longest = longest.max(current);
        } else {
            current = 0;
        }
    }
    longest
}

/// SPEC-8.6.1 through SPEC-8.6.5: fence `text` (optionally tagged `lang`) in a Markdown code
/// block, choosing a backtick run strictly longer than any run already
/// inside `text` (at least 3) so untrusted captured command text can never
/// close the fence early and spill out of the block.
pub(crate) fn fenced_block(lang: &str, text: &str) -> String {
    let fence = "`".repeat((longest_backtick_run(text) + 1).max(3));
    format!("{fence}{lang}\n{text}\n{fence}")
}

/// The credential inside a clone URL's userinfo (`https://user:TOKEN@host/...`),
/// so it can be masked verbatim wherever git echoed it. Both halves are returned:
/// the password is the secret, and the whole `user:pass` pair is masked too in
/// case git printed it unsplit.
pub(crate) fn url_secrets(url: &str) -> Vec<String> {
    let Some(rest) = url.split_once("//").map(|(_, r)| r) else {
        return Vec::new();
    };
    let Some((userinfo, _)) = rest.split_once('@') else {
        return Vec::new();
    };
    let mut out = vec![userinfo.to_string()];
    if let Some((_, pass)) = userinfo.split_once(':') {
        out.push(pass.to_string());
    }
    out
}

/// Keep the last few lines of git's stderr: the cause is at the end, and the
/// banner above it ("Cloning into ...") is noise in a failure reason that lands
/// on an action page.
fn clone_error_tail(stderr: &str) -> String {
    stderr
        .lines()
        .map(str::trim)
        // "Cloning into '<path>'..." is git's progress banner, not a cause, and
        // it carries the workdir path into a message an operator reads.
        .filter(|l| !l.is_empty() && !l.starts_with("Cloning into"))
        .rev()
        .take(3)
        .collect::<Vec<_>>()
        .into_iter()
        .rev()
        .collect::<Vec<_>>()
        .join("; ")
}

/// SPEC-8.2.1 through SPEC-8.2.4: resolve a usable [`Backend`] from `priority`, walking the list in order and
/// returning the first backend that probes successfully. Errors
/// [`Error::NoBackend`] (listing every attempt) when none is usable, e.g. when
/// `yt` / `fj` are absent from `PATH`.
///
/// Uses the real [`ProcessRunner`]; tests drive [`resolve_with`] with a stub.
pub fn resolve(priority: &[BackendKind]) -> Result<Box<dyn Backend>> {
    resolve_with(priority, Arc::new(ProcessRunner::new()))
}

/// [`resolve`] with an injectable [`CommandRunner`], so the factory's
/// priority-walk and the "no usable backend" path can be unit-tested without
/// touching real binaries.
pub fn resolve_with(
    priority: &[BackendKind],
    runner: Arc<dyn CommandRunner>,
) -> Result<Box<dyn Backend>> {
    let mut tried: Vec<String> = Vec::new();
    for kind in priority {
        match kind {
            BackendKind::Cli => {
                let backend = CliBackend::new(runner.clone());
                match backend.probe() {
                    Ok(()) => return Ok(Box::new(backend)),
                    Err(e) => tried.push(format!("cli: {e}")),
                }
            }
            // Mcp / Gh resolve the GitHub `Forge` (see [`github`]), not the
            // YouTrack/Forgejo `Backend`; they never appear in this priority list.
            BackendKind::Mcp | BackendKind::Gh => {}
        }
    }
    Err(Error::NoBackend(tried.join("; ")))
}

/// Resolve the [`CommandRunner`] of the first usable backend, walking `priority`
/// and probing exactly as [`resolve`] does. Callers that need to build per-job
/// [`CliBackend`]s with injected credentials use this to obtain a
/// shareable runner instead of an opaque `Box<dyn Backend>`. CLI-only today.
pub fn resolve_runner(priority: &[BackendKind]) -> Result<Arc<dyn CommandRunner>> {
    resolve_runner_with(priority, Arc::new(ProcessRunner::new()))
}

/// [`resolve_runner`] with an injectable runner (tests).
pub fn resolve_runner_with(
    priority: &[BackendKind],
    runner: Arc<dyn CommandRunner>,
) -> Result<Arc<dyn CommandRunner>> {
    let mut tried: Vec<String> = Vec::new();
    for kind in priority {
        match kind {
            BackendKind::Cli => {
                let backend = CliBackend::new(runner.clone());
                match backend.probe() {
                    Ok(()) => return Ok(runner),
                    Err(e) => tried.push(format!("cli: {e}")),
                }
            }
            BackendKind::Mcp | BackendKind::Gh => {}
        }
    }
    Err(Error::NoBackend(tried.join("; ")))
}

/// Routes every [`crate::forge_log::ActionLogClient`] /
/// [`crate::forge_log::ActionRunsClient`] / [`crate::forge_log::RepoFileClient`]
/// call to `gh` ([`GhForgeReads`]) for a GitHub host (`github.com` or a
/// configured GHE host, [`is_github_host`]) and to `fj` ([`FjForgeReads`]) for
/// everything else, mirroring the per-host `Forge` dispatch
/// `resolve_automerge_forge` (`src/web/webhooks.rs`) already uses. Built once
/// per daemon lifetime - `AnalysisClassifier` and the webhook failure-log
/// fetch each hold one shared client across every webhook source - so the
/// `host` argument on each call, not a per-source config lookup, decides
/// which client answers.
/// SPEC-3.5.1 through SPEC-3.5.18: per-host dispatch to `fj` vs `gh` readers for CI-failure analysis.
pub struct HostRoutedForgeReads {
    fj: Arc<dyn crate::forge_log::ForgeReads>,
    gh: Arc<dyn crate::forge_log::ForgeReads>,
    gh_hosts: Vec<String>,
}

impl HostRoutedForgeReads {
    pub fn new(
        fj: Arc<dyn crate::forge_log::ForgeReads>,
        gh: Arc<dyn crate::forge_log::ForgeReads>,
        gh_hosts: Vec<String>,
    ) -> Self {
        Self { fj, gh, gh_hosts }
    }

    fn pick(&self, host: &str) -> &Arc<dyn crate::forge_log::ForgeReads> {
        if is_github_host(host, &self.gh_hosts) {
            &self.gh
        } else {
            &self.fj
        }
    }
}

impl crate::forge_log::ActionLogClient for HostRoutedForgeReads {
    fn run_logs(
        &self,
        host: &str,
        repo: &str,
        run_number: i64,
        token: Option<&str>,
    ) -> crate::forge_log::RunLogsOutcome {
        self.pick(host).run_logs(host, repo, run_number, token)
    }
}

impl crate::forge_log::ActionRunsClient for HostRoutedForgeReads {
    fn list_runs(
        &self,
        host: &str,
        repo: &str,
        max_pages: u32,
        token: Option<&str>,
    ) -> crate::forge_log::RunsListOutcome {
        self.pick(host).list_runs(host, repo, max_pages, token)
    }

    fn run_timing(
        &self,
        host: &str,
        repo: &str,
        run_number: i64,
        token: Option<&str>,
    ) -> std::result::Result<crate::forge_log::RunTiming, String> {
        self.pick(host).run_timing(host, repo, run_number, token)
    }
}

impl crate::forge_log::RepoFileClient for HostRoutedForgeReads {
    fn read_file(
        &self,
        host: &str,
        repo: &str,
        path: &str,
        git_ref: &str,
        token: Option<&str>,
    ) -> std::result::Result<String, String> {
        self.pick(host).read_file(host, repo, path, git_ref, token)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::forge_log::ActionLogClient;
    use cli::testutil::StubRunner;

    /// Zero-delay retry schedule so a test that exercises a failing git
    /// network call does not actually wait out the real schedule.
    const NO_WAIT: [Duration; 3] = [Duration::ZERO, Duration::ZERO, Duration::ZERO];

    /// Acceptance: a resolvable token-bearing URL puts the
    /// credential ONLY in the built [`std::process::Command`]'s environment,
    /// never in its args, and the args are exactly the clearing `-c
    /// credential.helper=` pair, with no userinfo anywhere in them.
    #[test]
    fn authed_git_command_carries_the_credential_only_in_env_never_in_args() {
        let token = crate::testutil::random_secret();
        let cmd = authed_git_command(
            None,
            Some(&format!("https://user:{token}@example.invalid/o/r.git")),
        );
        let args: Vec<String> = cmd
            .get_args()
            .map(|a| a.to_string_lossy().into_owned())
            .collect();
        for a in &args {
            assert!(!a.contains(&token), "token leaked into args: {a}");
            assert!(!a.contains("user:"), "userinfo leaked into args: {a}");
        }
        assert_eq!(args, credential_helper_args().to_vec());
        let envs: std::collections::HashMap<String, String> = cmd
            .get_envs()
            .filter_map(|(k, v)| {
                v.map(|v| {
                    (
                        k.to_string_lossy().into_owned(),
                        v.to_string_lossy().into_owned(),
                    )
                })
            })
            .collect();
        assert_eq!(
            envs.get(GIT_CRED_USER_ENV).map(String::as_str),
            Some("user")
        );
        assert_eq!(
            envs.get(GIT_CRED_PASS_ENV).map(String::as_str),
            Some(token.as_str())
        );
    }

    /// A URL with no userinfo resolves no credential: no helper args, no
    /// credential env vars, so a call site with nothing to authenticate runs
    /// exactly like a plain `git` invocation.
    #[test]
    fn authed_git_command_with_no_credential_adds_nothing() {
        let cmd = authed_git_command(None, None);
        assert_eq!(cmd.get_args().count(), 0);
        assert_eq!(cmd.get_envs().count(), 0);
    }

    #[test]
    fn validate_pr_subject_rejects_empty() {
        let err = validate_pr_subject("", "feat/x").unwrap_err().to_string();
        assert!(err.contains("feat/x"), "{err}");
    }

    #[test]
    fn validate_pr_subject_rejects_template_heading() {
        let err = validate_pr_subject("## Summary", "feat/x")
            .unwrap_err()
            .to_string();
        assert!(err.contains("feat/x"), "{err}");
        assert!(err.contains("## Summary"), "{err}");
    }

    #[test]
    fn validate_pr_subject_rejects_bare_issue_reference() {
        let err = validate_pr_subject("#KEY-1", "feat/x")
            .unwrap_err()
            .to_string();
        assert!(err.contains("#KEY-1"), "{err}");
    }

    #[test]
    fn validate_pr_subject_accepts_a_real_subject() {
        validate_pr_subject("Pin base image digests", "feat/x").unwrap();
    }

    #[test]
    fn validate_pr_body_accepts_a_valid_body() {
        let body = "Summary of the change.\n\nMore detail.\n\n#PROJ-1";
        validate_pr_body(body, "feat/x").unwrap();
    }

    #[test]
    fn validate_pr_body_rejects_closes_then_the_id() {
        let body = "Summary of the change.\n\nCloses\n#PROJ-1";
        let err = validate_pr_body(body, "feat/x").unwrap_err().to_string();
        assert!(err.contains("Closes"), "{err}");
    }

    #[test]
    fn validate_pr_body_accepts_an_attribution_trailer_below_the_id() {
        let body =
            "Summary of the change.\n\n#PROJ-1\n\nCo-Authored-By: Claude <noreply@anthropic.com>";
        validate_pr_body(body, "feat/x").unwrap();
    }

    #[test]
    fn validate_pr_body_rejects_a_trailer_on_the_line_above_the_id() {
        // The trailer and the id form one block, so the last
        // block is not all bare references.
        let body =
            "Summary of the change.\n\nCo-Authored-By: Claude <noreply@anthropic.com>\n#PROJ-1";
        let err = validate_pr_body(body, "feat/x").unwrap_err().to_string();
        assert!(err.contains("Co-Authored-By: Claude"), "{err}");
    }

    #[test]
    fn validate_pr_body_rejects_text_after_the_id() {
        let body = "Summary of the change.\n\n#PROJ-1 and also #PROJ-2";
        let err = validate_pr_body(body, "feat/x").unwrap_err().to_string();
        assert!(err.contains("#PROJ-1 and also #PROJ-2"), "{err}");
    }

    /// SPEC-8.7.2: a body with no issue-reference block is valid.
    /// SPEC-8.7.6: the key block is appended above a trailer, never duplicated.
    #[test]
    fn ensure_key_block_appends_adds_and_never_duplicates() {
        let trailer = "Co-Authored-By: Claude <noreply@anthropic.com>";
        assert_eq!(
            ensure_key_block("Summary.", "PROJ-1"),
            "Summary.\n\n#PROJ-1"
        );
        assert_eq!(
            ensure_key_block(&format!("Summary.\n\n{trailer}"), "PROJ-1"),
            format!("Summary.\n\n#PROJ-1\n\n{trailer}")
        );
        assert_eq!(
            ensure_key_block("Summary.\n\n#PROJ-1", "PROJ-1"),
            "Summary.\n\n#PROJ-1"
        );
        assert_eq!(
            ensure_key_block("Summary.\n\n#PROJ-2", "PROJ-1"),
            "Summary.\n\n#PROJ-2\n#PROJ-1"
        );
        let once = ensure_key_block("Summary.", "PROJ-1");
        assert_eq!(ensure_key_block(&once, "PROJ-1"), once);
        validate_pr_body(&ensure_key_block("Summary.", "PROJ-1"), "feat/x").unwrap();
    }

    fn managed(write: bool, criteria: Option<Vec<&str>>) -> SystemRefs {
        SystemRefs::Managed {
            issue_key: "PROJ-1".into(),
            write,
            ac_criteria: criteria.map(|c| c.into_iter().map(String::from).collect()),
        }
    }

    #[test]
    fn runner_blocks_list_the_criteria_with_the_agents_state_above_the_key() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join(crate::ac_checklist::AC_CHECKLIST_FILE),
            "- [x] one\n- [ ] two\n- [x] extra work\n",
        )
        .unwrap();
        let body = with_runner_blocks(
            &managed(true, Some(vec!["one", "two"])),
            "## Summary\n\nDone.".to_string(),
            dir.path(),
        );
        assert_eq!(
            body,
            "## Summary\n\nDone.\n\n## Acceptance criteria\n\n- [x] one\n- [ ] two\n- [x] extra work\n\n#PROJ-1"
        );
        validate_pr_body(&body, "feat/x").unwrap();
    }

    #[test]
    fn runner_blocks_write_no_checklist_without_criteria() {
        let dir = tempfile::tempdir().unwrap();
        let body = with_runner_blocks(&managed(false, None), "Done.".to_string(), dir.path());
        assert_eq!(body, "Done.");
    }

    #[test]
    fn runner_blocks_list_the_criteria_unchecked_for_a_missing_or_unusable_file() {
        let dir = tempfile::tempdir().unwrap();
        let refs = managed(false, Some(vec!["one"]));
        let want = "Done.\n\n## Acceptance criteria\n\n- [ ] one";
        assert_eq!(
            with_runner_blocks(&refs, "Done.".to_string(), dir.path()),
            want
        );
        std::fs::write(
            dir.path().join(crate::ac_checklist::AC_CHECKLIST_FILE),
            "no task lines here",
        )
        .unwrap();
        assert_eq!(
            with_runner_blocks(&refs, "Done.".to_string(), dir.path()),
            want
        );
    }

    #[test]
    fn runner_blocks_are_stable_on_a_rerun_and_follow_a_changed_issue() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join(crate::ac_checklist::AC_CHECKLIST_FILE),
            "- [x] one\n",
        )
        .unwrap();
        let refs = managed(true, Some(vec!["one", "two"]));
        let first = with_runner_blocks(&refs, "Done.".to_string(), dir.path());
        assert_eq!(with_runner_blocks(&refs, first.clone(), dir.path()), first);
        let changed = managed(true, Some(vec!["one", "three"]));
        let next = with_runner_blocks(&changed, first, dir.path());
        assert!(
            next.contains("- [ ] three") && !next.contains("two"),
            "{next}"
        );
        assert_eq!(next.matches("#PROJ-1").count(), 1, "{next}");
    }

    #[test]
    fn system_refs_key_to_append_only_when_managed_and_written() {
        assert_eq!(SystemRefs::Unmanaged.key_to_append(), None);
        let off = SystemRefs::Managed {
            issue_key: "PROJ-1".into(),
            write: false,
            ac_criteria: None,
        };
        assert_eq!(off.key_to_append(), None);
        let on = SystemRefs::Managed {
            issue_key: "PROJ-1".into(),
            write: true,
            ac_criteria: None,
        };
        assert_eq!(on.key_to_append(), Some("PROJ-1"));
    }

    #[test]
    fn validate_pr_body_accepts_a_body_with_no_reference_block() {
        validate_pr_body(
            "Summary of the change.\n\n## Verification\n\nChecked.",
            "feat/x",
        )
        .unwrap();
        validate_pr_body(
            "Summary.\n\nCo-Authored-By: Claude <noreply@anthropic.com>",
            "feat/x",
        )
        .unwrap();
    }

    /// SPEC-8.7.2: a bare reference outside the last block is rejected.
    #[test]
    fn validate_pr_body_rejects_a_bare_reference_outside_the_last_block() {
        let body = "Summary.\n\n#PROJ-1\n\nMore text after it.";
        let err = validate_pr_body(body, "feat/x").unwrap_err().to_string();
        assert!(err.contains("#PROJ-1"), "{err}");
    }

    #[test]
    fn validate_pr_body_accepts_several_ids_one_per_line() {
        let body = "Summary of the change.\n\n#PROJ-1\n#PROJ-2";
        validate_pr_body(body, "feat/x").unwrap();
    }

    #[test]
    fn bare_issue_key_finds_trailing_reference() {
        let body = "Add the push-comment module.\n\nSome body text.\n\n#PROJ-447";
        assert_eq!(bare_issue_key(body), Some("PROJ-447".to_string()));
    }

    #[test]
    fn bare_issue_key_finds_reference_among_other_tokens() {
        let body = "See #NOTAKEY and also #PROJ-447 for details.";
        assert_eq!(bare_issue_key(body), Some("PROJ-447".to_string()));
    }

    #[test]
    fn bare_issue_key_none_when_absent() {
        assert_eq!(bare_issue_key("no issue reference here"), None);
    }

    #[test]
    fn bare_issue_key_rejects_lowercase_letters() {
        assert_eq!(bare_issue_key("#proj-447"), None);
    }

    #[test]
    fn bare_issue_key_rejects_non_numeric_suffix() {
        assert_eq!(bare_issue_key("#CLAUDE-abc"), None);
    }

    #[test]
    fn scan_tracker_keys_empty_text_finds_nothing() {
        assert_eq!(scan_tracker_keys(""), Vec::<String>::new());
    }

    #[test]
    fn scan_tracker_keys_rejects_lowercase_and_no_trailing_digits() {
        assert_eq!(
            scan_tracker_keys("sf-123 and DASH- and nothing else"),
            Vec::<String>::new()
        );
    }

    #[test]
    fn scan_tracker_keys_matches_without_a_hash_prefix() {
        assert_eq!(scan_tracker_keys("(WEB-1)"), vec!["WEB-1".to_string()]);
    }

    #[test]
    fn scan_tracker_keys_finds_every_key_in_order_deduplicated() {
        let text = "fix/PROJ-470-repo-tracker-refs mentions PROJ-470 again and also SX-9";
        assert_eq!(
            scan_tracker_keys(text),
            vec!["PROJ-470".to_string(), "SX-9".to_string()]
        );
    }

    #[test]
    fn scan_tracker_keys_respects_alphanumeric_boundaries() {
        // A digit or letter glued to either side means the candidate is part
        // of a larger token, not a standalone key, so it is rejected.
        assert_eq!(
            scan_tracker_keys("v1PROJ-470 PROJ-4700x"),
            Vec::<String>::new()
        );
    }

    /// A failed clone must say WHY. `git clone exited 128` alone is
    /// the same message for a missing credential, an unknown host and a deleted
    /// branch, and diagnosing the real one cost a hand-run clone in the
    /// container.
    #[test]
    fn a_failed_clone_reports_gits_own_reason() {
        let tmp = tempfile::tempdir().unwrap();
        let err = shallow_clone_retrying(
            "/nonexistent/repo.git",
            None,
            &tmp.path().join("out"),
            50,
            &NO_WAIT,
        )
        .unwrap_err()
        .to_string();
        assert!(err.contains("git clone exited"), "{err}");
        assert!(
            err.to_lowercase().contains("repository")
                || err.to_lowercase().contains("does not exist"),
            "the reason git printed must survive into the error: {err}"
        );
    }

    /// The clone URL carries a token, git echoes it, and the reason string is
    /// persisted to `run_events` and can reach a YouTrack comment. Neither the
    /// token nor the URL may appear.
    #[test]
    fn a_failed_clone_never_leaks_the_url_credential() {
        let tmp = tempfile::tempdir().unwrap();
        let token = "abcdef0123456789abcdef0123456789";
        let url = format!("https://oauth2:{token}@127.0.0.1:1/owner/repo.git");
        let err = shallow_clone_retrying(&url, None, &tmp.path().join("out"), 50, &NO_WAIT)
            .unwrap_err()
            .to_string();
        assert!(
            !err.contains(token),
            "the token must not survive redaction: {err}"
        );
        assert!(
            !err.contains("oauth2:"),
            "the userinfo must not survive redaction: {err}"
        );
    }

    /// The key must land in the clone's own config, so every later
    /// git command in the workdir (runner and agent) skips auto-maintenance.
    #[test]
    fn a_clone_disables_auto_maintenance() {
        let tmp = tempfile::tempdir().unwrap();
        let origin = tmp.path().join("origin");
        std::fs::create_dir_all(&origin).unwrap();
        std::fs::write(origin.join("f.txt"), "x").unwrap();
        for args in [
            vec!["init", "-q"],
            vec!["add", "."],
            vec![
                "-c",
                "user.name=t",
                "-c",
                "user.email=t@t.example",
                "commit",
                "-q",
                "-m",
                "init",
            ],
        ] {
            let out = std::process::Command::new("git")
                .arg("-C")
                .arg(&origin)
                .args(&args)
                .output()
                .unwrap();
            assert!(
                out.status.success(),
                "git {args:?}: {}",
                String::from_utf8_lossy(&out.stderr)
            );
        }
        let clone = tmp.path().join("clone");
        let url = format!("file://{}", origin.display());
        shallow_clone(&url, None, &clone, 50).unwrap();

        let out = std::process::Command::new("git")
            .arg("-C")
            .arg(&clone)
            .args(["config", "--local", "--get", "maintenance.auto"])
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "maintenance.auto must be set in the clone: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        assert_eq!(String::from_utf8_lossy(&out.stdout).trim(), "false");
    }

    /// The userinfo is pulled out of every URL shape the forge can produce, so
    /// redaction has the verbatim secret to mask and does not rely on shape
    /// heuristics alone.
    #[test]
    fn url_secrets_extracts_the_credential() {
        assert_eq!(
            url_secrets("https://oauth2:tok@host/owner/repo.git"),
            vec!["oauth2:tok".to_string(), "tok".to_string()]
        );
        assert_eq!(
            url_secrets("https://tok@host/owner/repo.git"),
            vec!["tok".to_string()]
        );
        assert!(url_secrets("https://host/owner/repo.git").is_empty());
        assert!(url_secrets("/local/path.git").is_empty());
    }

    #[test]
    fn append_stdout_tail_is_a_no_op_for_empty_stdout() {
        assert_eq!(append_stdout_tail("boom", "", &[]), "boom");
        assert_eq!(append_stdout_tail("boom", " \n ", &[]), "boom");
    }

    #[test]
    fn append_stdout_tail_keeps_only_the_last_forty_lines() {
        let stdout: String = (1..=100).map(|n| format!("line {n}\n")).collect();
        let text = append_stdout_tail("e", &stdout, &[]);
        let tail = text.split_once("--- stdout ---\n").unwrap().1;
        assert_eq!(tail.lines().count(), STDOUT_TAIL_MAX_LINES);
        assert!(tail.starts_with("line 61"), "{tail}");
        assert!(tail.ends_with("line 100"), "{tail}");
    }

    /// The byte bound applies on a char boundary, so a multi-byte tail never panics.
    #[test]
    fn append_stdout_tail_bounds_bytes_on_a_char_boundary() {
        let stdout = "e\u{301}".repeat(3000) + "\nlast";
        let text = append_stdout_tail("e", &stdout, &[]);
        let tail = text.split_once("--- stdout ---\n").unwrap().1;
        assert!(tail.len() <= STDOUT_TAIL_MAX_BYTES, "{}", tail.len());
        assert!(tail.ends_with("last"), "{tail}");
    }

    #[test]
    fn append_stdout_tail_redacts_known_secrets_before_cutting() {
        let secret = crate::testutil::random_secret();
        let text = append_stdout_tail(
            "e",
            &format!("x {secret} y\nfailures:"),
            std::slice::from_ref(&secret),
        );
        assert!(!text.contains(&secret), "{text}");
        assert!(text.contains("failures:"), "{text}");
    }

    /// A CSI sequence (`just`'s ANSI colour codes) is stripped
    /// from both the stdout tail and the stderr it is appended to.
    #[test]
    fn append_stdout_tail_strips_csi_escapes() {
        let stdout = "\u{1b}[31mFAILED\u{1b}[0m some::test\n";
        let text = append_stdout_tail("\u{1b}[1merror\u{1b}[0m", stdout, &[]);
        assert!(!text.contains('\u{1b}'), "{text}");
        assert!(text.contains("FAILED some::test"), "{text}");
        assert!(text.contains("error"), "{text}");
    }

    /// An OSC sequence (a terminal title/hyperlink escape) is
    /// stripped whether terminated by BEL or by `ESC \`.
    #[test]
    fn append_stdout_tail_strips_osc_escapes() {
        let bel = "before \u{1b}]0;title\u{07} after\n";
        let st = "before \u{1b}]8;;http://example\u{1b}\\ after\n";
        assert_eq!(strip_terminal_escapes(bel), "before  after\n");
        assert_eq!(strip_terminal_escapes(st), "before  after\n");
    }

    /// A bare control byte (not part of any escape sequence) is
    /// dropped, while newline and tab survive.
    #[test]
    fn append_stdout_tail_strips_bare_control_bytes() {
        let stdout = "line one\x07\nline\ttwo\x0c\n";
        let text = append_stdout_tail("e", stdout, &[]);
        assert!(!text.contains('\u{07}'), "{text}");
        assert!(!text.contains('\u{0c}'), "{text}");
        assert!(text.contains("line one\n"), "{text}");
        assert!(text.contains("line\ttwo"), "{text}");
    }

    /// Escapes are stripped before the byte/line bound is
    /// applied, so a CSI sequence straddling what would otherwise be the
    /// cut point never leaves a dangling half-escape in the tail.
    #[test]
    fn append_stdout_tail_strips_escapes_before_the_byte_cut() {
        let filler = "x".repeat(STDOUT_TAIL_MAX_BYTES - 2);
        let stdout = format!("{filler}\u{1b}[31mTAIL\u{1b}[0m\n");
        let text = append_stdout_tail("e", &stdout, &[]);
        assert!(!text.contains('\u{1b}'), "{text}");
        let tail = text.split_once("--- stdout ---\n").unwrap().1;
        assert!(tail.ends_with("TAIL"), "{tail}");
    }

    /// The fence is longer than any backtick run already inside
    /// the text, so the text can never close it early.
    #[test]
    fn fenced_block_picks_a_fence_longer_than_any_backtick_run_in_the_text() {
        let text = "some output with ``` three backticks and ```` four";
        let block = fenced_block("", text);
        let fence = block.lines().next().unwrap();
        assert_eq!(fence, "`````");
        assert!(block.starts_with("`````\n"), "{block}");
        assert!(block.ends_with("\n`````"), "{block}");
        assert!(block.contains(text), "{block}");
    }

    #[test]
    fn fenced_block_uses_three_backticks_for_plain_text() {
        let block = fenced_block("", "no backticks here");
        assert!(block.starts_with("```\n"), "{block}");
        assert!(block.ends_with("\n```"), "{block}");
    }

    /// A failing `pre-push` hook's report is on git's stdout.
    #[test]
    fn git_error_carries_the_stdout_tail_after_the_stderr_tail() {
        use std::os::unix::process::ExitStatusExt;
        let out = std::process::Output {
            status: std::process::ExitStatus::from_raw(1 << 8),
            stdout: b"running 1 test\nfailures:\n    some::test\n".to_vec(),
            stderr: b"error: failed to push some refs\n".to_vec(),
        };
        let msg = git_error("push", &out, None).to_string();
        assert!(
            msg.contains("exited 1: error: failed to push some refs"),
            "{msg}"
        );
        assert!(
            msg.contains("--- stdout ---\nrunning 1 test\nfailures:\n    some::test"),
            "{msg}"
        );
    }

    /// The tail keeps the cause and drops git's banner, which is what makes the
    /// reason readable on an action page.
    #[test]
    fn the_error_tail_keeps_the_cause_not_the_banner() {
        let stderr = "Cloning into '/tmp/x'...\n\nfatal: could not read Username for 'https://h': terminal prompts disabled\n";
        let tail = clone_error_tail(stderr);
        assert!(tail.contains("could not read Username"), "{tail}");
        assert!(!tail.contains("Cloning into"), "{tail}");
    }

    #[test]
    fn resolve_returns_cli_when_binaries_present() {
        // Both probes succeed -> CLI backend resolves.
        let runner = StubRunner::new().ok("yt", &["--version"], "yt 0.3.0").ok(
            "fj",
            &["--version"],
            "fj 1.0.0",
        );
        let backend = resolve_with(DEFAULT_PRIORITY, Arc::new(runner)).unwrap();
        assert_eq!(backend.name(), "cli");
    }

    #[test]
    fn resolve_errors_clearly_when_yt_absent() {
        // `yt` missing -> probe fails -> no usable backend, message names yt.
        let runner = StubRunner::new().missing("yt");
        // `Box<dyn Backend>` is not Debug, so match rather than `unwrap_err`.
        let err = match resolve_with(DEFAULT_PRIORITY, Arc::new(runner)) {
            Ok(_) => panic!("expected no usable backend"),
            Err(e) => e,
        };
        let msg = err.to_string();
        assert!(msg.contains("no usable provider backend"), "got {msg}");
        assert!(msg.contains("yt"), "got {msg}");
    }

    // ---- a pinned clone still carries origin/HEAD -------------

    /// A real origin repo (over `file://`) whose default branch is
    /// `default_branch`, with one commit on it and a `feat` branch one commit
    /// ahead. Returns the `file://` URL `shallow_clone` can pull from.
    fn origin_with_default_branch(base: &std::path::Path, default_branch: &str) -> String {
        let origin = base.join("origin");
        std::fs::create_dir_all(&origin).unwrap();
        let git_in = |args: &[&str]| {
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
        git_in(&["init", "-q", "-b", default_branch]);
        git_in(&["config", "user.name", "t"]);
        git_in(&["config", "user.email", "t@t.example"]);
        std::fs::write(origin.join("f.txt"), "x").unwrap();
        git_in(&["add", "."]);
        git_in(&["commit", "-q", "-m", "init"]);
        git_in(&["checkout", "-q", "-b", "feat"]);
        std::fs::write(origin.join("g.txt"), "y").unwrap();
        git_in(&["add", "."]);
        git_in(&["commit", "-q", "-m", "feat commit"]);
        // The origin repo's own checked-out branch is what a `file://` clone's
        // remote HEAD follows; leave it back on the default branch, or every
        // clone (pinned or not) would see `origin/HEAD -> origin/feat`.
        git_in(&["checkout", "-q", default_branch]);
        format!("file://{}", origin.display())
    }

    fn rev_parse_abbrev(workdir: &std::path::Path, rev: &str) -> Option<String> {
        let out = std::process::Command::new("git")
            .arg("-C")
            .arg(workdir)
            .args(["rev-parse", "--abbrev-ref", rev])
            .output()
            .unwrap();
        if out.status.success() {
            Some(String::from_utf8_lossy(&out.stdout).trim().to_string())
        } else {
            None
        }
    }

    #[test]
    fn pinned_clone_restores_origin_head_when_default_is_main() {
        let tmp = tempfile::tempdir().unwrap();
        let url = origin_with_default_branch(tmp.path(), "main");
        let clone = tmp.path().join("clone");
        shallow_clone(&url, Some("feat"), &clone, 50).unwrap();
        assert_eq!(
            rev_parse_abbrev(&clone, "origin/HEAD").as_deref(),
            Some("origin/main")
        );
        assert_eq!(
            rev_parse_abbrev(&clone, "origin/main").as_deref(),
            Some("origin/main"),
            "refs/remotes/origin/main must resolve"
        );
    }

    #[test]
    fn pinned_clone_restores_origin_head_when_default_is_not_main() {
        let tmp = tempfile::tempdir().unwrap();
        let url = origin_with_default_branch(tmp.path(), "trunk");
        let clone = tmp.path().join("clone");
        shallow_clone(&url, Some("feat"), &clone, 50).unwrap();
        assert_eq!(
            rev_parse_abbrev(&clone, "origin/HEAD").as_deref(),
            Some("origin/trunk")
        );
    }

    #[test]
    fn pinning_the_default_branch_itself_still_resolves_origin_head() {
        let tmp = tempfile::tempdir().unwrap();
        let url = origin_with_default_branch(tmp.path(), "main");
        let clone = tmp.path().join("clone");
        shallow_clone(&url, Some("main"), &clone, 50).unwrap();
        assert_eq!(
            rev_parse_abbrev(&clone, "origin/HEAD").as_deref(),
            Some("origin/main")
        );
    }

    /// A depth-1 clone of the head branch has no merge base with
    /// the base branch; after `deepen_for_merge` both tips and their merge
    /// base are present.
    #[test]
    fn deepen_for_merge_brings_the_merge_base_into_a_shallow_clone() {
        let tmp = tempfile::tempdir().unwrap();
        let url = origin_with_default_branch(tmp.path(), "main");
        let origin = tmp.path().join("origin");
        let git_in = |dir: &std::path::Path, args: &[&str]| {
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
            String::from_utf8_lossy(&out.stdout).trim().to_string()
        };
        git_in(&origin, &["config", "user.name", "t"]);
        git_in(&origin, &["config", "user.email", "t@t.example"]);
        let fork_point = git_in(&origin, &["rev-parse", "main"]);
        for n in 0..3 {
            std::fs::write(origin.join("m.txt"), n.to_string()).unwrap();
            git_in(&origin, &["add", "."]);
            git_in(&origin, &["commit", "-q", "-m", &format!("main {n}")]);
        }
        let clone = tmp.path().join("clone");
        shallow_clone(&url, Some("feat"), &clone, 1).unwrap();
        let before = std::process::Command::new("git")
            .arg("-C")
            .arg(&clone)
            .args(["merge-base", "origin/feat", "origin/main"])
            .output()
            .unwrap();
        assert!(
            !before.status.success()
                || String::from_utf8_lossy(&before.stdout).trim() != fork_point,
            "the depth-1 clone must not already hold the merge base"
        );

        deepen_for_merge(&url, &clone, "feat", "main").unwrap();

        assert_eq!(
            git_in(&clone, &["merge-base", "origin/feat", "origin/main"]),
            fork_point
        );
    }

    #[test]
    fn an_unpinned_clone_is_unaffected() {
        let tmp = tempfile::tempdir().unwrap();
        let url = origin_with_default_branch(tmp.path(), "main");
        let clone = tmp.path().join("clone");
        shallow_clone(&url, None, &clone, 50).unwrap();
        assert_eq!(
            rev_parse_abbrev(&clone, "origin/HEAD").as_deref(),
            Some("origin/main")
        );
    }

    // ---- tags survive a shallow clone -------------

    /// A real origin repo (over `file://`) with `tag_count` commits on
    /// `main`, each tagged `v1`..`v<tag_count>` in order, so the earliest
    /// tags sit outside any clone depth smaller than `tag_count`.
    fn origin_with_old_tags(base: &std::path::Path, tag_count: u32) -> String {
        let origin = base.join("origin");
        std::fs::create_dir_all(&origin).unwrap();
        let git_in = |args: &[&str]| {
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
        for i in 1..=tag_count {
            std::fs::write(origin.join("f.txt"), i.to_string()).unwrap();
            git_in(&["add", "."]);
            git_in(&["commit", "-q", "-m", &format!("c{i}")]);
            git_in(&["tag", &format!("v{i}")]);
        }
        format!("file://{}", origin.display())
    }

    fn tag_list(workdir: &std::path::Path) -> Vec<String> {
        let out = std::process::Command::new("git")
            .arg("-C")
            .arg(workdir)
            .args(["tag", "--list"])
            .output()
            .unwrap();
        assert!(out.status.success());
        String::from_utf8_lossy(&out.stdout)
            .lines()
            .map(str::to_string)
            .collect()
    }

    /// Before the fix, a shallow clone at a depth shorter than the
    /// tagged history carried none of the tags older than that window; this
    /// fails against `shallow_clone_retrying` with the fetch-tags step
    /// removed, and passes with it in place.
    #[test]
    fn shallow_clone_fetches_tags_older_than_the_depth_window() {
        // This test and its helpers resolve `git` off `PATH`; without the
        // lock, a concurrent test that temporarily prepends a stub `git` to
        // the process-wide `PATH` can interleave its own
        // mutation into these calls, intermittently pointing them at a stub
        // binary that no longer exists (observed in CI as ENOENT on a
        // `/tmp/.tmpXXXX/bin/git` path).
        let _path_guard = git_stub_path_test_lock();
        let tmp = tempfile::tempdir().unwrap();
        let url = origin_with_old_tags(tmp.path(), 30);
        let clone = tmp.path().join("clone");
        shallow_clone(&url, None, &clone, 5).unwrap();
        let tags = tag_list(&clone);
        assert_eq!(tags.len(), 30, "expected every tag, got {tags:?}");
        assert!(tags.contains(&"v1".to_string()), "got {tags:?}");
        assert!(tags.contains(&"v30".to_string()), "got {tags:?}");
    }

    /// Same as above, on the `branch: Some(..)` path the issue called out
    /// separately: a pinned-branch clone must also end up with every tag.
    #[test]
    fn pinned_branch_clone_also_fetches_tags_older_than_the_depth_window() {
        // See the lock comment on `shallow_clone_fetches_tags_older_than_the_depth_window`.
        let _path_guard = git_stub_path_test_lock();
        let tmp = tempfile::tempdir().unwrap();
        let url = origin_with_old_tags(tmp.path(), 30);
        let clone = tmp.path().join("clone");
        shallow_clone(&url, Some("main"), &clone, 5).unwrap();
        let tags = tag_list(&clone);
        assert_eq!(tags.len(), 30, "expected every tag, got {tags:?}");
    }

    /// A repo with no tags at all is the common case, and must not fail the
    /// clone: `git fetch --depth 1 --tags` exits 0 on a tagless remote (an
    /// equivalent explicit `refs/tags/*:refs/tags/*` refspec does not, see
    /// `fetch_tags_retrying`'s doc comment).
    #[test]
    fn shallow_clone_of_a_tagless_repo_still_succeeds() {
        // See the lock comment on `shallow_clone_fetches_tags_older_than_the_depth_window`.
        let _path_guard = git_stub_path_test_lock();
        let tmp = tempfile::tempdir().unwrap();
        let url = origin_with_default_branch(tmp.path(), "main");
        let clone = tmp.path().join("clone");
        shallow_clone(&url, None, &clone, 50).unwrap();
        assert!(tag_list(&clone).is_empty());
    }

    // ---- submodule init on clone -------------

    /// A bare submodule repo with one commit, plus a superproject that vendors
    /// it at `sub/` and commits the `.gitmodules` entry. Returns the
    /// superproject's `file://` URL `shallow_clone` can pull from. `git
    /// submodule add` over `file://` needs the same
    /// `protocol.file.allow=always` escape hatch as `init_submodules` itself,
    /// since it is the same CVE-2022-39253 guard.
    fn origin_with_submodule(base: &std::path::Path) -> String {
        let git_in = |dir: &std::path::Path, args: &[&str]| {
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

        let sub = base.join("sub-origin");
        std::fs::create_dir_all(&sub).unwrap();
        git_in(&sub, &["init", "-q", "-b", "main"]);
        git_in(&sub, &["config", "user.name", "t"]);
        git_in(&sub, &["config", "user.email", "t@t.example"]);
        std::fs::write(sub.join("s.txt"), "s").unwrap();
        git_in(&sub, &["add", "."]);
        git_in(&sub, &["commit", "-q", "-m", "sub init"]);

        let origin = base.join("origin");
        std::fs::create_dir_all(&origin).unwrap();
        git_in(&origin, &["init", "-q", "-b", "main"]);
        git_in(&origin, &["config", "user.name", "t"]);
        git_in(&origin, &["config", "user.email", "t@t.example"]);
        std::fs::write(origin.join("f.txt"), "x").unwrap();
        git_in(&origin, &["add", "."]);
        git_in(&origin, &["commit", "-q", "-m", "init"]);
        let sub_url = format!("file://{}", sub.display());
        git_in(
            &origin,
            &[
                "-c",
                "protocol.file.allow=always",
                "submodule",
                "add",
                "-q",
                &sub_url,
                "sub",
            ],
        );
        git_in(&origin, &["commit", "-q", "-m", "add submodule"]);
        format!("file://{}", origin.display())
    }

    /// Acceptance: a clone of a repo with a `.gitmodules` entry leaves the
    /// submodule checked out (non-empty), for a fresh (unpinned) clone.
    #[test]
    fn a_fresh_clone_checks_out_its_submodule() {
        let tmp = tempfile::tempdir().unwrap();
        let url = origin_with_submodule(tmp.path());
        let clone = tmp.path().join("clone");
        shallow_clone(&url, None, &clone, 50).unwrap();
        assert_eq!(
            std::fs::read_to_string(clone.join("sub").join("s.txt")).unwrap(),
            "s",
            "the submodule's tracked file must be checked out, not an empty directory"
        );
    }

    /// Acceptance: the pinned-branch resume clone also checks out submodules,
    /// not just the fresh-pickup path.
    #[test]
    fn a_pinned_resume_clone_checks_out_its_submodule() {
        let tmp = tempfile::tempdir().unwrap();
        let url = origin_with_submodule(tmp.path());
        let clone = tmp.path().join("clone");
        shallow_clone(&url, Some("main"), &clone, 50).unwrap();
        assert_eq!(
            std::fs::read_to_string(clone.join("sub").join("s.txt")).unwrap(),
            "s"
        );
    }

    /// Acceptance: a repo with no `.gitmodules` runs no submodule command and
    /// behaves exactly as before - the existing unpinned-clone coverage above
    /// (e.g. `an_unpinned_clone_is_unaffected`) already clones a repo with no
    /// submodules successfully; this asserts the negative directly; no `sub/`
    /// directory and no `.gitmodules` file ever appear.
    #[test]
    fn a_clone_with_no_gitmodules_runs_no_submodule_command() {
        let tmp = tempfile::tempdir().unwrap();
        let url = origin_with_default_branch(tmp.path(), "main");
        let clone = tmp.path().join("clone");
        shallow_clone(&url, None, &clone, 50).unwrap();
        assert!(!clone.join(".gitmodules").exists());
        assert!(!clone.join("sub").exists());
    }

    /// Acceptance: a submodule fetch failure fails the clone with the
    /// redacted git stderr, never a silent half-populated tree. Removing the
    /// submodule's origin after it is committed into `.gitmodules` leaves the
    /// pointer unreachable, so `submodule update --init` fails.
    #[test]
    fn a_submodule_fetch_failure_fails_the_clone() {
        let tmp = tempfile::tempdir().unwrap();
        let url = origin_with_submodule(tmp.path());
        std::fs::remove_dir_all(tmp.path().join("sub-origin")).unwrap();
        let clone = tmp.path().join("clone");
        let err = shallow_clone_retrying(&url, None, &clone, 50, &NO_WAIT)
            .unwrap_err()
            .to_string();
        assert!(err.contains("git submodule update exited"), "{err}");
        assert!(
            clone.join("sub").read_dir().unwrap().next().is_none(),
            "a failed submodule fetch must not leave a populated submodule directory"
        );
    }

    /// Like [`origin_with_submodule`], but with an extra `feat` branch one
    /// commit ahead of `main` so a clone pinned to `feat` exercises
    /// `restore_default_branch_refs_retrying`'s `ls-remote` AND its `fetch`
    /// step (reached only when the pinned branch differs from the remote's
    /// default), on top of the submodule checkout, all from one fixture.
    fn origin_with_default_branch_and_submodule(base: &std::path::Path) -> String {
        let url = origin_with_submodule(base);
        let origin = base.join("origin");
        let git_in = |args: &[&str]| {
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
        git_in(&["checkout", "-q", "-b", "feat"]);
        std::fs::write(origin.join("g.txt"), "y").unwrap();
        git_in(&["add", "."]);
        git_in(&["commit", "-q", "-m", "feat commit"]);
        git_in(&["checkout", "-q", "main"]);
        url
    }

    /// Acceptance: a pinned-branch clone of a repo with a
    /// submodule - which exercises `clone`, `ls-remote`, `fetch` AND
    /// `submodule update`, every git-network call site this issue covers
    /// except the comment webhook's push - never puts the clone URL's
    /// credential in any git subprocess's argv, checked by tracing the REAL
    /// argv git itself received (`GIT_TRACE`), not just this crate's own
    /// `Command` construction. `file://user:<token>@<path>` round-trips
    /// through git exactly like a real HTTPS forge URL with userinfo (see
    /// [`with_fake_userinfo`]), so it is a faithful fixture for this without
    /// a real network credential.
    #[test]
    fn pinned_clone_with_submodule_never_puts_the_token_in_git_argv() {
        let tmp = tempfile::tempdir().unwrap();
        let bare_url = origin_with_default_branch_and_submodule(tmp.path());
        let path = bare_url.strip_prefix("file://").unwrap();
        let token = "PROJ-410-secret-token";
        let url = format!("file://user:{token}@{path}");
        let clone = tmp.path().join("clone");
        let trace_file = tmp.path().join("git-trace.log");

        // PATH lock first: production code reached below takes it too.
        let _path_guard = git_stub_path_test_lock();
        let _guard = git_trace_test_lock();
        std::env::set_var("GIT_TRACE", &trace_file);
        let result = shallow_clone(&url, Some("feat"), &clone, 50);
        std::env::remove_var("GIT_TRACE");

        result.unwrap();
        assert_eq!(
            std::fs::read_to_string(clone.join("sub").join("s.txt")).unwrap(),
            "s",
            "the submodule must still be checked out"
        );
        let trace = std::fs::read_to_string(&trace_file).unwrap();
        assert!(
            !trace.contains(token),
            "the token must never reach a git subprocess's real argv: {trace}"
        );
        for op in [
            "built-in: git clone",
            "built-in: git ls-remote",
            "built-in: git fetch",
        ] {
            assert!(
                trace.contains(op),
                "expected {op} to have actually run, trace: {trace}"
            );
        }
        assert!(
            trace.contains("built-in: git submodule--helper")
                || trace.contains("built-in: git submodule"),
            "expected a submodule update to have actually run, trace: {trace}"
        );
    }

    /// The real `git` binary this test process would otherwise resolve via
    /// `PATH`, so a forwarding stub (see
    /// [`install_forwarding_git_stub_on_path`]) can still run a real clone.
    fn real_git_path() -> String {
        let out = std::process::Command::new("sh")
            .arg("-c")
            .arg("command -v git")
            .output()
            .unwrap();
        assert!(out.status.success(), "no real `git` on PATH");
        String::from_utf8_lossy(&out.stdout).trim().to_string()
    }

    /// Prepend a stub `git` (written with [`crate::testutil::write_stub`]) to
    /// `PATH` that logs every invocation's argv (one per line, NUL-separated,
    /// a `--END--` sentinel line after each call) to `args_log` and every
    /// `CLAUDE_RUN_GIT_*` env var it sees to `env_log`, then `exec`s the real
    /// `git` with the same argv and environment, so every OTHER thread's
    /// concurrent real git calls behave identically (only gaining an
    /// unrelated log line) while this test's own calls are also recorded.
    /// Caller holds [`git_stub_path_test_lock`] and restores
    /// `PATH` itself; this only prepends.
    fn install_forwarding_git_stub_on_path(
        bin_dir: &std::path::Path,
        args_log: &std::path::Path,
        env_log: &std::path::Path,
    ) {
        let real_git = real_git_path();
        let stub = bin_dir.join("git");
        crate::testutil::write_stub(
            &stub,
            &format!(
                "#!/bin/sh\nfor a in \"$@\"; do printf '%s\\n' \"$a\"; done >> {args_log}\nprintf -- '--END--\\n' >> {args_log}\nenv | grep '^CLAUDE_RUN_GIT_' >> {env_log}\nprintf -- '--END--\\n' >> {env_log}\nexec {real_git} \"$@\"\n",
                args_log = args_log.display(),
                env_log = env_log.display(),
                real_git = real_git,
            ),
        );
        let current = std::env::var_os("PATH").unwrap_or_default();
        let mut paths = vec![bin_dir.to_path_buf()];
        paths.extend(std::env::split_paths(&current));
        std::env::set_var("PATH", std::env::join_paths(paths).unwrap());
    }

    /// Acceptance: a stub `git` on `PATH` (forwarding to the real
    /// binary so the clone still succeeds) records the argv AND environment
    /// of every real git invocation a pinned clone of a repo with a
    /// submodule makes (clone, ls-remote, fetch, submodule update): the
    /// token string appears in none of the recorded argv, and the recorded
    /// environment carries `CLAUDE_RUN_GIT_USERNAME`/`CLAUDE_RUN_GIT_PASSWORD`
    /// on at least one call.
    #[test]
    fn pinned_clone_stub_git_records_no_token_in_argv_and_credential_in_env() {
        let tmp = tempfile::tempdir().unwrap();
        let bare_url = origin_with_default_branch_and_submodule(tmp.path());
        let path = bare_url.strip_prefix("file://").unwrap();
        let token = "PROJ-410-stub-secret-token";
        let url = format!("file://user:{token}@{path}");
        let clone = tmp.path().join("clone");

        let bin_dir = tmp.path().join("bin");
        std::fs::create_dir_all(&bin_dir).unwrap();
        let args_log = tmp.path().join("args.log");
        let env_log = tmp.path().join("env.log");

        let _guard = git_stub_path_test_lock();
        let original_path = std::env::var_os("PATH").unwrap_or_default();
        install_forwarding_git_stub_on_path(&bin_dir, &args_log, &env_log);
        let result = shallow_clone(&url, Some("feat"), &clone, 50);
        std::env::set_var("PATH", &original_path);

        result.unwrap();
        let args = std::fs::read_to_string(&args_log).unwrap();
        assert!(
            !args.contains(token),
            "the token must never appear in any recorded git argv: {args}"
        );
        let envs = std::fs::read_to_string(&env_log).unwrap();
        assert!(
            envs.contains("CLAUDE_RUN_GIT_USERNAME=user")
                && envs.contains(&format!("CLAUDE_RUN_GIT_PASSWORD={token}")),
            "the helper env vars must carry the credential on at least one call: {envs}"
        );
    }

    /// `init_submodules_retrying` retries a transient failure via
    /// a `git remote-ext` helper script that fails the first invocation and
    /// forwards to `git-upload-pack` on the second, exercising the real
    /// production function (not a stand-in closure) end to end.
    #[test]
    fn init_submodules_retries_once_and_succeeds_on_second_attempt() {
        let tmp = tempfile::tempdir().unwrap();
        let url = origin_with_submodule(tmp.path());
        let workdir = tmp.path().join("plain_clone");
        let out = {
            let _path_guard = crate::testutil::path_env_lock();
            std::process::Command::new("git")
                .args(["clone", "-q", &url])
                .arg(&workdir)
                .output()
                .unwrap()
        };
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );

        let sub_origin = tmp.path().join("sub-origin");
        let log = tmp.path().join("helper-calls.log");
        let script = tmp.path().join("helper.sh");
        std::fs::write(
            &script,
            format!(
                "#!/bin/sh\necho called >> {log}\nif [ $(wc -l < {log}) -eq 1 ]; then\n  echo 'simulated transient failure' >&2\n  exit 1\nfi\nexec git-upload-pack {sub_origin}\n",
                log = log.display(),
                sub_origin = sub_origin.display(),
            ),
        )
        .unwrap();
        std::process::Command::new("chmod")
            .arg("+x")
            .arg(&script)
            .output()
            .unwrap();
        let gitmodules = workdir.join(".gitmodules");
        let rewritten = std::fs::read_to_string(&gitmodules)
            .unwrap()
            .lines()
            .map(|l| {
                if l.trim_start().starts_with("url =") {
                    format!("\turl = ext::sh {}", script.display())
                } else {
                    l.to_string()
                }
            })
            .collect::<Vec<_>>()
            .join("\n")
            + "\n";
        std::fs::write(&gitmodules, rewritten).unwrap();

        // `GIT_ALLOW_PROTOCOL` replaces git's default allowlist rather than
        // widening it, so `file` (used by other tests' local-path remotes
        // running concurrently) must stay listed alongside `ext`; the lock
        // keeps this test's set/remove pair from racing another thread's.
        // PATH lock first: production code reached below takes it too.
        let _path_guard = git_stub_path_test_lock();
        let _guard = git_allow_protocol_test_lock();
        std::env::set_var("GIT_ALLOW_PROTOCOL", "file:ext");
        let result = init_submodules_retrying(&url, &workdir, &NO_WAIT);
        std::env::remove_var("GIT_ALLOW_PROTOCOL");

        result.unwrap();
        assert_eq!(
            std::fs::read_to_string(workdir.join("sub").join("s.txt")).unwrap(),
            "s"
        );
        assert_eq!(
            std::fs::read_to_string(&log).unwrap().lines().count(),
            2,
            "submodule update must have been attempted exactly twice"
        );
    }

    /// `restore_default_branch_refs_retrying` retries a transient `ls-remote`
    /// failure via a `git remote-ext` helper script, exercising
    /// the real production function end to end.
    #[test]
    fn restore_default_branch_refs_ls_remote_retries_once_and_succeeds_on_second_attempt() {
        let tmp = tempfile::tempdir().unwrap();
        let origin = tmp.path().join("origin");
        std::fs::create_dir_all(&origin).unwrap();
        {
            // Serialize this fixture's bare `git` spawns against the
            // PATH-stub test's mutation/deletion window; dropped
            // before `restore_default_branch_refs_retrying` runs below, which
            // takes the same lock itself.
            let _path_guard = crate::testutil::path_env_lock();
            std::process::Command::new("git")
                .arg("init")
                .arg("-q")
                .arg("-b")
                .arg("main")
                .arg(&origin)
                .output()
                .unwrap();
            std::process::Command::new("git")
                .arg("-C")
                .arg(&origin)
                .args(["config", "user.email", "a@b.c"])
                .output()
                .unwrap();
            std::process::Command::new("git")
                .arg("-C")
                .arg(&origin)
                .args(["config", "user.name", "a"])
                .output()
                .unwrap();
            std::fs::write(origin.join("f"), "x").unwrap();
            std::process::Command::new("git")
                .arg("-C")
                .arg(&origin)
                .args(["add", "f"])
                .output()
                .unwrap();
            std::process::Command::new("git")
                .arg("-C")
                .arg(&origin)
                .args(["commit", "-q", "-m", "x"])
                .output()
                .unwrap();
        }

        let log = tmp.path().join("helper-calls.log");
        let script = tmp.path().join("helper.sh");
        std::fs::write(
            &script,
            format!(
                "#!/bin/sh\necho called >> {log}\nif [ $(wc -l < {log}) -eq 1 ]; then\n  echo 'simulated transient failure' >&2\n  exit 1\nfi\nexec git-upload-pack {origin}\n",
                log = log.display(),
                origin = origin.display(),
            ),
        )
        .unwrap();
        std::process::Command::new("chmod")
            .arg("+x")
            .arg(&script)
            .output()
            .unwrap();
        let url = format!("ext::sh {}", script.display());
        let workdir = tmp.path().join("workdir");
        std::fs::create_dir_all(&workdir).unwrap();

        // `GIT_ALLOW_PROTOCOL` replaces git's default allowlist rather than
        // widening it, so `file` stays listed alongside `ext`; the lock keeps
        // this test's set/remove pair from racing another thread's.
        // PATH lock first: production code reached below takes it too.
        let _path_guard = git_stub_path_test_lock();
        let _guard = git_allow_protocol_test_lock();
        std::env::set_var("GIT_ALLOW_PROTOCOL", "file:ext");
        let result = restore_default_branch_refs_retrying(&url, "other", &workdir, 50, &NO_WAIT);
        std::env::remove_var("GIT_ALLOW_PROTOCOL");

        // No local `origin` remote is configured in `workdir`, so the
        // subsequent `fetch`/`remote set-head` step fails; only the
        // `ls-remote` retry itself is under test here.
        assert!(result.is_err());
        assert_eq!(
            std::fs::read_to_string(&log).unwrap().lines().count(),
            2,
            "ls-remote must have been attempted exactly twice"
        );
    }

    /// `restore_default_branch_refs_retrying`'s `fetch` step (reached only
    /// when the pinned branch differs from the remote's default) retries a
    /// transient failure via a `git remote-ext` wrapper placed
    /// on the clone's own `origin` remote, exercising the real production
    /// function end to end; the `url` argument stays the plain `file://`
    /// origin so the preceding `ls-remote` succeeds on its first attempt and
    /// only the `fetch` retry is under test.
    #[test]
    fn restore_default_branch_refs_fetch_retries_once_and_succeeds_on_second_attempt() {
        let tmp = tempfile::tempdir().unwrap();
        let url = origin_with_default_branch(tmp.path(), "main");
        let origin_path = url.strip_prefix("file://").unwrap().to_string();

        let workdir = tmp.path().join("clone");
        let out = {
            let _path_guard = crate::testutil::path_env_lock();
            std::process::Command::new("git")
                .args(["clone", "-q", "--branch", "feat", "--depth", "1", &url])
                .arg(&workdir)
                .output()
                .unwrap()
        };
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );

        let log = tmp.path().join("helper-calls.log");
        let script = tmp.path().join("helper.sh");
        std::fs::write(
            &script,
            format!(
                "#!/bin/sh\necho called >> {log}\nif [ $(wc -l < {log}) -eq 1 ]; then\n  echo 'simulated transient failure' >&2\n  exit 1\nfi\nexec git-upload-pack {origin_path}\n",
                log = log.display(),
                origin_path = origin_path,
            ),
        )
        .unwrap();
        std::process::Command::new("chmod")
            .arg("+x")
            .arg(&script)
            .output()
            .unwrap();
        {
            let _path_guard = crate::testutil::path_env_lock();
            std::process::Command::new("git")
                .arg("-C")
                .arg(&workdir)
                .args([
                    "remote",
                    "set-url",
                    "origin",
                    &format!("ext::sh {}", script.display()),
                ])
                .output()
                .unwrap();
        }

        // `GIT_ALLOW_PROTOCOL` replaces git's default allowlist rather than
        // widening it, so `file` (needed by `url`'s own `ls-remote`) stays
        // listed alongside `ext`; the lock keeps this test's set/remove pair
        // from racing another thread's. The `git_stub_path_test_lock` is also
        // needed: this test resolves `git` off `PATH`, and without it a
        // concurrent run of `pinned_clone_stub_git_records_no_token_in_argv_and_credential_in_env`
        // can interleave its own temporary `PATH` mutation into this test's
        // `git` invocations, intermittently pointing them at a stub binary
        // that no longer exists.
        let _path_guard = git_stub_path_test_lock();
        let _guard = git_allow_protocol_test_lock();
        std::env::set_var("GIT_ALLOW_PROTOCOL", "file:ext");
        let result = restore_default_branch_refs_retrying(&url, "feat", &workdir, 50, &NO_WAIT);
        std::env::remove_var("GIT_ALLOW_PROTOCOL");

        result.unwrap();
        assert_eq!(
            rev_parse_abbrev(&workdir, "origin/main").as_deref(),
            Some("origin/main"),
            "the retried fetch must still have landed refs/remotes/origin/main"
        );
        assert_eq!(
            std::fs::read_to_string(&log).unwrap().lines().count(),
            2,
            "fetch must have been attempted exactly twice"
        );
    }

    // ---- post-clone credential scrub -------------

    /// `file://user:pass@localhost/abs/path` round-trips through git exactly
    /// like a real HTTPS forge URL with userinfo: git persists it verbatim in
    /// `remote.origin.url`, so it is a faithful fixture for "a clone from a
    /// URL carrying fake userinfo" without a real network credential.
    fn with_fake_userinfo(url: &str) -> String {
        let path = url.strip_prefix("file://").expect("file:// url");
        format!("file://user:pass@localhost{path}")
    }

    /// Every URL `git config --list` can report for `workdir` (and
    /// recursively for every submodule), for asserting none carries userinfo.
    fn all_configured_urls(workdir: &std::path::Path) -> Vec<String> {
        let mut urls = Vec::new();
        // Each call is scoped tightly, not held for the whole function, since
        // this function recurses into submodules below.
        let out = {
            let _path_guard = crate::testutil::path_env_lock();
            std::process::Command::new("git")
                .arg("-C")
                .arg(workdir)
                .arg("config")
                .arg("--get-regexp")
                .arg(r"\.url$")
                .output()
                .unwrap()
        };
        let stdout = String::from_utf8_lossy(&out.stdout).into_owned();
        for line in stdout.lines() {
            if let Some((_, value)) = line.split_once(' ') {
                urls.push(value.to_string());
            }
        }
        if workdir.join(".gitmodules").is_file() {
            let out = {
                let _path_guard = crate::testutil::path_env_lock();
                std::process::Command::new("git")
                    .arg("-C")
                    .arg(workdir)
                    .arg("config")
                    .arg("--file")
                    .arg(".gitmodules")
                    .arg("--get-regexp")
                    .arg(r"^submodule\..*\.path$")
                    .output()
                    .unwrap()
            };
            let stdout = String::from_utf8_lossy(&out.stdout).into_owned();
            for line in stdout.lines() {
                if let Some((_, path)) = line.split_once(' ') {
                    let sub = workdir.join(path.trim());
                    if sub.join(".git").exists() {
                        urls.extend(all_configured_urls(&sub));
                    }
                }
            }
        }
        urls
    }

    /// Acceptance: after a plain (unpinned) clone from a userinfo-bearing URL,
    /// `origin` and every other configured URL in the workdir carry none.
    #[test]
    fn a_plain_clone_strips_userinfo_from_origin() {
        let tmp = tempfile::tempdir().unwrap();
        let url = with_fake_userinfo(&origin_with_default_branch(tmp.path(), "main"));
        let clone = tmp.path().join("clone");
        shallow_clone(&url, None, &clone, 50).unwrap();
        for configured in all_configured_urls(&clone) {
            assert!(
                !configured.contains("user:pass@"),
                "userinfo survived in a configured URL: {configured}"
            );
        }
    }

    /// Acceptance: a pinned-branch clone (which also runs
    /// `restore_default_branch_refs`, fetching and setting `origin/HEAD`
    /// before the scrub) ends up with the same unauthenticated `origin`.
    #[test]
    fn a_pinned_clone_strips_userinfo_from_origin() {
        let tmp = tempfile::tempdir().unwrap();
        let url = with_fake_userinfo(&origin_with_default_branch(tmp.path(), "main"));
        let clone = tmp.path().join("clone");
        shallow_clone(&url, Some("feat"), &clone, 50).unwrap();
        for configured in all_configured_urls(&clone) {
            assert!(
                !configured.contains("user:pass@"),
                "userinfo survived in a configured URL: {configured}"
            );
        }
    }

    /// Acceptance: a clone with a submodule added via a RELATIVE URL (the
    /// common `git submodule add ../name` shape) resolves that relative URL
    /// against the token-bearing `origin` at clone time, so the resolved
    /// `submodule.<name>.url` AND the submodule's own `remote.origin.url`
    /// both carry the credential until the scrub runs.
    fn origin_with_relative_submodule(base: &std::path::Path) -> String {
        let git_in = |dir: &std::path::Path, args: &[&str]| {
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
        let sub = base.join("sub-origin");
        std::fs::create_dir_all(&sub).unwrap();
        git_in(&sub, &["init", "-q", "-b", "main"]);
        git_in(&sub, &["config", "user.name", "t"]);
        git_in(&sub, &["config", "user.email", "t@t.example"]);
        std::fs::write(sub.join("s.txt"), "s").unwrap();
        git_in(&sub, &["add", "."]);
        git_in(&sub, &["commit", "-q", "-m", "sub init"]);

        let origin = base.join("origin");
        std::fs::create_dir_all(&origin).unwrap();
        git_in(&origin, &["init", "-q", "-b", "main"]);
        git_in(&origin, &["config", "user.name", "t"]);
        git_in(&origin, &["config", "user.email", "t@t.example"]);
        std::fs::write(origin.join("f.txt"), "x").unwrap();
        git_in(&origin, &["add", "."]);
        git_in(&origin, &["commit", "-q", "-m", "init"]);
        // A relative URL resolves against the superproject's own `origin`,
        // which is what later carries the userinfo this test cares about.
        git_in(
            &origin,
            &[
                "-c",
                "protocol.file.allow=always",
                "submodule",
                "add",
                "-q",
                "../sub-origin",
                "sub",
            ],
        );
        git_in(&origin, &["commit", "-q", "-m", "add submodule"]);
        format!("file://{}", origin.display())
    }

    #[test]
    fn a_clone_with_a_relative_url_submodule_strips_userinfo_everywhere() {
        let tmp = tempfile::tempdir().unwrap();
        let url = with_fake_userinfo(&origin_with_relative_submodule(tmp.path()));
        let clone = tmp.path().join("clone");
        shallow_clone(&url, None, &clone, 50).unwrap();
        assert_eq!(
            std::fs::read_to_string(clone.join("sub").join("s.txt")).unwrap(),
            "s",
            "the submodule must still be checked out"
        );
        let configured = all_configured_urls(&clone);
        assert!(
            !configured.is_empty(),
            "the fixture must actually configure URLs for this assertion to mean anything"
        );
        for url in &configured {
            assert!(
                !url.contains("user:pass@"),
                "userinfo survived in a configured URL: {url}"
            );
        }
    }

    /// Acceptance: a failure rewriting a remote URL fails the clone through
    /// the same redacted [`git_error`] path as every other git failure here,
    /// never a half-scrubbed workdir behind a warning. A read-only
    /// `.git/config` makes `git remote set-url` fail with a permission error.
    #[test]
    fn a_remote_url_rewrite_failure_fails_the_clone() {
        let tmp = tempfile::tempdir().unwrap();
        let url = with_fake_userinfo(&origin_with_default_branch(tmp.path(), "main"));
        let clone = tmp.path().join("clone");
        {
            let _path_guard = crate::testutil::path_env_lock();
            std::process::Command::new("git")
                .arg("clone")
                .arg("-q")
                .arg(&url)
                .arg(&clone)
                .output()
                .unwrap();
        }
        // A pre-existing `config.lock` makes `git remote set-url` fail with
        // "Unable to create ... File exists", with no permission bit involved
        // (tests may not call `set_mode`; this needs none).
        let lock = clone.join(".git").join("config.lock");
        std::fs::write(&lock, b"").unwrap();
        let result = scrub_workdir_credentials(&url, &clone);
        std::fs::remove_file(&lock).unwrap();
        let err = result.unwrap_err().to_string();
        assert!(err.contains("git remote set-url exited"), "{err}");
        assert!(
            !err.contains("user:pass"),
            "the credential must stay redacted: {err}"
        );
    }

    #[test]
    fn ls_remote_failure_reports_gits_own_reason() {
        let tmp = tempfile::tempdir().unwrap();
        let err = restore_default_branch_refs_retrying(
            "/nonexistent/repo.git",
            "feat",
            &tmp.path().join("clone"),
            50,
            &NO_WAIT,
        )
        .unwrap_err()
        .to_string();
        assert!(err.contains("git ls-remote exited"), "{err}");
    }

    #[test]
    fn a_remote_with_no_head_symref_errors_rather_than_assuming_main() {
        // An empty bare repo has no HEAD to report: `ls-remote --symref`
        // succeeds with no `ref:` line, and that must never be read as "main".
        let tmp = tempfile::tempdir().unwrap();
        let origin = tmp.path().join("origin");
        {
            let _path_guard = crate::testutil::path_env_lock();
            std::process::Command::new("git")
                .arg("init")
                .arg("-q")
                .arg("--bare")
                .arg(&origin)
                .output()
                .unwrap();
        }
        let url = format!("file://{}", origin.display());
        let err = restore_default_branch_refs_retrying(
            &url,
            "feat",
            &tmp.path().join("clone"),
            50,
            &NO_WAIT,
        )
        .unwrap_err()
        .to_string();
        assert!(
            err.contains("no resolvable default branch"),
            "must never guess main: {err}"
        );
    }

    /// A GitHub-hosted source's log fetch must go through `GhForgeReads`
    /// (shelling out to `gh`), never `FjForgeReads` (`fj`): the `fj` stub has
    /// no canned response at all, so any `fj` call would panic the test via
    /// `StubRunner::lookup`'s "no canned response" error surfacing as a
    /// `Failed` outcome instead of `Fetched`.
    #[test]
    fn host_routed_forge_reads_dispatches_a_github_host_to_gh_not_fj() {
        let gh_runner = StubRunner::new()
            .ok(
                "gh",
                &[
                    "api",
                    "--hostname",
                    "github.com",
                    "repos/octo/cat/actions/runs?per_page=100&page=1",
                ],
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
                r#"{"jobs":[{"id":1,"name":"test","status":"completed","conclusion":"failure"}]}"#,
            )
            .ok(
                "gh",
                &[
                    "api",
                    "--hostname",
                    "github.com",
                    "repos/octo/cat/actions/jobs/1/logs",
                ],
                "boom\n",
            );
        let fj_runner = StubRunner::new();
        let logs = HostRoutedForgeReads::new(
            Arc::new(crate::provider::FjForgeReads::new(Arc::new(fj_runner))),
            Arc::new(crate::provider::GhForgeReads::new(Arc::new(gh_runner))),
            Vec::new(),
        );
        let out = logs.run_logs("github.com", "octo/cat", 42, Some("tok"));
        match out {
            crate::forge_log::RunLogsOutcome::Fetched(jobs) => {
                assert_eq!(jobs.len(), 1);
                assert_eq!(jobs[0].status, "failure");
                assert_eq!(jobs[0].log, "boom\n");
            }
            other => panic!("expected Fetched, got {other:?}"),
        }
    }

    // ---- git network retries ----------------------------------

    #[derive(Clone, Debug)]
    struct FakeOut {
        ok: bool,
        stderr: String,
    }

    impl GitAttemptOutput for FakeOut {
        fn git_ok(&self) -> bool {
            self.ok
        }
        fn git_stderr(&self) -> &str {
            &self.stderr
        }
    }

    fn fail(stderr: &str) -> Result<FakeOut> {
        Ok(FakeOut {
            ok: false,
            stderr: stderr.to_string(),
        })
    }

    fn ok() -> Result<FakeOut> {
        Ok(FakeOut {
            ok: true,
            stderr: String::new(),
        })
    }

    #[test]
    fn retry_git_network_succeeds_on_attempt_2() {
        let mut attempts = 0;
        let out = retry_git_network("push", &[], &NO_WAIT, || {
            attempts += 1;
            if attempts == 1 {
                fail("connection reset")
            } else {
                ok()
            }
        })
        .unwrap();
        assert!(out.ok);
        assert_eq!(attempts, 2);
    }

    #[test]
    fn retry_git_network_succeeds_on_attempt_4() {
        let mut attempts = 0;
        let out = retry_git_network("push", &[], &NO_WAIT, || {
            attempts += 1;
            if attempts < 4 {
                fail("connection reset")
            } else {
                ok()
            }
        })
        .unwrap();
        assert!(out.ok);
        assert_eq!(attempts, 4);
    }

    #[test]
    fn retry_git_network_returns_the_last_error_unchanged_after_4_failures() {
        let mut attempts = 0;
        let out = retry_git_network("push", &[], &NO_WAIT, || {
            attempts += 1;
            fail(&format!("attempt {attempts} failed"))
        })
        .unwrap();
        assert!(!out.ok);
        assert_eq!(out.stderr, "attempt 4 failed");
        assert_eq!(attempts, 4);
    }

    #[test]
    fn retry_git_network_never_retries_a_spawn_error() {
        let mut attempts = 0;
        let err = retry_git_network("push", &[], &NO_WAIT, || {
            attempts += 1;
            Err::<FakeOut, _>(Error::Other(anyhow::anyhow!("spawn failed")))
        })
        .unwrap_err();
        assert!(err.to_string().contains("spawn failed"));
        assert_eq!(attempts, 1);
    }

    #[test]
    fn retry_git_network_redacts_the_credential_in_the_warn_log() {
        // The warn log itself isn't asserted on directly (no test
        // subscriber capture here); this asserts the redaction call that
        // feeds it strips the secret, exercised through the same path the
        // log line uses.
        let secrets = vec!["claude_run:secret".to_string(), "secret".to_string()];
        let mut attempts = 0;
        let out = retry_git_network("fetch", &secrets, &NO_WAIT, || {
            attempts += 1;
            if attempts == 1 {
                fail("fatal: https://claude_run:secret@host/x.git: Internal Server Error")
            } else {
                ok()
            }
        })
        .unwrap();
        assert!(out.ok);
        let redacted = crate::forge_log::redact(
            "fatal: https://claude_run:secret@host/x.git: Internal Server Error",
            &secrets,
        );
        assert!(!redacted.contains("secret"));
    }

    /// A retry must start from an absent target directory: a failed first
    /// clone attempt leaves a directory behind (half-populated or empty),
    /// and the retry must remove it rather than fail with "already exists".
    #[test]
    fn clone_retry_removes_a_directory_a_failed_first_attempt_left_behind() {
        let tmp = tempfile::tempdir().unwrap();
        let origin = tmp.path().join("origin");
        let seed = tmp.path().join("seed");
        {
            let _path_guard = crate::testutil::path_env_lock();
            std::process::Command::new("git")
                .arg("init")
                .arg("-q")
                .arg("--bare")
                .arg(&origin)
                .output()
                .unwrap();
            // Pin HEAD to `main` regardless of the host git's configured
            // default branch name, so the seeded push below lands on the
            // branch the bare repo's HEAD actually resolves to.
            std::process::Command::new("git")
                .arg("-C")
                .arg(&origin)
                .args(["symbolic-ref", "HEAD", "refs/heads/main"])
                .output()
                .unwrap();
            // Seed a commit so the clone itself can succeed on retry.
            std::process::Command::new("git")
                .args([
                    "clone",
                    "-q",
                    origin.to_str().unwrap(),
                    seed.to_str().unwrap(),
                ])
                .output()
                .unwrap();
            std::fs::write(seed.join("f"), b"x").unwrap();
            std::process::Command::new("git")
                .arg("-C")
                .arg(&seed)
                .args(["add", "f"])
                .output()
                .unwrap();
            std::process::Command::new("git")
                .arg("-C")
                .arg(&seed)
                .args([
                    "-c",
                    "user.email=a@b.c",
                    "-c",
                    "user.name=a",
                    "commit",
                    "-q",
                    "-m",
                    "x",
                ])
                .output()
                .unwrap();
            std::process::Command::new("git")
                .arg("-C")
                .arg(&seed)
                .args(["push", "-q", "origin", "HEAD:main"])
                .output()
                .unwrap();
        }

        let url = format!("file://{}", origin.display());
        let workdir = tmp.path().join("clone");
        // Leave a non-empty, non-repo directory behind, as a failed first
        // clone attempt would (git refuses to clone into it: "already exists
        // and is not an empty directory").
        std::fs::create_dir_all(&workdir).unwrap();
        std::fs::write(workdir.join("leftover"), b"stale").unwrap();

        let mut first = true;
        let secrets = url_secrets(&url);
        let out = retry_git_network("clone", &secrets, &NO_WAIT, || {
            if first {
                first = false;
            } else if workdir.exists() {
                std::fs::remove_dir_all(&workdir).unwrap();
            }
            let _path_guard = crate::testutil::path_env_lock();
            Ok(std::process::Command::new("git")
                .arg("clone")
                .arg("--depth")
                .arg("1")
                .arg(&url)
                .arg(&workdir)
                .output()
                .unwrap())
        })
        .unwrap();
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
        assert!(workdir.join("f").exists());
    }

    /// Every `impl Forge for <Type>` under `src/**`, found by a plain
    /// textual scan rather than by maintaining a hand-written list that can
    /// silently drift out of date. `ty` is the implementing type's name as it
    /// appears after `Forge for` (before any generic params or the opening
    /// brace).
    fn every_impl_forge_for() -> Vec<String> {
        fn scan(dir: &std::path::Path, found: &mut Vec<String>) {
            for entry in std::fs::read_dir(dir).unwrap() {
                let path = entry.unwrap().path();
                if path.is_dir() {
                    scan(&path, found);
                } else if path.extension().is_some_and(|e| e == "rs") {
                    let content = std::fs::read_to_string(&path).unwrap();
                    for line in content.lines() {
                        let line = line.trim();
                        if !line.starts_with("impl") {
                            continue;
                        }
                        // Matches `Forge for` after a space or a path separator, so a
                        // qualified `impl crate::provider::Forge for X` is found too.
                        if let Some(idx) = line.find("Forge for ").filter(|&i| {
                            line[..i]
                                .chars()
                                .next_back()
                                .is_some_and(|c| c == ' ' || c == ':')
                        }) {
                            let rest = &line[idx + "Forge for ".len()..];
                            let ty = rest
                                .split(['<', '{'])
                                .next()
                                .unwrap_or(rest)
                                .trim()
                                .to_string();
                            found.push(ty);
                        }
                    }
                }
            }
        }
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
        let mut found = Vec::new();
        scan(&root, &mut found);
        found
    }

    /// Mechanical guard: every real
    /// `Forge` backend that can open a PR must be exercised by the shared
    /// [`contract`] assertions (today: `CliBackend`, `GithubForge`); every
    /// OTHER `impl Forge for <Type>` must be a named, test-only stub whose
    /// `create_pr` never really opens one. A new backend that forgets to wire
    /// in the adopt-first contract, or a new test stub that opens real PRs
    /// without the contract covering it, fails here instead of silently
    /// slipping through.
    #[test]
    fn every_forge_impl_is_contract_covered_or_allowlisted() {
        const CONTRACT_COVERED: &[&str] = &["CliBackend", "GithubForge"];
        /// Test-only stubs (`#[cfg(test)]`) whose `create_pr` is `unreachable!()`
        /// or otherwise never opens a real PR, so the adopt-first contract does
        /// not apply to them: `push_comment::tests::FailingForge`,
        /// `native::youtrack::tests::FakeCheckpointForge`,
        /// `native::youtrack::tests::CapturingForge`, `native::youtrack::tests::ReviewForge`,
        /// `web::webhooks::tests::StoreBackend`.
        const TEST_ONLY_ALLOWLIST: &[&str] = &[
            "FailingForge",
            "FakeCheckpointForge",
            "CapturingForge",
            "ReviewForge",
            "StoreBackend",
        ];

        let found = every_impl_forge_for();
        assert!(
            !found.is_empty(),
            "the scan found no `impl Forge for` at all; did Forge get renamed?"
        );

        let unaccounted: Vec<&String> = found
            .iter()
            .filter(|ty| {
                !CONTRACT_COVERED.contains(&ty.as_str())
                    && !TEST_ONLY_ALLOWLIST.contains(&ty.as_str())
            })
            .collect();
        assert!(
            unaccounted.is_empty(),
            "new `impl Forge for {unaccounted:?}` found with no adopt-first contract coverage \
             and no allowlist entry: add a `contract::assert_adopts_existing_open_pr` \
             test and list it in CONTRACT_COVERED, or, if its `create_pr` never really opens a PR \
             (a test-only stub), list it in TEST_ONLY_ALLOWLIST"
        );
        // The scan must see a path-qualified impl, or a backend written that way escapes it.
        assert!(
            found.iter().any(|f| f == "StoreBackend"),
            "the scan missed the path-qualified `impl crate::provider::Forge for StoreBackend`"
        );
        for ty in CONTRACT_COVERED {
            assert!(
                found.iter().any(|f| f == ty),
                "expected to find `impl Forge for {ty}` under src/**, but the scan did not; \
                 did it move or get renamed?"
            );
        }
    }
}
