//! SPEC-8.8.1 through SPEC-8.8.2: the PR comment posted after every runner push or branch update to
//! a PR branch, so the PR's own timeline explains how the branch
//! reached its current state, not just the title/body `refresh_pr_text`
//! rewrites on a resumed run.
//!
//! The body reuses the run footer ([`crate::run_footer`], SPEC-3.9.1).
//! A failed [`crate::provider::Forge::pr_comment`] call never fails, retries,
//! or rolls back the push it is reporting on (writes are never retried,
//! SPEC-8.4.1 through SPEC-8.4.3): [`post`] logs it at `error` and returns a human-readable
//! cause for the caller to fold into its own run outcome comment, naming the
//! event (`PR comment for <event> failed: <cause>`).

use std::path::Path;

use crate::provider::Forge;

/// SPEC-8.8.1 through SPEC-8.8.2: the cap on commit subjects listed in a push comment body;
/// beyond this, the remaining count is named instead of listed.
pub const MAX_COMMIT_LINES: usize = 20;

/// SPEC-8.8.1 through SPEC-8.8.2: which runner-owned write to a PR branch this comment reports on
/// (the enumerated table, plus `CheckpointPush`: one of
/// the periodic WIP pushes a checkpoint watcher makes while the agent is
/// still running, hooks disabled).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PushEvent {
    InitialPush,
    ResumedRunPush,
    TimeoutSalvagePush,
    CommentWebhookFixPush,
    MergedRemoteBranchBeforePush,
    BranchUpdatedFromBase,
    CheckpointPush,
    /// An automerge conflict auto-resolve run
    /// pushed its merge of the base branch.
    ConflictResolvePush,
}

impl PushEvent {
    pub fn label(&self) -> &'static str {
        match self {
            PushEvent::InitialPush => "initial push (PR opened)",
            PushEvent::ResumedRunPush => "resumed-run push",
            PushEvent::TimeoutSalvagePush => "timeout salvage push",
            PushEvent::CommentWebhookFixPush => "comment-webhook fix push",
            PushEvent::MergedRemoteBranchBeforePush => "merged remote branch before push",
            PushEvent::BranchUpdatedFromBase => "branch updated from base",
            PushEvent::CheckpointPush => "checkpoint push",
            PushEvent::ConflictResolvePush => "conflict auto-resolve push",
        }
    }
}

/// The commit subjects a push comment lists, newest first. `Unavailable`
/// covers a server-side forge operation with no local clone to run `git log`
/// against (the Forgejo/GitHub "update branch from base" write).
pub enum CommitSubjects {
    Listed(Vec<String>),
    Unavailable,
}

fn format_subjects(subjects: &CommitSubjects) -> String {
    match subjects {
        CommitSubjects::Unavailable => {
            "(commit subjects unavailable: no local clone for this operation)".to_string()
        }
        CommitSubjects::Listed(subjects) if subjects.is_empty() => "(no new commits)".to_string(),
        CommitSubjects::Listed(subjects) => {
            let shown = subjects
                .iter()
                .take(MAX_COMMIT_LINES)
                .map(|s| format!("- {s}"))
                .collect::<Vec<_>>()
                .join("\n");
            if subjects.len() > MAX_COMMIT_LINES {
                format!(
                    "{shown}\n... and {} more",
                    subjects.len() - MAX_COMMIT_LINES
                )
            } else {
                shown
            }
        }
    }
}

fn short(sha: &str) -> &str {
    &sha[..sha.len().min(12)]
}

/// Everything [`build_body`] needs to render one push comment.
pub struct PushCommentContext<'a> {
    pub event: PushEvent,
    pub issue_key: &'a str,
    /// The PR's resulting state: `true` for draft, `false` for ready.
    pub draft: bool,
    /// `None` for a brand-new branch (the proposed approach's `<old-sha> is
    /// `none` for a new branch`).
    pub old_sha: Option<&'a str>,
    /// `None` only when the forge operation gives no new head SHA to report
    /// (a best-effort "branch updated" whose post-update lookup also
    /// failed); rendered as `unknown`.
    pub new_sha: Option<&'a str>,
    pub subjects: CommitSubjects,
    pub public_url: Option<&'a str>,
    pub run_id: Option<i64>,
    pub started: Option<chrono::DateTime<chrono::Utc>>,
    /// SPEC-3.15.1 through SPEC-3.15.8: the rendered step list ([`crate::progress_list`]) with this
    /// comment's own line marked, appended before the run footer. `None` when
    /// the caller has no stored step rows to render from.
    pub progress: Option<&'a str>,
    /// SPEC-3.3.29 and SPEC-8.8.1: when `false` the comment names no issue key
    /// and carries no run footer.
    pub system_references: bool,
}

/// One-line outcome a reviewer can read at a glance: how many commits
/// landed and what the last one said. Precedes the issue/range/subjects
/// block so the push comment opens with a direct answer instead of a bare
/// event label.
fn outcome_headline(ctx: &PushCommentContext<'_>) -> String {
    match &ctx.subjects {
        CommitSubjects::Unavailable => {
            format!(
                "{}, commit count unknown (no local clone).",
                ctx.event.label()
            )
        }
        CommitSubjects::Listed(subjects) if subjects.is_empty() => {
            format!("{}, no new commits.", ctx.event.label())
        }
        CommitSubjects::Listed(subjects) => {
            let noun = if subjects.len() == 1 {
                "commit"
            } else {
                "commits"
            };
            format!(
                "{}, {} {noun} pushed (last: \"{}\").",
                ctx.event.label(),
                subjects.len(),
                subjects[0],
            )
        }
    }
}

/// SPEC-8.8.1 through SPEC-8.8.2: render the push comment body. Opens with a one-line outcome
/// (commit count and last subject), then the issue key, PR state, commit
/// range, capped commit subjects, and the SPEC-3.9.1 run footer.
pub fn build_body(ctx: &PushCommentContext<'_>) -> String {
    let state = if ctx.draft { "draft" } else { "ready" };
    let new = ctx.new_sha.map(short).unwrap_or("unknown");
    let range = match ctx.old_sha {
        Some(old) => format!("{}..{new}", short(old)),
        None => format!("(new branch) {new}"),
    };
    let issue_line = if ctx.system_references {
        format!("Issue: {}\n", ctx.issue_key)
    } else {
        String::new()
    };
    let mut body = format!(
        "{}\n\n{issue_line}PR state: {state}\nRange: {range}\n\n{}",
        outcome_headline(ctx),
        format_subjects(&ctx.subjects),
    );
    // SPEC-3.15.1 through SPEC-3.15.8 / SPEC-8.8.1 through SPEC-8.8.2: the step list sits between the commit subjects
    // and the SPEC-3.9.1 footer.
    if let Some(progress) = ctx.progress {
        body.push_str("\n\n");
        body.push_str(progress);
    }
    if !ctx.system_references {
        return body;
    }
    crate::run_footer::append_run(
        &body,
        ctx.public_url,
        ctx.run_id,
        ctx.started,
        "push-comment",
        None,
    )
}

/// One lock per scratch path, so posts for different PRs still run in parallel.
fn scratch_lock(path: &Path) -> std::sync::Arc<std::sync::Mutex<()>> {
    use std::collections::HashMap;
    use std::sync::{Arc, Mutex, OnceLock};
    static LOCKS: OnceLock<Mutex<HashMap<std::path::PathBuf, Arc<Mutex<()>>>>> = OnceLock::new();
    let mut locks = LOCKS
        .get_or_init(|| Mutex::new(HashMap::new()))
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    locks.entry(path.to_path_buf()).or_default().clone()
}

/// SPEC-8.8.1 through SPEC-8.8.2: post the push comment through `forge.pr_comment`, body written to
/// a scratch file under `scratch_dir` (the caller's choice of
/// [`crate::provider::cli::CliBackend::git_dir_scratch`]-style git-directory
/// scratch, or a temp directory when no workdir exists) and removed
/// afterward. Returns `None` on success, or the failure line the caller
/// folds into its own outcome comment on error; either way the push itself is
/// already done and is never undone here.
pub fn post(
    forge: &dyn Forge,
    host: &str,
    repo: &str,
    pr_number: u64,
    scratch_dir: &Path,
    ctx: &PushCommentContext<'_>,
) -> Option<String> {
    let body = build_body(ctx);
    let scratch = scratch_dir.join(format!(
        "claude-run-push-comment-{pr_number}-{}.md",
        ctx.event.label().replace([' ', '(', ')'], "_")
    ));
    // The name is fixed per PR and event, so two concurrent posts would write,
    // read and delete each other's file; hold the path's lock across all three.
    let _scratch_guard = scratch_lock(&scratch);
    let _held = _scratch_guard
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    if let Err(e) = std::fs::write(&scratch, &body) {
        tracing::error!(pr_number, event = ctx.event.label(), error = %e, "writing the push comment scratch file failed");
        return Some(format!(
            "PR comment for {} failed: writing the comment body failed: {e}",
            ctx.event.label()
        ));
    }
    let result = forge.pr_comment(host, repo, pr_number, &scratch);
    if let Err(e) = std::fs::remove_file(&scratch) {
        if e.kind() != std::io::ErrorKind::NotFound {
            tracing::error!(path = %scratch.display(), error = %e, "removing the push comment scratch file failed");
        }
    }
    match result {
        Ok(()) => None,
        Err(e) => {
            tracing::error!(pr_number, event = ctx.event.label(), error = %e, "posting the push comment failed");
            Some(format!("PR comment for {} failed: {e}", ctx.event.label()))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ctx<'a>(event: PushEvent, subjects: CommitSubjects) -> PushCommentContext<'a> {
        PushCommentContext {
            event,
            issue_key: "PROJ-447",
            draft: false,
            old_sha: Some("0123456789abcdef"),
            new_sha: Some("fedcba9876543210"),
            subjects,
            public_url: Some("https://claude-run.example.com"),
            run_id: Some(42),
            started: Some(
                chrono::DateTime::parse_from_rfc3339("2026-10-12T18:41:03Z")
                    .unwrap()
                    .with_timezone(&chrono::Utc),
            ),
            progress: None,
            system_references: true,
        }
    }

    /// SPEC-3.15.1 through SPEC-3.15.8 / SPEC-8.8.1 through SPEC-8.8.2: the list appears with the marker on the current
    /// step, before the SPEC-3.9.1 footer.
    #[test]
    fn the_step_list_precedes_the_footer_with_the_marker_on_the_current_step() {
        let list = "| # | Step | Type | Step time | Other time before | Total |\n\
                    | --- | --- | --- | --- | --- | --- |\n\
                    | 1 | Initial commit |  | 0:02 | 0:02 | 0:02 |\n\
                    | 2 | Checkpoint 1 |  | <-- This comment | <-- This comment | <-- This comment |\n\
                    | 3 | Checks 1 |  |  |  |  |";
        let mut c = ctx(
            PushEvent::CheckpointPush,
            CommitSubjects::Listed(vec!["Add thing".into()]),
        );
        c.progress = Some(list);
        let body = build_body(&c);
        let list_at = body.find(list).expect("the list is in the body");
        let footer_at = body.find("Run: ").expect("the footer is in the body");
        assert!(list_at < footer_at, "{body}");
        assert!(
            body.contains(
                "| 2 | Checkpoint 1 |  | <-- This comment | <-- This comment | <-- This comment |"
            ),
            "{body}"
        );
    }

    #[test]
    fn outcome_headline_names_the_commit_count_and_last_subject() {
        let body = build_body(&ctx(
            PushEvent::CheckpointPush,
            CommitSubjects::Listed(vec!["Add thing".into(), "Fix other thing".into()]),
        ));
        assert!(
            body.starts_with("checkpoint push, 2 commits pushed (last: \"Add thing\")."),
            "{body}"
        );
    }

    #[test]
    fn outcome_headline_handles_a_single_commit_in_singular() {
        let body = build_body(&ctx(
            PushEvent::CheckpointPush,
            CommitSubjects::Listed(vec!["Only commit".into()]),
        ));
        assert!(
            body.starts_with("checkpoint push, 1 commit pushed (last: \"Only commit\")."),
            "{body}"
        );
    }

    #[test]
    fn outcome_headline_handles_empty_subjects() {
        let body = build_body(&ctx(
            PushEvent::ResumedRunPush,
            CommitSubjects::Listed(vec![]),
        ));
        assert!(
            body.starts_with("resumed-run push, no new commits."),
            "{body}"
        );
    }

    #[test]
    fn outcome_headline_handles_unavailable_subjects() {
        let body = build_body(&ctx(
            PushEvent::BranchUpdatedFromBase,
            CommitSubjects::Unavailable,
        ));
        assert!(
            body.starts_with("branch updated from base, commit count unknown (no local clone)."),
            "{body}"
        );
    }

    #[test]
    fn every_event_label_appears_verbatim_in_its_own_body() {
        let events = [
            PushEvent::InitialPush,
            PushEvent::ResumedRunPush,
            PushEvent::TimeoutSalvagePush,
            PushEvent::CommentWebhookFixPush,
            PushEvent::MergedRemoteBranchBeforePush,
            PushEvent::BranchUpdatedFromBase,
            PushEvent::CheckpointPush,
            PushEvent::ConflictResolvePush,
        ];
        for event in events {
            let body = build_body(&ctx(event, CommitSubjects::Listed(vec!["one".into()])));
            assert!(
                body.starts_with(event.label()),
                "body for {event:?} did not open with its label: {body}"
            );
        }
    }

    /// SPEC-8.8.1: with system references off, no issue key and no run footer.
    #[test]
    fn body_omits_issue_key_and_footer_without_system_references() {
        let mut c = ctx(
            PushEvent::InitialPush,
            CommitSubjects::Listed(vec!["Add thing".into()]),
        );
        c.system_references = false;
        let body = build_body(&c);
        assert!(!body.contains("Issue:"), "{body}");
        assert!(!body.contains("PROJ-447"), "{body}");
        assert!(!body.contains("Run: "), "{body}");
        assert!(
            body.contains("PR state: ready") && body.contains("- Add thing"),
            "{body}"
        );
    }

    #[test]
    fn body_names_issue_key_range_subjects_and_footer() {
        let body = build_body(&ctx(
            PushEvent::InitialPush,
            CommitSubjects::Listed(vec!["Add thing".into(), "Fix other thing".into()]),
        ));
        assert!(body.contains("Issue: PROJ-447"));
        assert!(body.contains("PR state: ready"));
        assert!(body.contains("Range: 0123456789ab..fedcba987654"));
        assert!(body.contains("- Add thing"));
        assert!(body.contains("- Fix other thing"));
        assert!(body.contains("Run: https://claude-run.example.com/runs/42"));
        assert!(body.contains("Started: 2026-10-12T18:41:03Z"));
    }

    #[test]
    fn draft_state_is_named() {
        let mut c = ctx(PushEvent::InitialPush, CommitSubjects::Listed(vec![]));
        c.draft = true;
        let body = build_body(&c);
        assert!(body.contains("PR state: draft"));
    }

    /// Issue: names the caller's own issue key verbatim. Locks in the "no
    /// derivation from the tip commit body" guarantee: a commit that
    /// references another ticket (fixing in-flight work that closes
    /// #OTHER-999) must not have that ticket appear in Issue:.
    #[test]
    fn issue_key_is_passed_through_verbatim_regardless_of_commit_body() {
        let mut c = ctx(
            PushEvent::CheckpointPush,
            CommitSubjects::Listed(vec!["fix something that also closes #OTHER-999".into()]),
        );
        c.issue_key = "PROJ-165";
        let body = build_body(&c);
        assert!(body.contains("Issue: PROJ-165"), "{body}");
        assert!(
            !body.contains("Issue: OTHER-999"),
            "the Issue: line must not derive from commit subjects: {body}"
        );
    }

    #[test]
    fn new_branch_has_no_old_sha() {
        let mut c = ctx(PushEvent::InitialPush, CommitSubjects::Listed(vec![]));
        c.old_sha = None;
        let body = build_body(&c);
        assert!(body.contains("Range: (new branch) fedcba987654"));
    }

    #[test]
    fn no_new_commits_says_so() {
        let body = build_body(&ctx(
            PushEvent::ResumedRunPush,
            CommitSubjects::Listed(vec![]),
        ));
        assert!(body.contains("(no new commits)"));
    }

    #[test]
    fn unavailable_subjects_say_so_without_a_local_clone() {
        let body = build_body(&ctx(
            PushEvent::BranchUpdatedFromBase,
            CommitSubjects::Unavailable,
        ));
        assert!(body.contains("(commit subjects unavailable: no local clone for this operation)"));
    }

    #[test]
    fn more_than_twenty_commit_subjects_cap_with_a_count() {
        let subjects: Vec<String> = (1..=25).map(|i| format!("commit {i}")).collect();
        let body = build_body(&ctx(
            PushEvent::ResumedRunPush,
            CommitSubjects::Listed(subjects),
        ));
        let lines: Vec<&str> = body.lines().filter(|l| l.starts_with("- commit")).collect();
        assert_eq!(lines.len(), MAX_COMMIT_LINES);
        assert!(body.contains("- commit 1"));
        assert!(body.contains("- commit 20"));
        assert!(!body.contains("- commit 21"));
        assert!(body.contains("... and 5 more"));
    }

    #[test]
    fn exactly_twenty_commit_subjects_has_no_more_tail() {
        let subjects: Vec<String> = (1..=20).map(|i| format!("commit {i}")).collect();
        let body = build_body(&ctx(
            PushEvent::ResumedRunPush,
            CommitSubjects::Listed(subjects),
        ));
        assert!(!body.contains("more"));
    }

    struct FailingForge;
    impl Forge for FailingForge {
        fn create_pr(
            &self,
            _workdir: &Path,
            _host: &str,
            _strategy: crate::action::PrStrategy,
        ) -> crate::error::Result<crate::provider::PullRequest> {
            unreachable!()
        }
        fn clone_url(&self, _host: &str, _repo: &str) -> crate::error::Result<String> {
            unreachable!()
        }
        fn repo_access(&self, _host: &str, _repo: &str) -> crate::error::Result<()> {
            unreachable!()
        }
        fn list_open_prs(
            &self,
            _host: &str,
            _repo: &str,
        ) -> crate::error::Result<Vec<crate::provider::ForgePullRequest>> {
            unreachable!()
        }
        fn pr_ci_state(
            &self,
            _host: &str,
            _repo: &str,
            _pr_number: u64,
        ) -> crate::error::Result<String> {
            unreachable!()
        }
        fn issue_comment(
            &self,
            _host: &str,
            _repo: &str,
            _issue_number: u64,
            _body_file: &Path,
        ) -> crate::error::Result<()> {
            unreachable!()
        }
        fn pr_comment(
            &self,
            _host: &str,
            _repo: &str,
            _pr_number: u64,
            body_file: &Path,
        ) -> crate::error::Result<()> {
            // Read the body like a real forge, so a vanished scratch file shows as a different error.
            std::fs::read_to_string(body_file)?;
            Err(crate::error::Error::Other(anyhow::anyhow!(
                "pr comment boom"
            )))
        }
    }

    #[test]
    fn a_failed_pr_comment_is_reported_but_never_panics() {
        let dir = tempfile::tempdir().unwrap();
        let forge = FailingForge;
        let failure = post(
            &forge,
            "dev.a8n.run",
            "psa-systems/claude-run",
            7,
            dir.path(),
            &ctx(PushEvent::ResumedRunPush, CommitSubjects::Listed(vec![])),
        );
        let failure = failure.expect("a failing pr_comment call must be reported");
        assert!(failure.starts_with("PR comment for resumed-run push failed:"));
        assert!(failure.contains("pr comment boom"));
    }

    #[test]
    fn concurrent_posts_for_one_pr_and_event_never_lose_their_scratch_file() {
        let dir = tempfile::tempdir().unwrap();
        let forge = FailingForge;
        std::thread::scope(|scope| {
            for _ in 0..16 {
                scope.spawn(|| {
                    for _ in 0..50 {
                        let failure = post(
                            &forge,
                            "dev.a8n.run",
                            "psa-systems/claude-run",
                            7,
                            dir.path(),
                            &ctx(PushEvent::ResumedRunPush, CommitSubjects::Listed(vec![])),
                        )
                        .expect("a failing pr_comment call must be reported");
                        assert!(failure.contains("pr comment boom"), "{failure}");
                    }
                });
            }
        });
    }
}
