//! Async functions over [`DbPool`] for the CI-failure store
//! (`ci_failures`, `ci_failure_tests`, `ci_failure_runs`,
//! `agent_pull_requests`). Implements SPEC-3.5.14 through SPEC-3.5.18.
//! (`migrations/sqlite/0021_ci_failures.sql` and
//! `migrations/postgres/0002_ci_failures.sql`). Every statement goes through
//! [`db::q`], the dialect chokepoint every other module in the tree uses, so
//! this runs unchanged on either backend.

use sqlx::Row;

use crate::db::{self, DbPool};
use crate::error::Result;

/// SPEC-3.5.14 through SPEC-3.5.18: a `ci_failures` row a fingerprint matched, returned by [`find_match`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FailureMatch {
    pub id: i64,
    pub issue_key: Option<String>,
    pub state: String,
}

/// SPEC-3.5.14 through SPEC-3.5.18: a `ci_failures` row's own fields, without the derived match ranking.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct Failure {
    pub id: i64,
    pub repo: String,
    pub workflow_id: String,
    pub job_name: String,
    pub infra_kind: Option<String>,
    pub issue_key: Option<String>,
    pub state: String,
    /// SPEC-4.3.57 through SPEC-4.3.61: the triage bucket
    /// (`code_fix`/`human_action`/`transient`/`auto_fix`, `src/triage.rs`)
    /// computed at webhook-mint time. `None` for a row minted before this
    /// column existed, or adopted through the legacy YouTrack search (no
    /// triage ever ran for it).
    pub triage_bucket: Option<String>,
    pub created_at: String,
    pub updated_at: String,
}

/// SPEC-3.5.14 through SPEC-3.5.18: an `agent_pull_requests` row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AgentPullRequest {
    pub id: i64,
    pub action_name: String,
    pub issue_key: String,
    pub host: String,
    pub repo: String,
    pub pr_number: i64,
    pub head_branch: String,
    pub fix_attempts: i64,
    pub state: String,
    pub created_at: String,
    pub updated_at: String,
    /// True when this PR was opened by the timeout salvage path
    /// and not yet cleared by a resumed run's successful finish.
    /// Blocks automerge regardless of draft status. See `crate::db::flag`.
    pub salvaged: bool,
    /// True once `finalize` has observed `Finalized::CodeReview`
    /// for this PR, i.e. the run that owns it reported success and the PR was
    /// promoted to ready. A `ready` PR is still evaluated for automerge: the
    /// webhook decision path and the reconciler merge it once it is green and
    /// mergeable, subject to the same `salvaged`/`failed`/draft exclusions.
    pub ready: bool,
    /// SPEC-3.3.8 through SPEC-3.3.19: true once `finalize` has ended the run that
    /// owns this PR in `Failed` (a gate failure, `SPEC-3.3.20` through `SPEC-3.3.25`, included).
    /// Blocks automerge, whatever the PR's draft, mergeable, behind-base or
    /// CI state. Cleared only when a later run for the issue ends in Code
    /// Review (`clear_failed`); a re-queue that continues the same PR does
    /// not clear it by itself. See `crate::db::flag`.
    pub failed: bool,
    /// Automerge conflict auto-resolve runs dispatched for this
    /// PR, across every head commit. Capped by
    /// `webhook_comment.agent_conflict_resolve_attempts`.
    pub conflict_resolve_attempts: i64,
    /// When the latest conflict auto-resolve run was dispatched,
    /// `None` once it finished. A stamp older than the comment run's own
    /// timeout plus a margin is stale (a dropped or crashed run).
    pub conflict_resolve_started_at: Option<String>,
    /// The paths the last conflict auto-resolve run left
    /// unresolved; empty when it resolved them or never reported.
    pub conflict_files: Vec<String>,
}

fn failure_from_row(row: &sqlx::any::AnyRow) -> Result<Failure> {
    Ok(Failure {
        id: row.try_get("id")?,
        repo: row.try_get("repo")?,
        workflow_id: row.try_get("workflow_id")?,
        job_name: row.try_get("job_name")?,
        infra_kind: row.try_get("infra_kind")?,
        issue_key: row.try_get("issue_key")?,
        state: row.try_get("state")?,
        triage_bucket: row.try_get("triage_bucket")?,
        created_at: row.try_get("created_at")?,
        updated_at: row.try_get("updated_at")?,
    })
}

fn agent_pr_from_row(row: &sqlx::any::AnyRow) -> Result<AgentPullRequest> {
    Ok(AgentPullRequest {
        id: row.try_get("id")?,
        action_name: row.try_get("action_name")?,
        issue_key: row.try_get("issue_key")?,
        host: row.try_get("host")?,
        repo: row.try_get("repo")?,
        pr_number: row.try_get("pr_number")?,
        head_branch: row.try_get("head_branch")?,
        fix_attempts: row.try_get("fix_attempts")?,
        state: row.try_get("state")?,
        created_at: row.try_get("created_at")?,
        updated_at: row.try_get("updated_at")?,
        salvaged: db::flag(row, "salvaged")?,
        ready: db::flag(row, "ready")?,
        failed: db::flag(row, "failed")?,
        conflict_resolve_attempts: row.try_get("conflict_resolve_attempts")?,
        conflict_resolve_started_at: row.try_get("conflict_resolve_started_at")?,
        conflict_files: row
            .try_get::<Option<String>, _>("conflict_files")?
            .map(|s| {
                s.lines()
                    .map(str::trim)
                    .filter(|l| !l.is_empty())
                    .map(str::to_string)
                    .collect()
            })
            .unwrap_or_default(),
    })
}

/// Numeric priority a match's `state` sorts by: `open` first, then
/// `resolved`, then `pr_only`. Spelled as a `CASE` in SQL rather than fetched
/// and sorted in Rust, so the "ties go to the newest" tiebreak is one ORDER BY
/// rather than a second pass.
const STATE_PRIORITY_CASE: &str =
    "CASE state WHEN 'open' THEN 0 WHEN 'resolved' THEN 1 WHEN 'pr_only' THEN 2 ELSE 3 END";

/// SPEC-3.5.14 through SPEC-3.5.18: find the best `ci_failures` row that shares at least one test id with
/// `test_ids`, within the same `(repo, workflow_id, job_name)`. An `open`
/// match wins over `resolved`, which wins over `pr_only`; ties go to the
/// newest (`updated_at`).
pub async fn find_match(
    pool: &DbPool,
    repo: &str,
    workflow_id: &str,
    job_name: &str,
    test_ids: &[String],
) -> Result<Option<FailureMatch>> {
    if test_ids.is_empty() {
        return Ok(None);
    }
    let placeholders = vec!["?"; test_ids.len()].join(", ");
    let sql = format!(
        "SELECT f.id AS id, f.issue_key AS issue_key, f.state AS state \
         FROM ci_failures f \
         JOIN ci_failure_tests t ON t.failure_id = f.id \
         WHERE f.repo = ? AND f.workflow_id = ? AND f.job_name = ? AND t.test_id IN ({placeholders}) \
         ORDER BY {STATE_PRIORITY_CASE} ASC, f.updated_at DESC \
         LIMIT 1"
    );
    let sql = db::q(pool, &sql).into_owned();
    let mut query = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
        .bind(repo)
        .bind(workflow_id)
        .bind(job_name);
    for test_id in test_ids {
        query = query.bind(test_id);
    }
    let row = query.fetch_optional(pool).await?;
    Ok(match row {
        Some(row) => Some(FailureMatch {
            id: row.try_get("id")?,
            issue_key: row.try_get("issue_key")?,
            state: row.try_get("state")?,
        }),
        None => None,
    })
}

/// SPEC-3.5.14 through SPEC-3.5.18: fetch one `ci_failures` row by id.
pub async fn get_failure(pool: &DbPool, id: i64) -> Result<Option<Failure>> {
    let row = sqlx::query(sqlx::AssertSqlSafe(db::q(
        pool,
        "SELECT id, repo, workflow_id, job_name, infra_kind, issue_key, state, triage_bucket, created_at, updated_at \
         FROM ci_failures WHERE id = ?",
    ).into_owned()))
    .bind(id)
    .fetch_optional(pool)
    .await?;
    row.as_ref().map(failure_from_row).transpose()
}

/// SPEC-3.5.14 through SPEC-3.5.18: insert a new `ci_failures` row. Returns its id.
/// `triage_bucket` is the already-computed [`crate::triage::TriageBucket`]
/// wire value (SPEC-4.3.57 through SPEC-4.3.61) when the caller minted this row from
/// a triage verdict, `None` when no triage ran for it (a `pr_only` sighting,
/// or a legacy-adopted issue).
#[allow(clippy::too_many_arguments)]
pub async fn record_failure(
    pool: &DbPool,
    repo: &str,
    workflow_id: &str,
    job_name: &str,
    infra_kind: Option<&str>,
    issue_key: Option<&str>,
    state: &str,
    triage_bucket: Option<&str>,
    now: &str,
) -> Result<i64> {
    let id: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(db::q(
        pool,
        "INSERT INTO ci_failures (repo, workflow_id, job_name, infra_kind, issue_key, state, triage_bucket, created_at, updated_at) \
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?) RETURNING id",
    ).into_owned()))
    .bind(repo)
    .bind(workflow_id)
    .bind(job_name)
    .bind(infra_kind)
    .bind(issue_key)
    .bind(state)
    .bind(triage_bucket)
    .bind(now)
    .bind(now)
    .fetch_one(pool)
    .await?;
    Ok(id)
}

/// SPEC-3.5.14 through SPEC-3.5.18: add every id in `test_ids` to `failure_id`'s fingerprint. Idempotent: an id
/// already recorded on a repeat sighting is skipped rather than erroring.
pub async fn add_tests(pool: &DbPool, failure_id: i64, test_ids: &[String]) -> Result<()> {
    for test_id in test_ids {
        sqlx::query(sqlx::AssertSqlSafe(
            db::q(
                pool,
                "INSERT INTO ci_failure_tests (failure_id, test_id) VALUES (?, ?) \
             ON CONFLICT DO NOTHING",
            )
            .into_owned(),
        ))
        .bind(failure_id)
        .bind(test_id)
        .execute(pool)
        .await?;
    }
    Ok(())
}

/// SPEC-3.5.14 through SPEC-3.5.18: record one sighting of `failure_id`. Returns the new `ci_failure_runs` id.
pub async fn attach_run(
    pool: &DbPool,
    failure_id: i64,
    run_index: i64,
    commit_sha: &str,
    branch: &str,
    pr_number: Option<i64>,
    ts: &str,
) -> Result<i64> {
    let id: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(db::q(
        pool,
        "INSERT INTO ci_failure_runs (failure_id, run_index, commit_sha, branch, pr_number, ts) \
         VALUES (?, ?, ?, ?, ?, ?) RETURNING id",
    ).into_owned()))
    .bind(failure_id)
    .bind(run_index)
    .bind(commit_sha)
    .bind(branch)
    .bind(pr_number)
    .bind(ts)
    .fetch_one(pool)
    .await?;
    Ok(id)
}

/// SPEC-3.5.14 through SPEC-3.5.18: set `run_id`'s own failing-id fingerprint, newline-joined (fingerprint ids
/// never contain a newline; `find_match`'s test-id overlap match is unrelated
/// and never queries this column). only the agent-PR fix-attempt
/// flow needs one sighting's own fingerprint (to compare it against the
/// immediately previous sighting on the same PR), so this and
/// [`previous_run_test_ids`] are its only callers; every other `attach_run`
/// caller leaves the column null.
pub async fn set_run_test_ids(pool: &DbPool, run_id: i64, test_ids: &[String]) -> Result<()> {
    let joined = if test_ids.is_empty() {
        None
    } else {
        Some(test_ids.join("\n"))
    };
    sqlx::query(sqlx::AssertSqlSafe(
        db::q(pool, "UPDATE ci_failure_runs SET test_ids = ? WHERE id = ?").into_owned(),
    ))
    .bind(joined)
    .bind(run_id)
    .execute(pool)
    .await?;
    Ok(())
}

/// SPEC-3.5.14 through SPEC-3.5.18: `failure_id`'s previous sighting on `pr_number` (the newest
/// `ci_failure_runs` row strictly older than `before_run_id`) whose recorded
/// fingerprint is non-empty, as `(run_index, test_ids)`. `None` covers both
/// "no earlier sighting on this PR" and "the earlier sighting's fingerprint
/// was empty or never recorded": the latter must fall back
/// to the plain attempt-cap flow rather than comparing against a fingerprint
/// that isn't there.
pub async fn previous_run_test_ids(
    pool: &DbPool,
    failure_id: i64,
    pr_number: i64,
    before_run_id: i64,
) -> Result<Option<(i64, Vec<String>)>> {
    let row: Option<(i64, Option<String>)> = sqlx::query_as(sqlx::AssertSqlSafe(
        db::q(
            pool,
            "SELECT run_index, test_ids FROM ci_failure_runs \
         WHERE failure_id = ? AND pr_number = ? AND id < ? \
         ORDER BY id DESC LIMIT 1",
        )
        .into_owned(),
    ))
    .bind(failure_id)
    .bind(pr_number)
    .bind(before_run_id)
    .fetch_optional(pool)
    .await?;
    Ok(row.and_then(|(run_index, ids)| {
        ids.filter(|s| !s.is_empty())
            .map(|s| (run_index, s.split('\n').map(str::to_string).collect()))
    }))
}

/// Every earlier attempt's fingerprint on `pr_number` for
/// `failure_id`, oldest first, as `(run_index, test_ids)`; attempts with no
/// parsed test ids are left out.
pub async fn prior_run_test_ids(
    pool: &DbPool,
    failure_id: i64,
    pr_number: i64,
    before_run_id: i64,
) -> Result<Vec<(i64, Vec<String>)>> {
    let rows: Vec<(i64, Option<String>)> = sqlx::query_as(sqlx::AssertSqlSafe(
        db::q(
            pool,
            "SELECT run_index, test_ids FROM ci_failure_runs \
         WHERE failure_id = ? AND pr_number = ? AND id < ? \
         ORDER BY id",
        )
        .into_owned(),
    ))
    .bind(failure_id)
    .bind(pr_number)
    .bind(before_run_id)
    .fetch_all(pool)
    .await?;
    Ok(rows
        .into_iter()
        .filter_map(|(run_index, ids)| {
            ids.filter(|s| !s.is_empty())
                .map(|s| (run_index, s.split('\n').map(str::to_string).collect()))
        })
        .collect())
}

/// SPEC-3.5.14 through SPEC-3.5.18: point `failure_id` at `issue_key` (or clear it with `None`).
pub async fn set_issue(
    pool: &DbPool,
    failure_id: i64,
    issue_key: Option<&str>,
    now: &str,
) -> Result<()> {
    sqlx::query(sqlx::AssertSqlSafe(
        db::q(
            pool,
            "UPDATE ci_failures SET issue_key = ?, updated_at = ? WHERE id = ?",
        )
        .into_owned(),
    ))
    .bind(issue_key)
    .bind(now)
    .bind(failure_id)
    .execute(pool)
    .await?;
    Ok(())
}

/// SPEC-3.5.14 through SPEC-3.5.18: transition `failure_id` to `state` (`open`, `resolved`, `pr_only`).
pub async fn set_failure_state(
    pool: &DbPool,
    failure_id: i64,
    state: &str,
    now: &str,
) -> Result<()> {
    sqlx::query(sqlx::AssertSqlSafe(
        db::q(
            pool,
            "UPDATE ci_failures SET state = ?, updated_at = ? WHERE id = ?",
        )
        .into_owned(),
    ))
    .bind(state)
    .bind(now)
    .bind(failure_id)
    .execute(pool)
    .await?;
    Ok(())
}

/// SPEC-4.3.57 through SPEC-4.3.61: persist the triage bucket onto an existing row,
/// for the reopen path, which re-triages a resolved failure exactly as a
/// fresh mint would.
pub async fn set_failure_triage_bucket(
    pool: &DbPool,
    failure_id: i64,
    triage_bucket: &str,
    now: &str,
) -> Result<()> {
    sqlx::query(sqlx::AssertSqlSafe(
        db::q(
            pool,
            "UPDATE ci_failures SET triage_bucket = ?, updated_at = ? WHERE id = ?",
        )
        .into_owned(),
    ))
    .bind(triage_bucket)
    .bind(now)
    .bind(failure_id)
    .execute(pool)
    .await?;
    Ok(())
}

/// SPEC-3.12.9: store the infrastructure `kind` on an existing failure
/// row, so a failure first recorded before the condition was recognised still
/// shows its category on the dashboard and in the Reports failure causes.
pub async fn set_infra_kind(pool: &DbPool, failure_id: i64, kind: &str, now: &str) -> Result<()> {
    sqlx::query(sqlx::AssertSqlSafe(
        db::q(
            pool,
            "UPDATE ci_failures SET infra_kind = ?, updated_at = ? WHERE id = ?",
        )
        .into_owned(),
    ))
    .bind(kind)
    .bind(now)
    .bind(failure_id)
    .execute(pool)
    .await?;
    Ok(())
}

/// SPEC-3.5.14 through SPEC-3.5.18: every distinct branch `failure_id` has been seen on, sorted.
pub async fn distinct_branches(pool: &DbPool, failure_id: i64) -> Result<Vec<String>> {
    let branches: Vec<String> = sqlx::query_scalar(sqlx::AssertSqlSafe(
        db::q(
            pool,
            "SELECT DISTINCT branch FROM ci_failure_runs WHERE failure_id = ? ORDER BY branch",
        )
        .into_owned(),
    ))
    .bind(failure_id)
    .fetch_all(pool)
    .await?;
    Ok(branches)
}

/// SPEC-3.5.1 through SPEC-3.5.18 / SPEC-3.5.14 through SPEC-3.5.18: the `ci_failures` row currently claimed by `issue_key`, if any (
/// used to find or lazily create the store row backing an agent's own PR, whose
/// `ci_failures` row is addressed by issue key rather than by test overlap).
pub async fn failure_for_issue(pool: &DbPool, issue_key: &str) -> Result<Option<Failure>> {
    let row = sqlx::query(sqlx::AssertSqlSafe(db::q(
        pool,
        "SELECT id, repo, workflow_id, job_name, infra_kind, issue_key, state, triage_bucket, created_at, updated_at \
         FROM ci_failures WHERE issue_key = ?",
    ).into_owned()))
    .bind(issue_key)
    .fetch_optional(pool)
    .await?;
    row.as_ref().map(failure_from_row).transpose()
}

/// SPEC-3.5.1 through SPEC-3.5.18 / SPEC-3.5.14 through SPEC-3.5.18: every distinct non-null PR number `failure_id` has been seen sighted on,
/// sorted. Used to comment the same issue link onto every open
/// PR a `pr_only` failure's two distinct branches turned out to be on.
pub async fn pr_numbers_for_failure(pool: &DbPool, failure_id: i64) -> Result<Vec<i64>> {
    let numbers: Vec<i64> = sqlx::query_scalar(sqlx::AssertSqlSafe(
        db::q(
            pool,
            "SELECT DISTINCT pr_number FROM ci_failure_runs \
         WHERE failure_id = ? AND pr_number IS NOT NULL ORDER BY pr_number",
        )
        .into_owned(),
    ))
    .bind(failure_id)
    .fetch_all(pool)
    .await?;
    Ok(numbers)
}

/// SPEC-3.5.1 through SPEC-3.5.18 / SPEC-3.5.14 through SPEC-3.5.18: every run index `failure_id` was sighted at on PR `pr_number`, sorted.
/// Used to list every fix attempt's run when an agent's own PR
/// hits the `agent_pr_fix_attempts` ceiling and is flagged `Needs Review`.
pub async fn run_indexes_for_failure_pr(
    pool: &DbPool,
    failure_id: i64,
    pr_number: i64,
) -> Result<Vec<i64>> {
    let indexes: Vec<i64> = sqlx::query_scalar(sqlx::AssertSqlSafe(
        db::q(
            pool,
            "SELECT run_index FROM ci_failure_runs \
         WHERE failure_id = ? AND pr_number = ? ORDER BY run_index",
        )
        .into_owned(),
    ))
    .bind(failure_id)
    .bind(pr_number)
    .fetch_all(pool)
    .await?;
    Ok(indexes)
}

/// SPEC-3.5.14 through SPEC-3.5.18: `ci_failures` rows for `mcp stdio`'s `list_ci_failures` tool, newest first.
/// `state` narrows to one `state` value (`open` / `resolved` / `pr_only`); with
/// `None` every state is returned.
pub async fn list_failures(pool: &DbPool, state: Option<&str>, limit: i64) -> Result<Vec<Failure>> {
    let sql = match state {
        Some(_) => {
            "SELECT id, repo, workflow_id, job_name, infra_kind, issue_key, state, triage_bucket, \
             created_at, updated_at FROM ci_failures WHERE state = ? \
             ORDER BY updated_at DESC LIMIT ?"
        }
        None => {
            "SELECT id, repo, workflow_id, job_name, infra_kind, issue_key, state, triage_bucket, \
             created_at, updated_at FROM ci_failures ORDER BY updated_at DESC LIMIT ?"
        }
    };
    let dialect_sql = db::q(pool, sql);
    let mut query = sqlx::query(sqlx::AssertSqlSafe(dialect_sql.as_ref()));
    if let Some(s) = state {
        query = query.bind(s);
    }
    let rows = query.bind(limit).fetch_all(pool).await?;
    rows.iter().map(failure_from_row).collect()
}

/// SPEC-4.3.57 through SPEC-4.3.61: the dashboard's CI-failures listing. `state`
/// filters on the stored lifecycle `state` (`open`/`resolved`/`pr_only`),
/// `bucket` filters on the persisted triage bucket
/// (`code_fix`/`human_action`/`transient`/`auto_fix`), and `repo` narrows to
/// one repository; each `None` is "no filter" and the three narrow
/// independently of one another. Newest first.
pub async fn list_failures_for_dashboard(
    pool: &DbPool,
    state: Option<&str>,
    bucket: Option<&str>,
    repo: Option<&str>,
    limit: i64,
) -> Result<Vec<Failure>> {
    let mut conds: Vec<&str> = Vec::new();
    let mut binds: Vec<&str> = Vec::new();
    if let Some(s) = state {
        conds.push("state = ?");
        binds.push(s);
    }
    if let Some(b) = bucket {
        conds.push("triage_bucket = ?");
        binds.push(b);
    }
    if let Some(r) = repo {
        conds.push("repo = ?");
        binds.push(r);
    }
    let where_clause = if conds.is_empty() {
        String::new()
    } else {
        format!(" WHERE {}", conds.join(" AND "))
    };
    let sql = format!(
        "SELECT id, repo, workflow_id, job_name, infra_kind, issue_key, state, triage_bucket, \
         created_at, updated_at FROM ci_failures{where_clause} ORDER BY updated_at DESC LIMIT ?"
    );
    let dialect_sql = db::q(pool, &sql).into_owned();
    let mut query = sqlx::query(sqlx::AssertSqlSafe(dialect_sql.as_str()));
    for b in &binds {
        query = query.bind(*b);
    }
    let rows = query.bind(limit).fetch_all(pool).await?;
    rows.iter().map(failure_from_row).collect()
}

/// SPEC-4.3.57 through SPEC-4.3.61: distinct repos with at least one `ci_failures` row,
/// alphabetically, for the dashboard's repository filter dropdown.
pub async fn distinct_failure_repos(pool: &DbPool) -> Result<Vec<String>> {
    let rows: Vec<String> = sqlx::query_scalar(sqlx::AssertSqlSafe(
        db::q(pool, "SELECT DISTINCT repo FROM ci_failures ORDER BY repo").into_owned(),
    ))
    .fetch_all(pool)
    .await?;
    Ok(rows)
}

/// SPEC-3.5.14 through SPEC-3.5.18: record a PR the agent opened. `salvaged` is true for a timeout-salvage PR
/// (`Finalized::TimedOut`), false otherwise. Returns its
/// `agent_pull_requests` id.
#[allow(clippy::too_many_arguments)]
pub async fn record_agent_pr(
    pool: &DbPool,
    action_name: &str,
    issue_key: &str,
    host: &str,
    repo: &str,
    pr_number: i64,
    head_branch: &str,
    state: &str,
    salvaged: bool,
    now: &str,
) -> Result<i64> {
    let id: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(db::q(
        pool,
        "INSERT INTO agent_pull_requests \
         (action_name, issue_key, host, repo, pr_number, head_branch, fix_attempts, state, salvaged, created_at, updated_at) \
         VALUES (?, ?, ?, ?, ?, ?, 0, ?, ?, ?, ?) RETURNING id",
    ).into_owned()))
    .bind(action_name)
    .bind(issue_key)
    .bind(host)
    .bind(repo)
    .bind(pr_number)
    .bind(head_branch)
    .bind(state)
    .bind(salvaged as i64)
    .bind(now)
    .bind(now)
    .fetch_one(pool)
    .await?;
    Ok(id)
}

/// Set `id`'s `ready` flag. Called once `finalize` returns
/// `Finalized::CodeReview`, fresh or resumed: the run reported success and
/// the PR was promoted to ready, so there is nothing left for the agent to
/// do on this PR. Never cleared: a later re-queue that resumes this same PR
/// (another `CodeReview`) is a harmless no-op write.
pub async fn mark_ready(pool: &DbPool, id: i64, now: &str) -> Result<()> {
    sqlx::query(sqlx::AssertSqlSafe(
        db::q(
            pool,
            "UPDATE agent_pull_requests SET ready = 1, updated_at = ? WHERE id = ?",
        )
        .into_owned(),
    ))
    .bind(now)
    .bind(id)
    .execute(pool)
    .await?;
    Ok(())
}

/// SPEC-3.5.14 through SPEC-3.5.18: clear `id`'s `salvaged` flag: called only from the resumed-success path,
/// once a resumed run on a salvaged PR finishes successfully.
pub async fn clear_salvaged(pool: &DbPool, id: i64, now: &str) -> Result<()> {
    sqlx::query(sqlx::AssertSqlSafe(
        db::q(
            pool,
            "UPDATE agent_pull_requests SET salvaged = 0, updated_at = ? WHERE id = ?",
        )
        .into_owned(),
    ))
    .bind(now)
    .bind(id)
    .execute(pool)
    .await?;
    Ok(())
}

/// SPEC-3.3.8 through SPEC-3.3.19: set `id`'s `failed` flag. Called whenever
/// `finalize` returns `Finalized::Failed` for a run whose issue has this
/// recorded PR (a gate failure, `SPEC-3.3.20` through `SPEC-3.3.25`, included). While set, automerge
/// (the webhook decision path and the periodic reconciler) takes no action on
/// the PR. Cleared only by [`clear_failed`], once a later run for the issue
/// ends in Code Review.
pub async fn mark_failed(pool: &DbPool, id: i64, now: &str) -> Result<()> {
    sqlx::query(sqlx::AssertSqlSafe(
        db::q(
            pool,
            "UPDATE agent_pull_requests SET failed = 1, updated_at = ? WHERE id = ?",
        )
        .into_owned(),
    ))
    .bind(now)
    .bind(id)
    .execute(pool)
    .await?;
    Ok(())
}

/// SPEC-3.3.8 through SPEC-3.3.19: clear `id`'s `failed` flag. Called once
/// `finalize` returns `Finalized::CodeReview` for the PR, fresh or resumed:
/// the run that owns it succeeded, so the automerge block a prior `Failed`
/// run left behind no longer applies.
pub async fn clear_failed(pool: &DbPool, id: i64, now: &str) -> Result<()> {
    sqlx::query(sqlx::AssertSqlSafe(
        db::q(
            pool,
            "UPDATE agent_pull_requests SET failed = 0, updated_at = ? WHERE id = ?",
        )
        .into_owned(),
    ))
    .bind(now)
    .bind(id)
    .execute(pool)
    .await?;
    Ok(())
}

/// SPEC-3.5.14 through SPEC-3.5.18: the agent's PR at `(host, repo, pr_number)`, the unique key a PR is
/// addressed by regardless of which issue currently claims it.
pub async fn agent_pr(
    pool: &DbPool,
    host: &str,
    repo: &str,
    pr_number: i64,
) -> Result<Option<AgentPullRequest>> {
    let row = sqlx::query(sqlx::AssertSqlSafe(db::q(
        pool,
        "SELECT id, action_name, issue_key, host, repo, pr_number, head_branch, fix_attempts, state, salvaged, ready, failed, created_at, updated_at, \
         conflict_resolve_attempts, conflict_resolve_started_at, conflict_files \
         FROM agent_pull_requests WHERE host = ? AND repo = ? AND pr_number = ?",
    ).into_owned()))
    .bind(host)
    .bind(repo)
    .bind(pr_number)
    .fetch_optional(pool)
    .await?;
    row.as_ref().map(agent_pr_from_row).transpose()
}

/// SPEC-3.17.14: the agent's PR on `(host, repo)` whose head branch is `branch`, preferring an `open`
/// row, for a peer's PR-form work query that names the branch instead of the number.
pub async fn agent_pr_by_branch(
    pool: &DbPool,
    host: &str,
    repo: &str,
    branch: &str,
) -> Result<Option<AgentPullRequest>> {
    let row = sqlx::query(sqlx::AssertSqlSafe(db::q(
        pool,
        "SELECT id, action_name, issue_key, host, repo, pr_number, head_branch, fix_attempts, state, salvaged, ready, failed, created_at, updated_at, \
         conflict_resolve_attempts, conflict_resolve_started_at, conflict_files \
         FROM agent_pull_requests WHERE host = ? AND repo = ? AND head_branch = ? \
         ORDER BY CASE WHEN state = 'open' THEN 0 ELSE 1 END, updated_at DESC LIMIT 1",
    ).into_owned()))
    .bind(host)
    .bind(repo)
    .bind(branch)
    .fetch_optional(pool)
    .await?;
    row.as_ref().map(agent_pr_from_row).transpose()
}

/// SPEC-3.5.14 through SPEC-3.5.18: the agent PR filed against `issue_key` that a re-queue should continue:
/// the `open` row when one exists (an issue carries at most one open agent PR
/// at a time), falling back to the most recently updated row otherwise. Over
/// an issue's lifetime more than one row can accumulate (an earlier PR closed
/// or superseded, then a later one opened); ordering by `updated_at` alone
/// picks whichever row was touched most recently regardless of `state`; a
/// `closed`/`merged` row from an older PR can easily have a newer
/// `updated_at` than a currently-`open` row that has not been touched since
/// it was recorded, so `resolve_pr_resume` would read that stale
/// row, see `state != "open"`, and fall back to a fresh pickup - opening a
/// second PR for an issue that still has one open. Preferring any `open` row
/// first closes that gap.
pub async fn agent_pr_for_issue(
    pool: &DbPool,
    issue_key: &str,
) -> Result<Option<AgentPullRequest>> {
    let row = sqlx::query(sqlx::AssertSqlSafe(db::q(
        pool,
        "SELECT id, action_name, issue_key, host, repo, pr_number, head_branch, fix_attempts, state, salvaged, ready, failed, created_at, updated_at, \
         conflict_resolve_attempts, conflict_resolve_started_at, conflict_files \
         FROM agent_pull_requests WHERE issue_key = ? \
         ORDER BY CASE WHEN state = 'open' THEN 0 ELSE 1 END, updated_at DESC LIMIT 1",
    ).into_owned()))
    .bind(issue_key)
    .fetch_optional(pool)
    .await?;
    row.as_ref().map(agent_pr_from_row).transpose()
}

/// SPEC-3.3.8 through SPEC-3.3.19 / SPEC-3.5.14 through SPEC-3.5.18: every `agent_pull_requests` row still `open`, for the
/// reconciler: a webhook is the low-latency trigger for automerge, but a
/// missed delivery must not leave a green PR stuck at Code Review forever, so
/// the reconciler walks this list on its own tick independent of any webhook.
pub async fn open_agent_prs(pool: &DbPool) -> Result<Vec<AgentPullRequest>> {
    let rows = sqlx::query(sqlx::AssertSqlSafe(db::q(
        pool,
        "SELECT id, action_name, issue_key, host, repo, pr_number, head_branch, fix_attempts, state, salvaged, ready, failed, created_at, updated_at, \
         conflict_resolve_attempts, conflict_resolve_started_at, conflict_files \
         FROM agent_pull_requests WHERE state = 'open' ORDER BY id",
    ).into_owned()))
    .fetch_all(pool)
    .await?;
    rows.iter().map(agent_pr_from_row).collect()
}

/// SPEC-3.17.16: set `id`'s `fix_attempts` to `attempts`, for a PR adopted from a peer with the peer's count.
pub async fn set_fix_attempts(pool: &DbPool, id: i64, attempts: i64, now: &str) -> Result<()> {
    sqlx::query(sqlx::AssertSqlSafe(
        db::q(
            pool,
            "UPDATE agent_pull_requests SET fix_attempts = ?, updated_at = ? WHERE id = ?",
        )
        .into_owned(),
    ))
    .bind(attempts)
    .bind(now)
    .bind(id)
    .execute(pool)
    .await?;
    Ok(())
}

/// SPEC-3.5.1 through SPEC-3.5.18 / SPEC-3.5.14 through SPEC-3.5.18: increment `id`'s `fix_attempts` by one.
pub async fn bump_fix_attempts(pool: &DbPool, id: i64, now: &str) -> Result<()> {
    sqlx::query(sqlx::AssertSqlSafe(db::q(
        pool,
        "UPDATE agent_pull_requests SET fix_attempts = fix_attempts + 1, updated_at = ? WHERE id = ?",
    ).into_owned()))
    .bind(now)
    .bind(id)
    .execute(pool)
    .await?;
    Ok(())
}

/// Record one dispatched automerge conflict auto-resolve run on
/// row `id`: bump `conflict_resolve_attempts` and stamp
/// `conflict_resolve_started_at` with `now`, marking it in flight.
pub async fn begin_conflict_resolve(pool: &DbPool, id: i64, now: &str) -> Result<()> {
    sqlx::query(sqlx::AssertSqlSafe(db::q(
        pool,
        "UPDATE agent_pull_requests SET conflict_resolve_attempts = conflict_resolve_attempts + 1, \
         conflict_resolve_started_at = ?, updated_at = ? WHERE id = ?",
    ).into_owned()))
    .bind(now)
    .bind(now)
    .bind(id)
    .execute(pool)
    .await?;
    Ok(())
}

/// A conflict auto-resolve run on `(host, repo, pr_number)`
/// finished: clear its in-flight stamp and record the paths it left
/// unresolved (empty when it resolved them, or when the run never got far
/// enough to tell). A PR with no row (not an agent PR) is a no-op.
pub async fn finish_conflict_resolve(
    pool: &DbPool,
    host: &str,
    repo: &str,
    pr_number: i64,
    unresolved: &[String],
    now: &str,
) -> Result<()> {
    let files = (!unresolved.is_empty()).then(|| unresolved.join("\n"));
    sqlx::query(sqlx::AssertSqlSafe(db::q(
        pool,
        "UPDATE agent_pull_requests SET conflict_resolve_started_at = NULL, conflict_files = ?, \
         updated_at = ? WHERE host = ? AND repo = ? AND pr_number = ?",
    ).into_owned()))
    .bind(files)
    .bind(now)
    .bind(host)
    .bind(repo)
    .bind(pr_number)
    .execute(pool)
    .await?;
    Ok(())
}

/// SPEC-3.5.14 through SPEC-3.5.18: transition `id` to `state` (`open`, `merged`, `closed`).
pub async fn set_agent_pr_state(pool: &DbPool, id: i64, state: &str, now: &str) -> Result<()> {
    sqlx::query(sqlx::AssertSqlSafe(
        db::q(
            pool,
            "UPDATE agent_pull_requests SET state = ?, updated_at = ? WHERE id = ?",
        )
        .into_owned(),
    ))
    .bind(state)
    .bind(now)
    .bind(id)
    .execute(pool)
    .await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::test_pool;

    async fn seed_failure(
        pool: &DbPool,
        repo: &str,
        workflow_id: &str,
        job_name: &str,
        test_ids: &[&str],
        state: &str,
        updated_at: &str,
    ) -> i64 {
        let id = record_failure(
            pool,
            repo,
            workflow_id,
            job_name,
            None,
            None,
            state,
            None,
            updated_at,
        )
        .await
        .unwrap();
        let ids: Vec<String> = test_ids.iter().map(|s| s.to_string()).collect();
        add_tests(pool, id, &ids).await.unwrap();
        // record_failure always stamps `now` for both timestamps; tests that
        // need a specific updated_at (for the tie-break case) set it directly.
        sqlx::query(sqlx::AssertSqlSafe(
            db::q(pool, "UPDATE ci_failures SET updated_at = ? WHERE id = ?").into_owned(),
        ))
        .bind(updated_at)
        .bind(id)
        .execute(pool)
        .await
        .unwrap();
        id
    }

    /// [`seed_failure`] plus a persisted triage bucket, for tests of the
    /// SPEC-4.3.57 through SPEC-4.3.61 bucket filter.
    #[allow(clippy::too_many_arguments)]
    async fn seed_failure_with_bucket(
        pool: &DbPool,
        repo: &str,
        workflow_id: &str,
        job_name: &str,
        test_ids: &[&str],
        state: &str,
        bucket: &str,
        updated_at: &str,
    ) -> i64 {
        let id = seed_failure(
            pool,
            repo,
            workflow_id,
            job_name,
            test_ids,
            state,
            updated_at,
        )
        .await;
        set_failure_triage_bucket(pool, id, bucket, updated_at)
            .await
            .unwrap();
        id
    }

    #[tokio::test]
    async fn one_shared_test_id_matches() {
        let pool = test_pool().await;
        let id = seed_failure(
            &pool,
            "acme/widgets",
            "checks.yml",
            "test",
            &["lib::a", "lib::b"],
            "open",
            "2026-09-01T00:00:00Z",
        )
        .await;

        let found = find_match(
            &pool,
            "acme/widgets",
            "checks.yml",
            "test",
            &["lib::b".to_string(), "lib::c".to_string()],
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(found.id, id);
        assert_eq!(found.state, "open");
    }

    #[tokio::test]
    async fn no_shared_test_id_does_not_match() {
        let pool = test_pool().await;
        seed_failure(
            &pool,
            "acme/widgets",
            "checks.yml",
            "test",
            &["lib::a"],
            "open",
            "2026-09-01T00:00:00Z",
        )
        .await;

        let found = find_match(
            &pool,
            "acme/widgets",
            "checks.yml",
            "test",
            &["lib::z".to_string()],
        )
        .await
        .unwrap();
        assert_eq!(found, None);
    }

    #[tokio::test]
    async fn the_same_tests_under_a_different_job_do_not_match() {
        let pool = test_pool().await;
        seed_failure(
            &pool,
            "acme/widgets",
            "checks.yml",
            "test",
            &["lib::a"],
            "open",
            "2026-09-01T00:00:00Z",
        )
        .await;

        let found = find_match(
            &pool,
            "acme/widgets",
            "checks.yml",
            "lint",
            &["lib::a".to_string()],
        )
        .await
        .unwrap();
        assert_eq!(found, None);
    }

    #[tokio::test]
    async fn open_is_preferred_over_resolved() {
        let pool = test_pool().await;
        let resolved_id = seed_failure(
            &pool,
            "acme/widgets",
            "checks.yml",
            "test",
            &["lib::a"],
            "resolved",
            "2026-09-05T00:00:00Z",
        )
        .await;
        let open_id = seed_failure(
            &pool,
            "acme/widgets",
            "checks.yml",
            "test",
            &["lib::a"],
            "open",
            "2026-09-01T00:00:00Z",
        )
        .await;
        assert_ne!(resolved_id, open_id);

        let found = find_match(
            &pool,
            "acme/widgets",
            "checks.yml",
            "test",
            &["lib::a".to_string()],
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(found.id, open_id);
        assert_eq!(found.state, "open");
    }

    #[tokio::test]
    async fn ties_go_to_the_newest() {
        let pool = test_pool().await;
        let older = seed_failure(
            &pool,
            "acme/widgets",
            "checks.yml",
            "test",
            &["lib::a"],
            "open",
            "2026-09-01T00:00:00Z",
        )
        .await;
        let newer = seed_failure(
            &pool,
            "acme/widgets",
            "checks.yml",
            "test",
            &["lib::a"],
            "open",
            "2026-09-05T00:00:00Z",
        )
        .await;
        assert_ne!(older, newer);

        let found = find_match(
            &pool,
            "acme/widgets",
            "checks.yml",
            "test",
            &["lib::a".to_string()],
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(found.id, newer);
    }

    #[tokio::test]
    async fn attach_run_and_distinct_branches_roundtrip() {
        let pool = test_pool().await;
        let id = record_failure(
            &pool,
            "acme/widgets",
            "checks.yml",
            "test",
            None,
            None,
            "open",
            None,
            "2026-09-01T00:00:00Z",
        )
        .await
        .unwrap();
        attach_run(&pool, id, 1, "abc123", "main", None, "2026-09-01T00:00:00Z")
            .await
            .unwrap();
        attach_run(
            &pool,
            id,
            2,
            "def456",
            "feature/x",
            Some(42),
            "2026-09-02T00:00:00Z",
        )
        .await
        .unwrap();
        attach_run(&pool, id, 3, "ghi789", "main", None, "2026-09-03T00:00:00Z")
            .await
            .unwrap();

        let branches = distinct_branches(&pool, id).await.unwrap();
        assert_eq!(branches, vec!["feature/x".to_string(), "main".to_string()]);
    }

    #[tokio::test]
    async fn previous_run_test_ids_reads_back_the_immediately_prior_sighting_on_the_pr() {
        let pool = test_pool().await;
        let id = record_failure(
            &pool,
            "acme/widgets",
            "checks.yml",
            "test",
            None,
            None,
            "open",
            None,
            "2026-09-01T00:00:00Z",
        )
        .await
        .unwrap();
        let run_1 = attach_run(
            &pool,
            id,
            1,
            "abc123",
            "fix/x",
            Some(42),
            "2026-09-01T00:00:00Z",
        )
        .await
        .unwrap();
        set_run_test_ids(&pool, run_1, &["mod_a::t1".to_string()])
            .await
            .unwrap();
        let run_2 = attach_run(
            &pool,
            id,
            2,
            "def456",
            "fix/x",
            Some(42),
            "2026-09-02T00:00:00Z",
        )
        .await
        .unwrap();

        let (prev_index, prev_ids) = previous_run_test_ids(&pool, id, 42, run_2)
            .await
            .unwrap()
            .expect("run 1's fingerprint");
        assert_eq!(prev_index, 1);
        assert_eq!(prev_ids, vec!["mod_a::t1".to_string()]);

        // No sighting older than run 1 on this PR.
        assert_eq!(
            previous_run_test_ids(&pool, id, 42, run_1).await.unwrap(),
            None
        );

        // A never-recorded (null) fingerprint on the prior sighting falls
        // back to "no previous fingerprint" rather than looking like a match.
        let run_3 = attach_run(
            &pool,
            id,
            3,
            "ghi789",
            "fix/y",
            Some(43),
            "2026-09-03T00:00:00Z",
        )
        .await
        .unwrap();
        let run_4 = attach_run(
            &pool,
            id,
            4,
            "jkl012",
            "fix/y",
            Some(43),
            "2026-09-04T00:00:00Z",
        )
        .await
        .unwrap();
        let _ = run_3;
        assert_eq!(
            previous_run_test_ids(&pool, id, 43, run_4).await.unwrap(),
            None
        );
    }

    #[tokio::test]
    async fn set_issue_and_set_failure_state_roundtrip() {
        let pool = test_pool().await;
        let id = record_failure(
            &pool,
            "acme/widgets",
            "checks.yml",
            "test",
            None,
            None,
            "open",
            None,
            "2026-09-01T00:00:00Z",
        )
        .await
        .unwrap();

        set_issue(&pool, id, Some("PROJ-999"), "2026-09-02T00:00:00Z")
            .await
            .unwrap();
        set_failure_state(&pool, id, "resolved", "2026-09-03T00:00:00Z")
            .await
            .unwrap();

        let failure = get_failure(&pool, id).await.unwrap().unwrap();
        assert_eq!(failure.issue_key, Some("PROJ-999".to_string()));
        assert_eq!(failure.state, "resolved");
        assert_eq!(failure.updated_at, "2026-09-03T00:00:00Z");
    }

    #[tokio::test]
    async fn agent_pr_roundtrip_and_bump_and_state() {
        let pool = test_pool().await;
        let id = record_agent_pr(
            &pool,
            "youtrack",
            "PROJ-42",
            "dev.a8n.run",
            "contoso/claude-run",
            17,
            "fix/PROJ-42",
            "open",
            false,
            "2026-09-01T00:00:00Z",
        )
        .await
        .unwrap();

        let by_pr = agent_pr(&pool, "dev.a8n.run", "contoso/claude-run", 17)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(by_pr.id, id);
        assert_eq!(by_pr.fix_attempts, 0);
        assert!(!by_pr.salvaged);

        let by_issue = agent_pr_for_issue(&pool, "PROJ-42").await.unwrap().unwrap();
        assert_eq!(by_issue.id, id);

        bump_fix_attempts(&pool, id, "2026-09-02T00:00:00Z")
            .await
            .unwrap();
        set_agent_pr_state(&pool, id, "merged", "2026-09-03T00:00:00Z")
            .await
            .unwrap();

        let after = agent_pr(&pool, "dev.a8n.run", "contoso/claude-run", 17)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(after.fix_attempts, 1);
        assert_eq!(after.state, "merged");
        assert_eq!(after.updated_at, "2026-09-03T00:00:00Z");
    }

    /// An issue that has accumulated more than one
    /// `agent_pull_requests` row over its lifetime (an earlier PR closed or
    /// superseded, then a later one opened) must still resume its genuinely
    /// `open` PR even when an older, now-`closed` row was touched more
    /// recently (`updated_at`) than the open one - e.g. a human closing a
    /// stale PR well after a fresh checkpoint PR was recorded. Before this
    /// fix, `agent_pr_for_issue`'s plain `ORDER BY updated_at DESC` picked the
    /// newer-but-closed row, so `resolve_pr_resume` fell back to a fresh
    /// pickup and opened a second PR for an issue that still had one open.
    #[tokio::test]
    async fn agent_pr_for_issue_prefers_the_open_row_over_a_newer_closed_one() {
        let pool = test_pool().await;
        let old_id = record_agent_pr(
            &pool,
            "youtrack",
            "PROJ-469",
            "dev.a8n.run",
            "contoso/claude-run",
            24,
            "fix/proj-469-github-adopt-open-pr",
            "open",
            false,
            "2026-10-01T00:00:00Z",
        )
        .await
        .unwrap();
        let open_id = record_agent_pr(
            &pool,
            "youtrack",
            "PROJ-469",
            "dev.a8n.run",
            "contoso/claude-run",
            75,
            "fix/proj-469-github-adopt-open-pr",
            "open",
            true,
            "2026-10-27T22:14:19Z",
        )
        .await
        .unwrap();
        // The older PR #24 is closed well after #75 was recorded, so its
        // `updated_at` is now the newest of the two.
        set_agent_pr_state(&pool, old_id, "closed", "2026-10-27T23:00:00Z")
            .await
            .unwrap();

        let by_issue = agent_pr_for_issue(&pool, "PROJ-469")
            .await
            .unwrap()
            .expect("an open row exists for this issue");
        assert_eq!(
            by_issue.id, open_id,
            "the open PR #75 row must win over the newer-but-closed PR #24 row"
        );
        assert_eq!(by_issue.state, "open");
    }

    #[tokio::test]
    async fn salvaged_flag_roundtrips_and_clears() {
        let pool = test_pool().await;
        let id = record_agent_pr(
            &pool,
            "youtrack",
            "PROJ-43",
            "dev.a8n.run",
            "contoso/claude-run",
            18,
            "fix/PROJ-43",
            "open",
            true,
            "2026-09-01T00:00:00Z",
        )
        .await
        .unwrap();

        let salvaged = agent_pr(&pool, "dev.a8n.run", "contoso/claude-run", 18)
            .await
            .unwrap()
            .unwrap();
        assert!(salvaged.salvaged);

        clear_salvaged(&pool, id, "2026-09-02T00:00:00Z")
            .await
            .unwrap();

        let cleared = agent_pr(&pool, "dev.a8n.run", "contoso/claude-run", 18)
            .await
            .unwrap()
            .unwrap();
        assert!(!cleared.salvaged);
        assert_eq!(cleared.updated_at, "2026-09-02T00:00:00Z");
    }

    #[tokio::test]
    async fn ready_flag_defaults_false_and_mark_ready_sets_it() {
        let pool = test_pool().await;
        let id = record_agent_pr(
            &pool,
            "youtrack",
            "PROJ-630",
            "dev.a8n.run",
            "contoso/claude-run",
            558,
            "audit/example-logic-2026-11-04",
            "open",
            false,
            "2026-11-04T00:00:00Z",
        )
        .await
        .unwrap();

        let fresh = agent_pr(&pool, "dev.a8n.run", "contoso/claude-run", 558)
            .await
            .unwrap()
            .unwrap();
        assert!(!fresh.ready, "a newly recorded row is not ready yet");

        mark_ready(&pool, id, "2026-11-05T00:00:00Z").await.unwrap();

        let ready = agent_pr(&pool, "dev.a8n.run", "contoso/claude-run", 558)
            .await
            .unwrap()
            .unwrap();
        assert!(ready.ready);
        assert_eq!(ready.updated_at, "2026-11-05T00:00:00Z");
    }

    #[tokio::test]
    async fn failed_flag_defaults_false_and_roundtrips_and_clears() {
        let pool = test_pool().await;
        let id = record_agent_pr(
            &pool,
            "youtrack",
            "DEMO-1",
            "dev.example.org",
            "contoso/claude-run",
            9,
            "fix/DEMO-1",
            "open",
            false,
            "2026-11-20T00:00:00Z",
        )
        .await
        .unwrap();

        let fresh = agent_pr(&pool, "dev.example.org", "contoso/claude-run", 9)
            .await
            .unwrap()
            .unwrap();
        assert!(!fresh.failed, "a newly recorded row is not failed yet");

        mark_failed(&pool, id, "2026-11-21T00:00:00Z")
            .await
            .unwrap();

        let failed = agent_pr(&pool, "dev.example.org", "contoso/claude-run", 9)
            .await
            .unwrap()
            .unwrap();
        assert!(failed.failed);
        assert_eq!(failed.updated_at, "2026-11-21T00:00:00Z");

        clear_failed(&pool, id, "2026-11-22T00:00:00Z")
            .await
            .unwrap();

        let cleared = agent_pr(&pool, "dev.example.org", "contoso/claude-run", 9)
            .await
            .unwrap()
            .unwrap();
        assert!(!cleared.failed);
        assert_eq!(cleared.updated_at, "2026-11-22T00:00:00Z");
    }

    /// `clear_salvaged` is the only mutator that ever flips `salvaged` to
    /// false: a state change from any other path, such as a
    /// human clearing a draft's `WIP: ` prefix (which surfaces here only as
    /// a PR state transition, never a direct column write), leaves it set.
    #[tokio::test]
    async fn set_agent_pr_state_does_not_clear_salvaged() {
        let pool = test_pool().await;
        let id = record_agent_pr(
            &pool,
            "youtrack",
            "PROJ-43",
            "dev.a8n.run",
            "contoso/claude-run",
            19,
            "fix/PROJ-43",
            "open",
            true,
            "2026-09-01T00:00:00Z",
        )
        .await
        .unwrap();

        set_agent_pr_state(&pool, id, "closed", "2026-09-02T00:00:00Z")
            .await
            .unwrap();

        let rec = agent_pr(&pool, "dev.a8n.run", "contoso/claude-run", 19)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(rec.state, "closed");
        assert!(
            rec.salvaged,
            "a state transition must never clear the salvaged flag"
        );
    }

    #[tokio::test]
    async fn failure_for_issue_finds_the_claiming_row() {
        let pool = test_pool().await;
        let id = record_failure(
            &pool,
            "acme/widgets",
            "checks.yml",
            "test",
            None,
            Some("PROJ-42"),
            "open",
            None,
            "2026-09-01T00:00:00Z",
        )
        .await
        .unwrap();

        let found = failure_for_issue(&pool, "PROJ-42").await.unwrap().unwrap();
        assert_eq!(found.id, id);
        assert_eq!(failure_for_issue(&pool, "PROJ-999").await.unwrap(), None);
    }

    #[tokio::test]
    async fn pr_numbers_and_run_indexes_roundtrip() {
        let pool = test_pool().await;
        let id = record_failure(
            &pool,
            "acme/widgets",
            "checks.yml",
            "test",
            None,
            Some("PROJ-42"),
            "open",
            None,
            "2026-09-01T00:00:00Z",
        )
        .await
        .unwrap();
        attach_run(&pool, id, 1, "abc123", "main", None, "2026-09-01T00:00:00Z")
            .await
            .unwrap();
        attach_run(
            &pool,
            id,
            2,
            "def456",
            "fix/thing",
            Some(17),
            "2026-09-02T00:00:00Z",
        )
        .await
        .unwrap();
        attach_run(
            &pool,
            id,
            3,
            "ghi789",
            "fix/thing",
            Some(17),
            "2026-09-03T00:00:00Z",
        )
        .await
        .unwrap();
        attach_run(
            &pool,
            id,
            4,
            "jkl012",
            "main",
            Some(23),
            "2026-09-04T00:00:00Z",
        )
        .await
        .unwrap();

        assert_eq!(
            pr_numbers_for_failure(&pool, id).await.unwrap(),
            vec![17, 23]
        );
        assert_eq!(
            run_indexes_for_failure_pr(&pool, id, 17).await.unwrap(),
            vec![2, 3]
        );
        assert_eq!(
            run_indexes_for_failure_pr(&pool, id, 23).await.unwrap(),
            vec![4]
        );
    }

    #[tokio::test]
    async fn an_empty_test_id_set_matches_nothing() {
        let pool = test_pool().await;
        let found = find_match(&pool, "acme/widgets", "checks.yml", "test", &[])
            .await
            .unwrap();
        assert_eq!(found, None);
    }

    #[tokio::test]
    async fn dashboard_listing_filters_by_state_and_repo() {
        let pool = test_pool().await;
        seed_failure(
            &pool,
            "acme/widgets",
            "checks.yml",
            "test",
            &["lib::a"],
            "open",
            "2026-09-01T00:00:00Z",
        )
        .await;
        seed_failure(
            &pool,
            "acme/widgets",
            "checks.yml",
            "lint",
            &["lib::b"],
            "resolved",
            "2026-09-02T00:00:00Z",
        )
        .await;
        seed_failure(
            &pool,
            "acme/gizmos",
            "checks.yml",
            "test",
            &["lib::c"],
            "open",
            "2026-09-03T00:00:00Z",
        )
        .await;

        let all = list_failures_for_dashboard(&pool, None, None, None, 100)
            .await
            .unwrap();
        assert_eq!(all.len(), 3);
        // newest updated_at first
        assert_eq!(all[0].repo, "acme/gizmos");

        let open_only = list_failures_for_dashboard(&pool, Some("open"), None, None, 100)
            .await
            .unwrap();
        assert_eq!(open_only.len(), 2);
        assert!(open_only.iter().all(|f| f.state == "open"));

        let repo_only = list_failures_for_dashboard(&pool, None, None, Some("acme/widgets"), 100)
            .await
            .unwrap();
        assert_eq!(repo_only.len(), 2);
        assert!(repo_only.iter().all(|f| f.repo == "acme/widgets"));

        let both =
            list_failures_for_dashboard(&pool, Some("open"), None, Some("acme/widgets"), 100)
                .await
                .unwrap();
        assert_eq!(both.len(), 1);
        assert_eq!(both[0].job_name, "test");
    }

    #[tokio::test]
    async fn dashboard_listing_filters_by_bucket_independently_of_state() {
        let pool = test_pool().await;
        seed_failure_with_bucket(
            &pool,
            "acme/widgets",
            "checks.yml",
            "test",
            &["lib::a"],
            "open",
            "code_fix",
            "2026-09-01T00:00:00Z",
        )
        .await;
        seed_failure_with_bucket(
            &pool,
            "acme/widgets",
            "checks.yml",
            "lint",
            &["lib::b"],
            "open",
            "human_action",
            "2026-09-02T00:00:00Z",
        )
        .await;
        seed_failure_with_bucket(
            &pool,
            "acme/widgets",
            "checks.yml",
            "build",
            &["lib::c"],
            "resolved",
            "code_fix",
            "2026-09-03T00:00:00Z",
        )
        .await;

        let code_fix_only = list_failures_for_dashboard(&pool, None, Some("code_fix"), None, 100)
            .await
            .unwrap();
        assert_eq!(code_fix_only.len(), 2);
        assert!(code_fix_only
            .iter()
            .all(|f| f.triage_bucket.as_deref() == Some("code_fix")));

        // The bucket filter narrows independently of the state filter: combining
        // both narrows further than either alone.
        let code_fix_open =
            list_failures_for_dashboard(&pool, Some("open"), Some("code_fix"), None, 100)
                .await
                .unwrap();
        assert_eq!(code_fix_open.len(), 1);
        assert_eq!(code_fix_open[0].job_name, "test");

        let human_action_only =
            list_failures_for_dashboard(&pool, None, Some("human_action"), None, 100)
                .await
                .unwrap();
        assert_eq!(human_action_only.len(), 1);
        assert_eq!(human_action_only[0].job_name, "lint");
    }

    #[tokio::test]
    async fn distinct_repos_are_alphabetical_and_deduped() {
        let pool = test_pool().await;
        seed_failure(
            &pool,
            "acme/widgets",
            "checks.yml",
            "test",
            &["lib::a"],
            "open",
            "2026-09-01T00:00:00Z",
        )
        .await;
        seed_failure(
            &pool,
            "acme/widgets",
            "checks.yml",
            "lint",
            &["lib::b"],
            "resolved",
            "2026-09-02T00:00:00Z",
        )
        .await;
        seed_failure(
            &pool,
            "acme/gizmos",
            "checks.yml",
            "test",
            &["lib::c"],
            "open",
            "2026-09-03T00:00:00Z",
        )
        .await;

        let repos = distinct_failure_repos(&pool).await.unwrap();
        assert_eq!(
            repos,
            vec!["acme/gizmos".to_string(), "acme/widgets".to_string()]
        );
    }
}
