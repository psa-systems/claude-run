//! State operations against the SQLite DB.
//!
//! Row lifecycle for each table defaults to `SPEC-5.2.1` (the schema reference),
//! unless a function's own doc comment below names a more specific requirement.

use crate::db::DbPool;
use chrono::{Local, NaiveDate, Utc};

use tracing::{error, warn};

use crate::error::Result;

/// Today's date in local time, the key column of `daily_ledger` rows. SPEC-3.1.1 through SPEC-3.1.12 (`max_runs_per_day`).
pub fn today_local() -> NaiveDate {
    Local::now().date_naive()
}

/// Current UTC time as an RFC 3339 timestamp, the format every `*_at` / `ts` column stores. SPEC-5.2.1.
pub fn now_iso() -> String {
    Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
}

/// Current time as epoch milliseconds. Matches the unit `yt issue inspect --json`
/// reports linked-issue `resolved` timestamps in, so the dependency gate's
/// `blocked_until` backoff is directly comparable. SPEC-3.3.1 through SPEC-3.3.25.
pub fn now_epoch_ms() -> i64 {
    Utc::now().timestamp_millis()
}

/// Persisted dependency-gate backoff state for one (action, issue). SPEC-3.3.1 through SPEC-3.3.25.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DependencyGateState {
    /// Epoch ms before which the gate does not re-evaluate the issue.
    pub blocked_until_ms: i64,
    /// Epoch ms at which this block STARTED (the row's insert), kept
    /// across every re-arm so the age of a block is readable. The row is deleted
    /// once the blockers clear, so it measures one continuous block.
    pub blocked_since_ms: i64,
    /// Canonical signature of the unmet-blocker set at the last evaluation;
    /// drives comment idempotency (re-comment only when it changes).
    pub signature: String,
}

/// Read the dependency-gate backoff row for `(action, key)`, if any. SPEC-3.3.1 through SPEC-3.3.25.
pub async fn dependency_gate_get(
    pool: &DbPool,
    action: &str,
    key: &str,
) -> Result<Option<DependencyGateState>> {
    let row: Option<(i64, i64, String)> = sqlx::query_as(sqlx::AssertSqlSafe(
        crate::db::q(
            pool,
            "SELECT blocked_until, blocked_since, signature FROM dependency_gate \
         WHERE action_name = ? AND job_key = ?",
        )
        .into_owned(),
    ))
    .bind(action)
    .bind(key)
    .fetch_optional(pool)
    .await?;
    Ok(row.map(
        |(blocked_until_ms, blocked_since_ms, signature)| DependencyGateState {
            blocked_until_ms,
            blocked_since_ms,
            signature,
        },
    ))
}

/// Record (or refresh) the dependency-gate backoff for `(action, key)`. SPEC-3.3.1 through SPEC-3.3.25.
///
/// `blocked_since` is stamped with now on insert and deliberately
/// NOT touched by the conflict branch, so re-arming the backoff (or commenting a
/// changed blocker set) never resets the age of an ongoing block.
pub async fn dependency_gate_upsert(
    pool: &DbPool,
    action: &str,
    key: &str,
    blocked_until_ms: i64,
    signature: &str,
) -> Result<()> {
    let now = now_iso();
    sqlx::query(sqlx::AssertSqlSafe(
        crate::db::q(
            pool,
            r#"
        INSERT INTO dependency_gate
            (action_name, job_key, blocked_until, blocked_since, signature, updated_at)
        VALUES (?, ?, ?, ?, ?, ?)
        ON CONFLICT(action_name, job_key) DO UPDATE SET
            blocked_until = excluded.blocked_until,
            signature = excluded.signature,
            updated_at = excluded.updated_at
        "#,
        )
        .into_owned(),
    ))
    .bind(action)
    .bind(key)
    .bind(blocked_until_ms)
    .bind(now_epoch_ms())
    .bind(signature)
    .bind(&now)
    .execute(pool)
    .await?;
    Ok(())
}

/// Keep only the gate rows whose issue is still a candidate for
/// `action`, dropping the rest (SPEC-3.3.1 through SPEC-3.3.25). `keys` is the key set the action's query matched
/// this poll (filters aside), so a row outside it holds nothing: the issue left
/// the candidate set and its row is dead state that would otherwise sit in the
/// stale-gate banner forever. An empty `keys` means the query matched nothing,
/// which clears the action's rows; only a SUCCESSFUL query calls this, so a `yt`
/// failure never prunes.
pub async fn dependency_gate_retain(pool: &DbPool, action: &str, keys: &[String]) -> Result<()> {
    let placeholders = std::iter::repeat_n("?", keys.len())
        .collect::<Vec<_>>()
        .join(",");
    let sql = if keys.is_empty() {
        "DELETE FROM dependency_gate WHERE action_name = ?".to_string()
    } else {
        format!(
            "DELETE FROM dependency_gate WHERE action_name = ? AND job_key NOT IN ({placeholders})"
        )
    };
    let sql = crate::db::q(pool, &sql).into_owned();
    let mut q = sqlx::query(sqlx::AssertSqlSafe(sql.as_str())).bind(action);
    for k in keys {
        q = q.bind(k);
    }
    q.execute(pool).await?;
    Ok(())
}

/// How long a dependency gate may hold an issue before the daemon
/// says so out loud. The gate promises the issue "will be re-evaluated
/// automatically", and that promise failing is silent: the issue simply stays
/// Queued forever with nothing on the dashboard, in the run history, or in the
/// journal. One hour is the assumed threshold (an order of magnitude above the
/// 5m default `recheck_timeout`, so a normally-cycling gate never trips it);
/// revise once the normal poll cadence is confirmed. SPEC-3.3.1 through SPEC-3.3.25.
pub const STALE_GATE_AFTER_MS: i64 = 60 * 60 * 1000;

/// One dependency gate that has held its issue longer than the
/// staleness threshold, as the dashboard banner and `/api/status` report it (SPEC-3.3.1 through SPEC-3.3.25, SPEC-4.2.1 through SPEC-4.2.2).
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, sqlx::FromRow)]
pub struct StaleGate {
    pub action_name: String,
    /// The held issue (its `idReadable`).
    pub job_key: String,
    /// Canonical unmet-blocker set at the last evaluation.
    pub signature: String,
    /// How long the issue has been continuously blocked.
    pub blocked_for_ms: i64,
    /// How long ago the backoff window expired, i.e. how overdue the promised
    /// re-evaluation is. Negative while the window is still open.
    pub recheck_overdue_ms: i64,
    /// RFC 3339 timestamp of the last evaluation.
    pub updated_at: String,
}

/// Gates blocked for at least `threshold_ms`, longest-held first.
/// Reads the live gate table rather than an event trail, so it needs no
/// acknowledgement and clears itself: the gate deletes the row the moment the
/// blockers resolve. SPEC-3.3.1 through SPEC-3.3.25.
pub async fn dependency_gates_stale(
    pool: &DbPool,
    now_ms: i64,
    threshold_ms: i64,
    limit: i64,
) -> Result<Vec<StaleGate>> {
    let rows = sqlx::query_as::<_, StaleGate>(sqlx::AssertSqlSafe(
        crate::db::q(
            pool,
            r#"
        SELECT action_name,
               job_key,
               signature,
               ?1 - blocked_since AS blocked_for_ms,
               ?1 - blocked_until AS recheck_overdue_ms,
               updated_at
        FROM dependency_gate
        WHERE ?1 - blocked_since >= ?2
        ORDER BY blocked_for_ms DESC
        LIMIT ?3
        "#,
        )
        .into_owned(),
    ))
    .bind(now_ms)
    .bind(threshold_ms)
    .bind(limit)
    .fetch_all(pool)
    .await?;
    Ok(rows)
}

/// Drop the dependency-gate row for `(action, key)` (its dependencies cleared). SPEC-3.3.1 through SPEC-3.3.25.
pub async fn dependency_gate_clear(pool: &DbPool, action: &str, key: &str) -> Result<()> {
    sqlx::query(sqlx::AssertSqlSafe(
        crate::db::q(
            pool,
            "DELETE FROM dependency_gate WHERE action_name = ? AND job_key = ?",
        )
        .into_owned(),
    ))
    .bind(action)
    .bind(key)
    .execute(pool)
    .await?;
    Ok(())
}

/// How many rows the parked-at-cap read returns, matching the
/// stale-gate banner's window. SPEC-3.3.1 through SPEC-3.3.25.
pub const ATTEMPT_CAP_HITS_LIMIT: usize = 20;

/// One job parked at its action's per-key attempt cap, as the
/// dashboard banner and `/api/status` report it (SPEC-3.3.1 through SPEC-3.3.25, SPEC-4.2.1 through SPEC-4.2.2).
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct CappedKey {
    pub action_name: String,
    /// The parked job (a YouTrack `idReadable`, a head SHA, whatever the
    /// action's `dedup_key` resolves to).
    pub job_key: String,
    /// Attempts recorded against the key.
    pub count: i64,
    /// The action's effective `max_attempts_per_key` it has reached.
    pub cap: i64,
    /// RFC 3339 timestamp of the last counted attempt. It does NOT move once the
    /// cap is hit: a skipped job counts no attempt.
    pub last_at: String,
}

/// Keys whose attempt counter has reached their action's cap, most
/// attempts first. Every one of them is skipped on every poll with no
/// `job_outcomes` row and no `run_events` row, so this live read off
/// `attempt_counters` is the only thing that can report them.
///
/// The cap is per action (`job::EffectiveLimits::max_attempts_per_key`), so
/// `caps` carries the resolved cap per action name and `default_cap` covers the
/// actions it does not list (the synthetic webhook actions, which mint jobs
/// against `RunnerDefaults`). SQL narrows to rows at or over the SMALLEST cap in
/// play and the per-action comparison happens here, so one query serves a mixed
/// set of caps.
///
/// Unlike a dependency gate, nothing deletes the row when the operator resolves
/// the parked issue: the counter is the durable record of the attempts. A key
/// stays listed until its action's control state is cleared. SPEC-3.3.1 through SPEC-3.3.25.
pub async fn attempt_cap_hits(
    pool: &DbPool,
    caps: &std::collections::BTreeMap<String, u32>,
    default_cap: u32,
    limit: usize,
) -> Result<Vec<CappedKey>> {
    // A cap of 0 would match every row including count 0; the counters start at
    // 1, so clamp the SQL floor to 1 and let the per-action compare below decide.
    let min_cap = caps.values().copied().fold(default_cap, u32::min).max(1);
    let rows: Vec<(String, String, i64, String)> = sqlx::query_as(sqlx::AssertSqlSafe(
        crate::db::q(
            pool,
            r#"
        SELECT action_name, job_key, count, last_at
        FROM attempt_counters
        WHERE count >= ?1
        ORDER BY count DESC, last_at DESC
        "#,
        )
        .into_owned(),
    ))
    .bind(min_cap as i64)
    .fetch_all(pool)
    .await?;
    let mut out: Vec<CappedKey> = rows
        .into_iter()
        .filter_map(|(action_name, job_key, count, last_at)| {
            let cap = caps.get(&action_name).copied().unwrap_or(default_cap) as i64;
            (count >= cap).then_some(CappedKey {
                action_name,
                job_key,
                count,
                cap,
                last_at,
            })
        })
        .collect();
    out.truncate(limit);
    Ok(out)
}

/// Current attempt count for `(action, key)`, or 0 when uncounted. SPEC-3.3.1 through SPEC-3.3.25 (per-key attempt cap).
pub async fn attempts_get(pool: &DbPool, action: &str, key: &str) -> Result<u32> {
    let row: Option<(i64,)> = sqlx::query_as(sqlx::AssertSqlSafe(
        crate::db::q(
            pool,
            "SELECT count FROM attempt_counters WHERE action_name = ? AND job_key = ?",
        )
        .into_owned(),
    ))
    .bind(action)
    .bind(key)
    .fetch_optional(pool)
    .await?;
    Ok(row.map(|(c,)| c as u32).unwrap_or(0))
}

/// Increment and return the attempt count for `(action, key)`. SPEC-3.3.1 through SPEC-3.3.25.
pub async fn attempts_increment(pool: &DbPool, action: &str, key: &str) -> Result<u32> {
    let now = now_iso();
    sqlx::query(sqlx::AssertSqlSafe(
        crate::db::q(
            pool,
            r#"
        INSERT INTO attempt_counters (action_name, job_key, count, last_at)
        VALUES (?, ?, 1, ?)
        ON CONFLICT(action_name, job_key) DO UPDATE SET
            count = attempt_counters.count + 1,
            last_at = excluded.last_at
        "#,
        )
        .into_owned(),
    ))
    .bind(action)
    .bind(key)
    .bind(&now)
    .execute(pool)
    .await?;
    attempts_get(pool, action, key).await
}

/// Clear one (action, key) counter so a job parked at the cap can
/// be retried under the same key. Returns whether a row was removed, so the
/// caller (the API handler) can 404 an unknown counter instead of a silent
/// no-op on a mistyped key.
/// SPEC-3.3.1 through SPEC-3.3.25.
pub async fn attempts_clear(pool: &DbPool, action: &str, key: &str) -> Result<bool> {
    let result = sqlx::query(sqlx::AssertSqlSafe(
        crate::db::q(
            pool,
            "DELETE FROM attempt_counters WHERE action_name = ? AND job_key = ?",
        )
        .into_owned(),
    ))
    .bind(action)
    .bind(key)
    .execute(pool)
    .await?;
    Ok(result.rows_affected() > 0)
}

/// Today's run count for `action` from `daily_ledger`. SPEC-3.1.1 through SPEC-3.1.12 (`max_runs_per_day`).
pub async fn daily_count_get(pool: &DbPool, action: &str) -> Result<u32> {
    let today = today_local().to_string();
    let row: Option<(i64,)> = sqlx::query_as(sqlx::AssertSqlSafe(
        crate::db::q(
            pool,
            "SELECT run_count FROM daily_ledger WHERE action_name = ? AND date = ?",
        )
        .into_owned(),
    ))
    .bind(action)
    .bind(&today)
    .fetch_optional(pool)
    .await?;
    Ok(row.map(|(c,)| c as u32).unwrap_or(0))
}

/// SPEC-3.1.1 through SPEC-3.1.12.
pub async fn daily_count_increment(pool: &DbPool, action: &str) -> Result<()> {
    let today = today_local().to_string();
    sqlx::query(sqlx::AssertSqlSafe(
        crate::db::q(
            pool,
            r#"
        INSERT INTO daily_ledger (action_name, date, run_count, cost_usd)
        VALUES (?, ?, 1, 0.0)
        ON CONFLICT(action_name, date) DO UPDATE SET
            run_count = daily_ledger.run_count + 1
        "#,
        )
        .into_owned(),
    ))
    .bind(action)
    .bind(&today)
    .execute(pool)
    .await?;
    Ok(())
}

/// Today's accumulated cost for `action` from `daily_ledger`. SPEC-3.1.1 through SPEC-3.1.12 (`daily_budget_usd`).
pub async fn daily_cost_get(pool: &DbPool, action: &str) -> Result<f64> {
    let today = today_local().to_string();
    let row: Option<(f64,)> = sqlx::query_as(sqlx::AssertSqlSafe(
        crate::db::q(
            pool,
            "SELECT cost_usd FROM daily_ledger WHERE action_name = ? AND date = ?",
        )
        .into_owned(),
    ))
    .bind(action)
    .bind(&today)
    .fetch_optional(pool)
    .await?;
    Ok(row.map(|(c,)| c).unwrap_or(0.0))
}

/// SPEC-3.1.1 through SPEC-3.1.12 (`daily_budget_usd`).
pub async fn daily_cost_add(pool: &DbPool, action: &str, amount: f64) -> Result<()> {
    let today = today_local().to_string();
    sqlx::query(sqlx::AssertSqlSafe(
        crate::db::q(
            pool,
            r#"
        INSERT INTO daily_ledger (action_name, date, run_count, cost_usd)
        VALUES (?, ?, 0, ?)
        ON CONFLICT(action_name, date) DO UPDATE SET
            cost_usd = daily_ledger.cost_usd + excluded.cost_usd
        "#,
        )
        .into_owned(),
    ))
    .bind(action)
    .bind(&today)
    .bind(amount)
    .execute(pool)
    .await?;
    Ok(())
}

/// Insert the `runs` row for a new run and return its id. SPEC-5.2.1.
pub async fn run_begin(pool: &DbPool, action: &str, triggered_by: &str) -> Result<i64> {
    let now = now_iso();
    let id = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(
        crate::db::q(
            pool,
            r#"
        INSERT INTO runs (action_name, started_at, triggered_by)
        VALUES (?, ?, ?)
        RETURNING id
        "#,
        )
        .into_owned(),
    ))
    .bind(action)
    .bind(&now)
    .bind(triggered_by)
    .fetch_one(pool)
    .await?;
    Ok(id)
}

/// Record the planned job keys for a run as soon as input.command
/// has produced them, so the web UI can show what's queued / in-flight
/// before any outcome record exists. Stored as a JSON array of strings on
/// the `runs.job_keys` column. SPEC-5.2.1.
pub async fn run_set_job_keys(pool: &DbPool, run_id: i64, keys: &[String]) -> Result<()> {
    let payload = serde_json::to_string(keys)?;
    sqlx::query(sqlx::AssertSqlSafe(
        crate::db::q(pool, "UPDATE runs SET job_keys = ? WHERE id = ?").into_owned(),
    ))
    .bind(payload)
    .bind(run_id)
    .execute(pool)
    .await?;
    Ok(())
}

/// Record per-job outbound links for a run as a JSON object mapping
/// job key to URL (`runs.job_links`). The webhook stores the failure
/// event's `html_url` so the run-detail tables can link the job key straight
/// to the Forgejo Actions run. SPEC-5.2.1.
pub async fn run_set_job_links(
    pool: &DbPool,
    run_id: i64,
    links: &std::collections::BTreeMap<String, String>,
) -> Result<()> {
    let payload = serde_json::to_string(links)?;
    sqlx::query(sqlx::AssertSqlSafe(
        crate::db::q(pool, "UPDATE runs SET job_links = ? WHERE id = ?").into_owned(),
    ))
    .bind(payload)
    .bind(run_id)
    .execute(pool)
    .await?;
    Ok(())
}

/// The per-job link map for a run. Empty for legacy rows (NULL
/// column) and for runs that link via the action's `link_template` instead. SPEC-5.2.1.
pub async fn run_job_links(
    pool: &DbPool,
    run_id: i64,
) -> Result<std::collections::BTreeMap<String, String>> {
    let row: Option<(Option<String>,)> = sqlx::query_as(sqlx::AssertSqlSafe(
        crate::db::q(pool, "SELECT job_links FROM runs WHERE id = ?").into_owned(),
    ))
    .bind(run_id)
    .fetch_optional(pool)
    .await?;
    let json = row.and_then(|(j,)| j);
    if let Some(j) = json {
        Ok(serde_json::from_str(&j).unwrap_or_default())
    } else {
        Ok(Default::default())
    }
}

/// Mark which planned job a run is currently processing, so the web
/// UI can show exactly the one in-flight job as "running" instead of inferring
/// it from gaps in `job_outcomes`. Pass `Some(key)` before processing a job;
/// `run_finish` clears it back to NULL when the run ends. SPEC-5.2.1.
pub async fn run_set_current_job(pool: &DbPool, run_id: i64, key: Option<&str>) -> Result<()> {
    sqlx::query(sqlx::AssertSqlSafe(
        crate::db::q(pool, "UPDATE runs SET current_job_key = ? WHERE id = ?").into_owned(),
    ))
    .bind(key)
    .bind(run_id)
    .execute(pool)
    .await?;
    Ok(())
}

/// Set (or clear, with `None`) the live pipeline stage of a run, so
/// the run-detail page can show what an in-flight run is doing (the webhook
/// fast-path advances it through download / triage / classify / mint).
/// `run_finish` clears it together with `current_job_key`. SPEC-5.2.1.
pub async fn run_stage_set(pool: &DbPool, run_id: i64, stage: Option<&str>) -> Result<()> {
    sqlx::query(sqlx::AssertSqlSafe(
        crate::db::q(pool, "UPDATE runs SET stage = ? WHERE id = ?").into_owned(),
    ))
    .bind(stage)
    .bind(run_id)
    .execute(pool)
    .await?;
    Ok(())
}

/// Mark a job key as in flight for a run. Replaces the single
/// `run_set_current_job` marker so a run with several jobs running in parallel
/// badges all of them. Idempotent (`ON CONFLICT DO NOTHING`).
///
/// Also records the job's `concurrency_key` so the admission dedup
/// can drop gathered jobs whose concurrency key (project / repo) is already in
/// flight, not just those whose issue id is. For a path with one job per key
/// (webhook) the concurrency key equals `key`. SPEC-3.1.1 through SPEC-3.1.12 (concurrency keys).
///
/// SPEC-4.3.57: also stamps `started_at`, the job's own start in the run, which
/// the dashboard measures elapsed time from.
pub async fn run_inflight_add(
    pool: &DbPool,
    run_id: i64,
    key: &str,
    concurrency_key: &str,
) -> Result<()> {
    sqlx::query(sqlx::AssertSqlSafe(
        crate::db::q(
            pool,
            "INSERT INTO run_inflight_jobs (run_id, job_key, concurrency_key, started_at) \
             VALUES (?, ?, ?, ?) ON CONFLICT DO NOTHING",
        )
        .into_owned(),
    ))
    .bind(run_id)
    .bind(key)
    .bind(concurrency_key)
    .bind(now_iso())
    .execute(pool)
    .await?;
    Ok(())
}

/// Clear one job's in-flight marker when it finishes. SPEC-5.2.1.
pub async fn run_inflight_remove(pool: &DbPool, run_id: i64, key: &str) -> Result<()> {
    sqlx::query(sqlx::AssertSqlSafe(
        crate::db::q(
            pool,
            "DELETE FROM run_inflight_jobs WHERE run_id = ? AND job_key = ?",
        )
        .into_owned(),
    ))
    .bind(run_id)
    .bind(key)
    .execute(pool)
    .await?;
    Ok(())
}

/// SPEC-3.17.20: record the `SPEC-3.14.2` stage of the attempt a job is running, once `process_job`
/// knows it. Peers read it from the in-flight snapshot.
pub async fn run_inflight_set_stage(
    pool: &DbPool,
    run_id: i64,
    key: &str,
    stage: &str,
) -> Result<()> {
    sqlx::query(sqlx::AssertSqlSafe(
        crate::db::q(
            pool,
            "UPDATE run_inflight_jobs SET stage = ? WHERE run_id = ? AND job_key = ?",
        )
        .into_owned(),
    ))
    .bind(stage)
    .bind(run_id)
    .bind(key)
    .execute(pool)
    .await?;
    Ok(())
}

/// SPEC-3.17.20: record the branch and PR a job's run works on, once a PR is resolved or opened.
pub async fn run_inflight_set_pr(
    pool: &DbPool,
    run_id: i64,
    key: &str,
    branch: &str,
    pr_number: i64,
) -> Result<()> {
    sqlx::query(sqlx::AssertSqlSafe(
        crate::db::q(
            pool,
            "UPDATE run_inflight_jobs SET branch = ?, pr_number = ? WHERE run_id = ? AND job_key = ?",
        )
        .into_owned(),
    ))
    .bind(branch)
    .bind(pr_number)
    .bind(run_id)
    .bind(key)
    .execute(pool)
    .await?;
    Ok(())
}

/// The set of job keys currently in flight for a run. SPEC-5.2.1.
pub async fn run_inflight_keys(pool: &DbPool, run_id: i64) -> Result<Vec<String>> {
    let rows: Vec<(String,)> = sqlx::query_as(sqlx::AssertSqlSafe(
        crate::db::q(
            pool,
            "SELECT job_key FROM run_inflight_jobs WHERE run_id = ?",
        )
        .into_owned(),
    ))
    .bind(run_id)
    .fetch_all(pool)
    .await?;
    Ok(rows.into_iter().map(|(k,)| k).collect())
}

/// The planned job keys recorded for a run via [`run_set_job_keys`]. SPEC-5.2.1.
pub async fn run_job_keys(pool: &DbPool, run_id: i64) -> Result<Vec<String>> {
    let row: Option<(Option<String>,)> = sqlx::query_as(sqlx::AssertSqlSafe(
        crate::db::q(pool, "SELECT job_keys FROM runs WHERE id = ?").into_owned(),
    ))
    .bind(run_id)
    .fetch_optional(pool)
    .await?;
    let json = row.and_then(|(j,)| j);
    if let Some(j) = json {
        Ok(serde_json::from_str(&j).unwrap_or_default())
    } else {
        Ok(vec![])
    }
}

/// An input/poll-phase diagnostic emitted by `gather()` before any
/// run row exists (e.g. a VCS probe failure, or a "no VCS integration" drop).
/// Collected during gather and persisted to `run_events`, then surfaced in the
/// web UI so the skipped issues and their reason are visible without reading the
/// daemon journal. SPEC-10.2.1 through SPEC-10.2.8 (diagnostics stored in `run_events`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InputEvent {
    /// `warn` / `error` / `info`. Errors are rendered visually distinct.
    pub level: String,
    /// Free-form context, typically the project key whose issues were skipped.
    pub context: Option<String>,
    pub message: String,
}

/// One persisted `run_events` row, as read back for the web UI. SPEC-10.2.2.
#[derive(Debug, Clone, serde::Serialize, sqlx::FromRow)]
pub struct RunEventRecord {
    /// The run this event was attached to, or `None` for a poll whose events
    /// were never backfilled (e.g. a zero-job poll with no run row).
    pub run_id: Option<i64>,
    pub ts: String,
    pub level: String,
    pub context: Option<String>,
    pub message: String,
}

/// One persisted `run_events` row as read back for the error-log
/// page. The sibling of [`RunEventRecord`] that also carries `action_name`, so
/// the log's Action column can render once the filter is widened past the action
/// the page was entered from. SPEC-10.2.2.
#[derive(Debug, Clone, serde::Serialize, sqlx::FromRow)]
pub struct RunEventLogRecord {
    pub run_id: Option<i64>,
    pub ts: String,
    pub level: String,
    pub context: Option<String>,
    pub message: String,
    pub action_name: String,
}

/// One row of the Logs page's grouped 24h summary: a `context` or an
/// `action_name` and how many `warn`/`error` events carry it. SPEC-10.2.2.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, sqlx::FromRow)]
pub struct RunEventCount {
    /// The grouped value. Empty for the rows whose `context` is NULL or empty,
    /// which the page renders unlinked (no filter can express them).
    pub value: String,
    pub count: i64,
}

/// Persist this poll's input-phase events keyed by `action_name` +
/// `poll_ts`, with a NULL `run_id` (the run row does not exist yet, since
/// `gather()` runs before `run_begin`). [`run_events_attach`] backfills the run
/// id once it is created. Called before `run_begin` so the events survive even
/// if the run row is never created. SPEC-10.2.2.
pub async fn run_events_record(
    pool: &DbPool,
    action: &str,
    poll_ts: &str,
    events: &[InputEvent],
) -> Result<()> {
    for e in events {
        sqlx::query(sqlx::AssertSqlSafe(
            crate::db::q(
                pool,
                r#"
            INSERT INTO run_events (run_id, action_name, ts, level, context, message)
            VALUES (NULL, ?, ?, ?, ?, ?)
            "#,
            )
            .into_owned(),
        ))
        .bind(action)
        .bind(poll_ts)
        .bind(&e.level)
        .bind(&e.context)
        .bind(&e.message)
        .execute(pool)
        .await?;
    }
    Ok(())
}

/// Persist run-phase events that already know their run row (the
/// forge notices a job accumulates, e.g. a degraded open-PR lookup). Unlike
/// [`run_events_record`] these need no [`run_events_attach`] backfill, so a
/// concurrent poll's NULL-`run_id` rows can never be attached by mistake. SPEC-10.2.2.
pub async fn run_events_record_for_run(
    pool: &DbPool,
    run_id: i64,
    action: &str,
    events: &[InputEvent],
) -> Result<()> {
    let ts = now_iso();
    for e in events {
        sqlx::query(sqlx::AssertSqlSafe(
            crate::db::q(
                pool,
                r#"
            INSERT INTO run_events (run_id, action_name, ts, level, context, message)
            VALUES (?, ?, ?, ?, ?, ?)
            "#,
            )
            .into_owned(),
        ))
        .bind(run_id)
        .bind(action)
        .bind(&ts)
        .bind(&e.level)
        .bind(&e.context)
        .bind(&e.message)
        .execute(pool)
        .await?;
    }
    Ok(())
}

/// Backfill `run_id` onto this poll's still-unattached events once
/// `run_begin` has created the run row, so the run-detail / action pages can tie
/// them to the run. Matches on `action_name` + the poll `ts` used at record
/// time; a zero-job poll that never reaches here keeps its events with a NULL
/// `run_id`, and they still surface on the action page under that timestamp. SPEC-10.2.2.
pub async fn run_events_attach(
    pool: &DbPool,
    run_id: i64,
    action: &str,
    poll_ts: &str,
) -> Result<()> {
    sqlx::query(sqlx::AssertSqlSafe(
        crate::db::q(
            pool,
            "UPDATE run_events SET run_id = ? WHERE action_name = ? AND ts = ? AND run_id IS NULL",
        )
        .into_owned(),
    ))
    .bind(run_id)
    .bind(action)
    .bind(poll_ts)
    .execute(pool)
    .await?;
    Ok(())
}

/// SPEC-3.3.14, SPEC-4.4.8: record one `run_events` row for `action`, unless a
/// row with the same `context` and `message` was recorded within the last
/// `window_secs`. Returns whether it wrote. For a condition that repeats on
/// every tick or delivery (a run that cannot start, a pause holding merges),
/// so it is visible on the action's Events card and `/logs` without flooding
/// them. Timestamps are the `now_iso` RFC 3339 form, which sorts as text.
pub async fn run_events_record_deduped(
    pool: &DbPool,
    action: &str,
    context: &str,
    level: &str,
    message: &str,
    window_secs: i64,
) -> Result<bool> {
    let since = (Utc::now() - chrono::Duration::seconds(window_secs))
        .to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    let recent: Option<i64> = sqlx::query_scalar(sqlx::AssertSqlSafe(
        crate::db::q(
            pool,
            "SELECT id FROM run_events WHERE action_name = ? AND context = ? AND message = ? \
             AND ts >= ? LIMIT 1",
        )
        .into_owned(),
    ))
    .bind(action)
    .bind(context)
    .bind(message)
    .bind(&since)
    .fetch_optional(pool)
    .await?;
    if recent.is_some() {
        return Ok(false);
    }
    run_events_record(
        pool,
        action,
        &now_iso(),
        &[InputEvent {
            level: level.to_string(),
            context: Some(context.to_string()),
            message: message.to_string(),
        }],
    )
    .await?;
    Ok(true)
}

/// The most recent input-phase events for an action, newest first,
/// for the action-detail "Input errors / warnings" region. Queried by
/// `action_name` independent of any run row, so a zero-job poll's events (NULL
/// `run_id`) are returned too. Bounds display with `limit`. SPEC-10.2.2.
pub async fn run_events_for_action(
    pool: &DbPool,
    action: &str,
    limit: i64,
) -> Result<Vec<RunEventRecord>> {
    let rows = sqlx::query_as::<_, RunEventRecord>(sqlx::AssertSqlSafe(
        crate::db::q(
            pool,
            r#"
        SELECT run_id, ts, level, context, message
        FROM run_events
        WHERE action_name = ?
        ORDER BY ts DESC, id DESC
        LIMIT ?
        "#,
        )
        .into_owned(),
    ))
    .bind(action)
    .bind(limit)
    .fetch_all(pool)
    .await?;
    Ok(rows)
}

/// The newest message an action recorded that contains `needle` and does not
/// start with `needle` followed by any of `skip_heads`, so a caller can tell
/// whether a fault it is about to report repeats the one it reported last
/// time while other writers share `needle` as a prefix. SPEC-10.2.2.
pub async fn run_events_last_message_containing(
    pool: &DbPool,
    action: &str,
    needle: &str,
    skip_heads: &[&str],
) -> Result<Option<String>> {
    let mut sql = String::from(
        "SELECT message FROM run_events WHERE action_name = ? AND strpos(message, ?) > 0",
    );
    for _ in skip_heads {
        sql.push_str(" AND strpos(message, ?) <> 1");
    }
    sql.push_str(" ORDER BY ts DESC, id DESC LIMIT 1");
    let mut query =
        sqlx::query_as::<_, (String,)>(sqlx::AssertSqlSafe(crate::db::q(pool, &sql).into_owned()))
            .bind(action)
            .bind(needle);
    for head in skip_heads {
        query = query.bind(format!("{needle}{head}"));
    }
    Ok(query.fetch_optional(pool).await?.map(|r| r.0))
}

/// How many input-phase diagnostics an action has recorded since
/// `started_at`, for the action-detail one-line summary. The rows themselves live
/// on the Logs page; this is only the signal that there are some.
///
/// `started_at` is the current serve's stamp ([`crate::settings::serve_started_at`]).
/// `None` means "no lower bound": every `ts` is a non-empty ISO string, so the
/// empty-string bind matches all rows. That is the degraded path for a DB no
/// serve has stamped yet, not the daemon's normal path. SPEC-10.2.2.
pub async fn run_events_count_for_action(
    pool: &DbPool,
    action: &str,
    started_at: Option<&str>,
) -> Result<i64> {
    let count = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(
        crate::db::q(
            pool,
            "SELECT COUNT(*) FROM run_events WHERE action_name = ? AND ts >= ?",
        )
        .into_owned(),
    ))
    .bind(action)
    .bind(started_at.unwrap_or(""))
    .fetch_one(pool)
    .await?;
    Ok(count)
}

/// Levels the Logs summary and the dashboard banner count. `info`
/// rows (the access-recovery markers among them) are diagnostics of
/// record, not conditions to act on, so they stay out of the counts. SPEC-10.2.2.
const DIAGNOSTIC_LEVELS: &str = "('warn', 'error')";

/// Total `warn`/`error` events recorded at or after `since`, for the
/// dashboard banner's headline count. SPEC-10.2.2.
pub async fn run_events_count_since(pool: &DbPool, since: &str) -> Result<i64> {
    let sql =
        format!("SELECT COUNT(*) FROM run_events WHERE ts >= ? AND level IN {DIAGNOSTIC_LEVELS}");
    let count =
        sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(crate::db::q(pool, &sql).into_owned()))
            .bind(since)
            .fetch_one(pool)
            .await?;
    Ok(count)
}

/// `warn`/`error` events at or after `since` grouped by `context`,
/// busiest first, for the Logs page's summary card. A NULL or empty `context`
/// groups under the empty string rather than being dropped, so the rows account
/// for every counted event. SPEC-10.2.2.
pub async fn run_events_grouped_by_context(
    pool: &DbPool,
    since: &str,
    limit: i64,
) -> Result<Vec<RunEventCount>> {
    run_events_grouped_by(pool, "COALESCE(context, '')", since, limit).await
}

/// `warn`/`error` events at or after `since` grouped by
/// `action_name`, busiest first, for the Logs page's summary card. SPEC-10.2.2.
pub async fn run_events_grouped_by_action(
    pool: &DbPool,
    since: &str,
    limit: i64,
) -> Result<Vec<RunEventCount>> {
    run_events_grouped_by(pool, "action_name", since, limit).await
}

/// Shared body of the two grouped reads. `column` is a fixed SQL fragment chosen
/// by the caller, never user input; `since` and `limit` are bound parameters. SPEC-10.2.2.
async fn run_events_grouped_by(
    pool: &DbPool,
    column: &str,
    since: &str,
    limit: i64,
) -> Result<Vec<RunEventCount>> {
    let sql = format!(
        r#"
        SELECT {column} AS value, COUNT(*) AS count
        FROM run_events
        WHERE ts >= ? AND level IN {DIAGNOSTIC_LEVELS}
        GROUP BY value
        ORDER BY count DESC, value ASC
        LIMIT ?
        "#
    );
    let rows = sqlx::query_as::<_, RunEventCount>(sqlx::AssertSqlSafe(
        crate::db::q(pool, &sql).into_owned(),
    ))
    .bind(since)
    .bind(limit)
    .fetch_all(pool)
    .await?;
    Ok(rows)
}

/// Message prefix of the poll-time forge repo-access preflight
/// failure (`src/native/youtrack.rs`). The dashboard banner and the recovery
/// filter both key off it, so the two agree on what counts as an access event. SPEC-8.9.1 through SPEC-8.9.2.
pub const ACCESS_FAILURE_PREFIX: &str = "forge repo-access preflight failed";
/// Message prefix of the recovery marker recorded when a repo that
/// was failing passes the preflight again. It clears the banner. SPEC-8.9.1 through SPEC-8.9.2.
pub const ACCESS_RECOVERY_PREFIX: &str = "forge repo-access preflight passed";

/// One still-open access failure, as the dashboard banner shows it. SPEC-8.9.1 through SPEC-8.9.2.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, sqlx::FromRow)]
pub struct AccessFailure {
    pub action_name: String,
    /// The project key whose issues were skipped.
    pub context: Option<String>,
    pub message: String,
    pub last_ts: String,
    /// Occurrences in the window (the preflight re-fires every poll).
    pub count: i64,
}

/// Poll-time access failures recorded at or after `since` that no
/// later successful preflight has superseded, newest first. A repo whose grant
/// lands mid-window records a recovery marker, which drops its failures here, so
/// the banner clears itself without an operator acknowledging anything.
/// `limit` is `None` for "every match": the dashboard banner counts an outage
/// rather than rendering a bounded table, and a silently truncated count would
/// understate it. The clause is dropped rather than given a negative bound,
/// which only SQLite reads as unlimited. SPEC-8.9.1 through SPEC-8.9.2.
pub async fn access_failures_recent(
    pool: &DbPool,
    since: &str,
    limit: Option<i64>,
) -> Result<Vec<AccessFailure>> {
    let sql = format!(
        r#"
        SELECT action_name, context, message,
               MAX(ts) AS last_ts,
               COUNT(*) AS count
        FROM run_events e
        WHERE e.ts >= ?1
          AND e.message LIKE ?2 || '%'
          AND NOT EXISTS (
            SELECT 1 FROM run_events r
            WHERE r.action_name = e.action_name
              AND COALESCE(r.context, '') = COALESCE(e.context, '')
              AND r.message LIKE ?3 || '%'
              AND r.ts > e.ts
          )
        GROUP BY action_name, context, message
        ORDER BY last_ts DESC
        {}
        "#,
        match limit {
            Some(_) => "LIMIT ?4",
            None => "",
        }
    );
    let sql = crate::db::q(pool, &sql).into_owned();
    let mut query = sqlx::query_as::<_, AccessFailure>(sqlx::AssertSqlSafe(sql.as_str()))
        .bind(since)
        .bind(ACCESS_FAILURE_PREFIX)
        .bind(ACCESS_RECOVERY_PREFIX);
    if let Some(limit) = limit {
        query = query.bind(limit);
    }
    let rows = query.fetch_all(pool).await?;
    Ok(rows)
}

/// True when the newest access event recorded for `(action,
/// context)` is a failure, i.e. a passing preflight now is a recovery worth
/// recording. Keeps the success marker off the event log in the normal case,
/// where every poll passes and nothing changed. SPEC-8.9.1 through SPEC-8.9.2.
pub async fn access_failure_is_open(
    pool: &DbPool,
    action: &str,
    context: Option<&str>,
) -> Result<bool> {
    let newest: Option<String> = sqlx::query_scalar(sqlx::AssertSqlSafe(
        crate::db::q(
            pool,
            r#"
        SELECT message
        FROM run_events
        WHERE action_name = ?1
          AND COALESCE(context, '') = COALESCE(?2, '')
          AND (message LIKE ?3 || '%' OR message LIKE ?4 || '%')
        ORDER BY ts DESC, id DESC
        LIMIT 1
        "#,
        )
        .into_owned(),
    ))
    .bind(action)
    .bind(context)
    .bind(ACCESS_FAILURE_PREFIX)
    .bind(ACCESS_RECOVERY_PREFIX)
    .fetch_optional(pool)
    .await?;
    Ok(newest
        .map(|m| m.starts_with(ACCESS_FAILURE_PREFIX))
        .unwrap_or(false))
}

/// Close a `runs` row with its end state. SPEC-5.2.1.
pub async fn run_finish(
    pool: &DbPool,
    run_id: i64,
    exit_code: i32,
    jobs_processed: u32,
) -> Result<()> {
    let now = now_iso();
    // Clear current_job_key atomically with the end state. A finished
    // run has no job in flight, so every break/finish path that reaches here
    // also drops the stale "running" marker. The live stage is
    // cleared the same way so it never outlives its run.
    sqlx::query(sqlx::AssertSqlSafe(
        crate::db::q(
            pool,
            r#"
        UPDATE runs
        SET ended_at = ?, exit_code = ?, jobs_processed = ?, current_job_key = NULL, stage = NULL
        WHERE id = ?
        "#,
        )
        .into_owned(),
    ))
    .bind(&now)
    .bind(exit_code as i64)
    .bind(jobs_processed as i64)
    .bind(run_id)
    .execute(pool)
    .await?;
    // A finished run has nothing in flight; drop any stale in-flight
    // job markers alongside clearing the legacy single-job marker above.
    sqlx::query(sqlx::AssertSqlSafe(
        crate::db::q(pool, "DELETE FROM run_inflight_jobs WHERE run_id = ?").into_owned(),
    ))
    .bind(run_id)
    .execute(pool)
    .await?;
    Ok(())
}

/// Closes a `run_begin` row on EVERY exit path.
///
/// Each runner used to open the row, then apply `?` to a dozen bookkeeping
/// awaits before reaching [`run_finish`]. One transient failure (in the incident
/// it was `pool timed out while waiting for an open connection`) returned from
/// the handler with the row still open, and nothing closed it while the daemon
/// lived: a scheduled CI-failure action accumulated 19 rows over three days,
/// every one of them rendered as a running job in the web UI.
///
/// The happy path calls [`RunGuard::finish`]. Anything else (an early `?`, an
/// error return, a panic unwinding through the handler) hits `Drop`, which
/// closes the row as [`crate::exit::UNEXPECTED`]. [`reap_orphaned_runs`] (at
/// serve start) and [`cancel_orphaned_runs`] (at shutdown) are the backstop for
/// a row this cannot reach, but a long-lived daemon reaches neither, which is
/// why the guard exists. SPEC-5.2.1.
pub struct RunGuard {
    pool: DbPool,
    run_id: i64,
    finished: bool,
}

impl RunGuard {
    pub fn new(pool: &DbPool, run_id: i64) -> Self {
        Self {
            pool: pool.clone(),
            run_id,
            finished: false,
        }
    }

    /// The normal end of a run. Only a successful write disarms the guard, so a
    /// failing `run_finish` still leaves `Drop` to retry the close.
    pub async fn finish(mut self, exit_code: i32, jobs_processed: u32) -> Result<()> {
        run_finish(&self.pool, self.run_id, exit_code, jobs_processed).await?;
        self.finished = true;
        Ok(())
    }
}

impl Drop for RunGuard {
    fn drop(&mut self) {
        if self.finished {
            return;
        }
        let pool = self.pool.clone();
        let run_id = self.run_id;
        // `Drop` cannot await, so the close is spawned. `jobs_processed` stays 0:
        // the count lives in the handler frame that is unwinding, and inventing
        // one would be worse than under-reporting a run that already failed.
        match tokio::runtime::Handle::try_current() {
            Ok(handle) => {
                warn!(
                    run_id,
                    "run ended without finalizing its row; closing it as unexpected"
                );
                handle.spawn(async move {
                    if let Err(e) =
                        run_finish(&pool, run_id, crate::exit::UNEXPECTED, 0).await
                    {
                        error!(run_id, error = %e, "closing the unfinalized run row failed; it stays open until the next daemon start");
                    }
                });
            }
            Err(_) => {
                error!(
                    run_id,
                    "run ended without finalizing its row and no runtime is available to close it; it stays open until the next daemon start"
                );
            }
        }
    }
}

/// One row left in `run_inflight_jobs` by a dead process, joined to its run's
/// action name (the table itself carries no action, only `run_id`). Read by
/// [`crate::native::youtrack::reconcile_restart_inflight`] at `serve` startup
/// BEFORE [`reap_orphaned_runs`] deletes the table, since that delete is the
/// only place these rows are otherwise lost. SPEC-5.2.1.
#[derive(Debug, Clone)]
pub struct InflightJobRow {
    pub action_name: String,
    pub job_key: String,
}

/// Every row currently in `run_inflight_jobs`, each joined to its run's
/// `action_name`. Called only at startup, before any new run begins, so every
/// row here belongs to a process that died mid-job: `run_inflight_remove`
/// clears a job's own row the instant it finishes, so a live run leaves none
/// behind for its finished jobs, and the single-instance lock guarantees no
/// other process is adding rows concurrently. SPEC-5.2.1.
pub async fn run_inflight_rows_all(pool: &DbPool) -> Result<Vec<InflightJobRow>> {
    let rows: Vec<(String, String)> = sqlx::query_as(sqlx::AssertSqlSafe(
        crate::db::q(
            pool,
            r#"
        SELECT r.action_name, rij.job_key
        FROM run_inflight_jobs rij
        JOIN runs r ON r.id = rij.run_id
        "#,
        )
        .into_owned(),
    ))
    .fetch_all(pool)
    .await?;
    Ok(rows
        .into_iter()
        .map(|(action_name, job_key)| InflightJobRow {
            action_name,
            job_key,
        })
        .collect())
}

/// The count of in-flight jobs of still-open runs: this instance's `load` for
/// peers and event claims (`SPEC-3.17.5` and `SPEC-3.17.8`). Same predicate as
/// [`run_inflight_with_start`].
pub async fn run_inflight_count(pool: &DbPool) -> Result<u64> {
    let n: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(
        crate::db::q(
            pool,
            r#"
        SELECT COUNT(*)
        FROM run_inflight_jobs rij
        JOIN runs r ON r.id = rij.run_id
        WHERE r.ended_at IS NULL
        "#,
        )
        .into_owned(),
    ))
    .fetch_one(pool)
    .await?;
    Ok(n.max(0) as u64)
}

/// One `peer_claims` row (`SPEC-3.17.8`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PeerClaimRow {
    pub holder_id: String,
    pub holder_load: u64,
}

/// Insert the claim row for `event_key`. True when this call inserted it,
/// false when a row already existed (it is left untouched).
pub async fn peer_claim_insert(
    pool: &DbPool,
    event_key: &str,
    holder_id: &str,
    holder_load: u64,
) -> Result<bool> {
    let res = sqlx::query(sqlx::AssertSqlSafe(
        crate::db::q(
            pool,
            "INSERT INTO peer_claims (event_key, holder_id, holder_load, claimed_at)
         VALUES (?, ?, ?, ?) ON CONFLICT(event_key) DO NOTHING",
        )
        .into_owned(),
    ))
    .bind(event_key)
    .bind(holder_id)
    .bind(holder_load as i64)
    .bind(now_iso())
    .execute(pool)
    .await?;
    Ok(res.rows_affected() == 1)
}

/// The claim row for `event_key`, if any.
pub async fn peer_claim_get(pool: &DbPool, event_key: &str) -> Result<Option<PeerClaimRow>> {
    let row: Option<(String, i64)> = sqlx::query_as(sqlx::AssertSqlSafe(
        crate::db::q(
            pool,
            "SELECT holder_id, holder_load FROM peer_claims WHERE event_key = ?",
        )
        .into_owned(),
    ))
    .bind(event_key)
    .fetch_optional(pool)
    .await?;
    Ok(row.map(|(holder_id, load)| PeerClaimRow {
        holder_id,
        holder_load: load.max(0) as u64,
    }))
}

/// Hand the claim for `event_key` from `from_holder` to a new holder. True when
/// the row still named `from_holder` and was changed; the condition makes two
/// concurrent handovers settle on exactly one.
pub async fn peer_claim_reassign(
    pool: &DbPool,
    event_key: &str,
    from_holder: &str,
    new_holder: &str,
    new_load: u64,
) -> Result<bool> {
    let res = sqlx::query(sqlx::AssertSqlSafe(
        crate::db::q(
            pool,
            "UPDATE peer_claims SET holder_id = ?, holder_load = ?, claimed_at = ?
         WHERE event_key = ? AND holder_id = ?",
        )
        .into_owned(),
    ))
    .bind(new_holder)
    .bind(new_load as i64)
    .bind(now_iso())
    .bind(event_key)
    .bind(from_holder)
    .execute(pool)
    .await?;
    Ok(res.rows_affected() == 1)
}

/// One `peer_work_events` row: a lifecycle notice a peer sent (`SPEC-3.17.21`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PeerWorkEvent {
    pub instance_id: String,
    pub run_id: i64,
    pub event: String,
    pub key: String,
    pub pr_number: Option<i64>,
    pub at: String,
    pub received_at: String,
}

/// Store a peer's lifecycle notice, idempotent per `(instance_id, run_id, event)`.
/// True when this call inserted it, false when the row already existed.
pub async fn peer_work_event_insert(pool: &DbPool, e: &PeerWorkEvent) -> Result<bool> {
    let res = sqlx::query(sqlx::AssertSqlSafe(
        crate::db::q(
            pool,
            "INSERT INTO peer_work_events (instance_id, run_id, event, key, pr_number, at, received_at)
         VALUES (?, ?, ?, ?, ?, ?, ?) ON CONFLICT(instance_id, run_id, event) DO NOTHING",
        )
        .into_owned(),
    ))
    .bind(&e.instance_id)
    .bind(e.run_id)
    .bind(&e.event)
    .bind(&e.key)
    .bind(e.pr_number)
    .bind(&e.at)
    .bind(&e.received_at)
    .execute(pool)
    .await?;
    Ok(res.rows_affected() == 1)
}

/// One `peer_work_events` row as selected by [`peer_work_events_recent`].
type PeerWorkEventRow = (String, i64, String, String, Option<i64>, String, String);

/// One in-flight job row joined with its run's start, as selected by [`run_inflight_with_start`].
type InflightJobStartRow = (
    String,
    String,
    String,
    i64,
    Option<String>,
    Option<String>,
    Option<i64>,
);

/// The newest `limit` peer notices, newest first, for the Status page (`SPEC-3.17.12`).
pub async fn peer_work_events_recent(pool: &DbPool, limit: i64) -> Result<Vec<PeerWorkEvent>> {
    let rows: Vec<PeerWorkEventRow> = sqlx::query_as(sqlx::AssertSqlSafe(
        crate::db::q(
            pool,
            "SELECT instance_id, run_id, event, key, pr_number, at, received_at
             FROM peer_work_events ORDER BY received_at DESC, instance_id, run_id, event LIMIT ?",
        )
        .into_owned(),
    ))
    .bind(limit)
    .fetch_all(pool)
    .await?;
    Ok(rows
        .into_iter()
        .map(
            |(instance_id, run_id, event, key, pr_number, at, received_at)| PeerWorkEvent {
                instance_id,
                run_id,
                event,
                key,
                pr_number,
                at,
                received_at,
            },
        )
        .collect())
}

/// The live run for `key` on this instance, if any: the in-flight row of a still-open run
/// (`SPEC-3.17.14`). Returns `(run_id, stage, started_at)`.
pub async fn live_run_for_key(
    pool: &DbPool,
    key: &str,
) -> Result<Option<(i64, Option<String>, String)>> {
    let row: Option<(i64, Option<String>, String)> = sqlx::query_as(sqlx::AssertSqlSafe(
        crate::db::q(
            pool,
            r#"
        SELECT rij.run_id, rij.stage, r.started_at
        FROM run_inflight_jobs rij
        JOIN runs r ON r.id = rij.run_id
        WHERE r.ended_at IS NULL AND rij.job_key = ?
        ORDER BY r.started_at LIMIT 1
        "#,
        )
        .into_owned(),
    ))
    .bind(key)
    .fetch_optional(pool)
    .await?;
    Ok(row)
}

/// The newest recorded outcome for `key`: `(outcome, ended_at)` (`SPEC-3.17.14`). Rows from before the
/// `outcome` column existed hold NULL there and are not outcomes, so they are skipped.
pub async fn latest_outcome_for_key(pool: &DbPool, key: &str) -> Result<Option<(String, String)>> {
    let row: Option<(String, String)> = sqlx::query_as(sqlx::AssertSqlSafe(
        crate::db::q(
            pool,
            "SELECT outcome, ts FROM job_outcomes WHERE job_key = ? AND outcome IS NOT NULL ORDER BY ts DESC LIMIT 1",
        )
        .into_owned(),
    ))
    .bind(key)
    .fetch_optional(pool)
    .await?;
    Ok(row)
}

/// One in-flight job of a still-open run: its action, job key and the run's
/// start time. Served to peers by `GET /api/peer/state` (`SPEC-3.17.5`).
#[derive(Debug, Clone)]
pub struct InflightJobStart {
    pub action_name: String,
    pub job_key: String,
    pub started_at: String,
    /// This instance's local run id (`SPEC-3.17.20`).
    pub run_id: i64,
    /// The `SPEC-3.14.2` stage; `None` for a job with no attempt stage (a scripted or webhook job) and until the attempt starts.
    pub stage: Option<String>,
    /// The PR branch and number, `None` until a PR exists.
    pub branch: Option<String>,
    pub pr_number: Option<i64>,
}

/// Every `run_inflight_jobs` row of a still-open run, with the run's start.
/// Unlike [`run_inflight_rows_all`] this is safe to call on a live daemon.
pub async fn run_inflight_with_start(pool: &DbPool) -> Result<Vec<InflightJobStart>> {
    let rows: Vec<InflightJobStartRow> =
        sqlx::query_as(sqlx::AssertSqlSafe(
            crate::db::q(
                pool,
                r#"
        SELECT r.action_name, rij.job_key, r.started_at, rij.run_id, rij.stage, rij.branch, rij.pr_number
        FROM run_inflight_jobs rij
        JOIN runs r ON r.id = rij.run_id
        WHERE r.ended_at IS NULL
        ORDER BY r.started_at, rij.job_key
        "#,
            )
            .into_owned(),
        ))
        .fetch_all(pool)
        .await?;
    Ok(rows
        .into_iter()
        .map(
            |(action_name, job_key, started_at, run_id, stage, branch, pr_number)| {
                InflightJobStart {
                    action_name,
                    job_key,
                    started_at,
                    run_id,
                    stage,
                    branch,
                    pr_number,
                }
            },
        )
        .collect())
}

/// Reconcile runs left open at daemon SHUTDOWN, after the cancel
/// grace elapsed. Those runs were stopped by this process, so they close as
/// `exit::CANCELLED`, the same sentinel the live-cancel path uses.
/// The startup sweep is [`reap_orphaned_runs`], which closes with a different
/// code because nothing cancelled those rows. Returns the number reconciled. SPEC-5.2.1.
pub async fn cancel_orphaned_runs(pool: &DbPool) -> Result<u64> {
    close_open_runs(pool, crate::exit::CANCELLED).await
}

/// The startup reap. A freshly started daemon holds the
/// single-instance lock, so no row still open can belong to a live run: each is
/// a leftover from a process that died without finalizing, or a row stranded
/// between `run_begin` and `run_finish` (the failure [`RunGuard`] now prevents).
/// Neither is a cancel, so they close as `exit::UNEXPECTED` and stay
/// distinguishable from an operator's `claude-run stop`. Returns the number
/// reaped; the caller logs a non-zero count at `warn`.
///
/// The caller MUST run
/// [`crate::native::youtrack::reconcile_restart_inflight`] against
/// [`run_inflight_rows_all`] before calling this: this function's own
/// `DELETE FROM run_inflight_jobs` is unconditional and carries no tracker
/// call, so it is the last chance to read which issue keys a dead process had
/// moved to `Working` and never finished. SPEC-5.2.1.
pub async fn reap_orphaned_runs(pool: &DbPool) -> Result<u64> {
    close_open_runs(pool, crate::exit::UNEXPECTED).await
}

/// Close every run row with no end state, stamping `exit_code`. `job_outcomes`
/// is left untouched: a job either has an outcome or it does not, and no
/// synthetic outcomes are invented. This is a pure DB reconcile: the run's
/// process is already gone, so there is no child to terminate or `post` phase to
/// run. SPEC-5.2.1.
async fn close_open_runs(pool: &DbPool, exit_code: i32) -> Result<u64> {
    let now = now_iso();
    // A dead process reports no stage; clear it with the end state.
    let result = sqlx::query(sqlx::AssertSqlSafe(
        crate::db::q(
            pool,
            "UPDATE runs SET ended_at = ?, exit_code = ?, stage = NULL WHERE ended_at IS NULL",
        )
        .into_owned(),
    ))
    .bind(&now)
    .bind(exit_code as i64)
    .execute(pool)
    .await?;
    // Nothing of the dead process is in flight, so any in-flight job
    // markers it left are leftovers. Clear them all.
    sqlx::query(sqlx::AssertSqlSafe(
        crate::db::q(pool, "DELETE FROM run_inflight_jobs").into_owned(),
    ))
    .execute(pool)
    .await?;
    Ok(result.rows_affected())
}

/// A `job_outcomes` row to insert. SPEC-5.2.1.
#[derive(Debug)]
pub struct JobOutcome<'a> {
    pub run_id: i64,
    pub action_name: &'a str,
    pub job_key: &'a str,
    pub attempt: u32,
    pub ok: bool,
    pub claude_ran: bool,
    pub claude_ok: bool,
    pub claude_cost_usd: f64,
    pub attempt_counted: bool,
    pub summary: Option<&'a str>,
    pub stream_log_path: Option<&'a str>,
    /// Full per-job pipeline elapsed in milliseconds.
    pub duration_ms: i64,
    /// The job's claude run hit the wall-clock limit (exit 124) and
    /// was SIGKILLed. Distinct from a hard failure (`ok = 0`, `timed_out = 0`):
    /// the UI badges it separately and the failed-job count excludes it.
    pub timed_out: bool,
    /// SPEC-3.14.2: the attempt's stage (`initial`, `retry-2`, ...).
    pub stage: &'a str,
    /// SPEC-3.14.8: the attempt's outcome, an
    /// [`crate::attempt_steps::Outcome`] string.
    pub outcome: &'a str,
}

/// How often a `run_summaries` insert is retried after losing the `seq` race
/// to a concurrent writer on the same store (`SPEC-3.17.10`).
const SUMMARY_SEQ_ATTEMPTS: u32 = 8;

/// SPEC-5.2.1. Also writes this outcome's `run_summaries` row in the same
/// transaction (`SPEC-3.17.10`), so the two never disagree.
pub async fn job_outcome_insert(pool: &DbPool, r: &JobOutcome<'_>) -> Result<()> {
    let own_id = crate::settings::ensure_instance_id(pool).await?;
    let run_uuid = crate::peer::new_uuid_v4()?;
    let ended = Utc::now();
    let now = ended.to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    let started = (ended - chrono::Duration::milliseconds(r.duration_ms.max(0)))
        .to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    for attempt in 1..=SUMMARY_SEQ_ATTEMPTS {
        let mut tx = pool.begin().await?;
        sqlx::query(sqlx::AssertSqlSafe(
            crate::db::q(
                pool,
                r#"
        INSERT INTO job_outcomes (
            run_id, action_name, job_key, attempt, ts, ok,
            claude_ran, claude_ok, claude_cost_usd, attempt_counted,
            summary, stream_log_path, duration_ms, timed_out, stage, outcome
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        "#,
            )
            .into_owned(),
        ))
        .bind(r.run_id)
        .bind(r.action_name)
        .bind(r.job_key)
        .bind(r.attempt as i64)
        .bind(&now)
        .bind(r.ok as i64)
        .bind(r.claude_ran as i64)
        .bind(r.claude_ok as i64)
        .bind(r.claude_cost_usd)
        .bind(r.attempt_counted as i64)
        .bind(r.summary)
        .bind(r.stream_log_path)
        .bind(r.duration_ms)
        .bind(r.timed_out as i64)
        .bind(r.stage)
        .bind(r.outcome)
        .execute(&mut *tx)
        .await?;
        // The next `seq` is read and written by one statement; the unique
        // `(instance_id, seq)` index turns a concurrent writer's identical
        // pick into an error, which rolls this transaction back and retries.
        let summary = sqlx::query(sqlx::AssertSqlSafe(
            crate::db::q(
                pool,
                r#"
        INSERT INTO run_summaries (
            run_uuid, instance_id, seq, action_name, job_key, attempt, outcome, ok,
            started_at, ended_at, duration_ms, cost_usd, timed_out
        )
        SELECT ?, ?, COALESCE(MAX(seq), 0) + 1, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?
        FROM run_summaries WHERE instance_id = ?
        "#,
            )
            .into_owned(),
        ))
        .bind(&run_uuid)
        .bind(&own_id)
        .bind(r.action_name)
        .bind(r.job_key)
        .bind(r.attempt as i64)
        .bind(r.outcome)
        .bind(r.ok as i64)
        .bind(&started)
        .bind(&now)
        .bind(r.duration_ms)
        .bind(r.claude_cost_usd)
        .bind(r.timed_out as i64)
        .bind(&own_id)
        .execute(&mut *tx)
        .await;
        match summary {
            Ok(_) => {
                tx.commit().await?;
                return Ok(());
            }
            Err(sqlx::Error::Database(e)) if e.is_unique_violation() => {
                warn!(
                    attempt,
                    job_key = r.job_key,
                    "run_summaries seq collided with a concurrent writer; retrying"
                );
            }
            Err(e) => return Err(e.into()),
        }
    }
    Err(crate::error::Error::Other(anyhow::anyhow!(
        "run_summaries seq still collided after {SUMMARY_SEQ_ATTEMPTS} attempts for job `{}`",
        r.job_key
    )))
}

/// One `run_summaries` row (`SPEC-3.17.10`): the highlights of one job
/// outcome, as stored and as served to peers.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct RunSummary {
    pub run_uuid: String,
    pub instance_id: String,
    pub seq: i64,
    pub action_name: String,
    pub job_key: String,
    pub attempt: i64,
    pub outcome: String,
    pub ok: bool,
    pub started_at: String,
    pub ended_at: String,
    pub duration_ms: i64,
    pub cost_usd: f64,
    pub timed_out: bool,
}

type RunSummaryTuple = (
    String,
    String,
    i64,
    String,
    String,
    i64,
    String,
    i64,
    String,
    String,
    i64,
    f64,
    i64,
);

const RUN_SUMMARY_COLUMNS: &str = "run_uuid, instance_id, seq, action_name, job_key, attempt, \
     outcome, ok, started_at, ended_at, duration_ms, cost_usd, timed_out";

fn run_summary_of(t: RunSummaryTuple) -> RunSummary {
    RunSummary {
        run_uuid: t.0,
        instance_id: t.1,
        seq: t.2,
        action_name: t.3,
        job_key: t.4,
        attempt: t.5,
        outcome: t.6,
        ok: t.7 != 0,
        started_at: t.8,
        ended_at: t.9,
        duration_ms: t.10,
        cost_usd: t.11,
        timed_out: t.12 != 0,
    }
}

/// `instance_id`'s own rows with `seq` above `after`, ascending, at most
/// `limit` (`SPEC-3.17.5`, `GET /api/peer/summaries`).
pub async fn run_summaries_since(
    pool: &DbPool,
    instance_id: &str,
    after: i64,
    limit: i64,
) -> Result<Vec<RunSummary>> {
    let sql = format!(
        "SELECT {RUN_SUMMARY_COLUMNS} FROM run_summaries \
         WHERE instance_id = ? AND seq > ? ORDER BY seq ASC LIMIT ?"
    );
    let rows: Vec<RunSummaryTuple> =
        sqlx::query_as(sqlx::AssertSqlSafe(crate::db::q(pool, &sql).into_owned()))
            .bind(instance_id)
            .bind(after)
            .bind(limit)
            .fetch_all(pool)
            .await?;
    Ok(rows.into_iter().map(run_summary_of).collect())
}

/// A peer's pull cursor (`SPEC-3.17.10`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PeerCursor {
    pub after_seq: i64,
    pub last_success_at: Option<String>,
    pub last_error: Option<String>,
}

/// The `peer_cursors` row for a peer's `instance_id`, if one exists.
pub async fn peer_cursor_get(pool: &DbPool, peer_instance_id: &str) -> Result<Option<PeerCursor>> {
    let row: Option<(i64, Option<String>, Option<String>)> = sqlx::query_as(sqlx::AssertSqlSafe(
        crate::db::q(
            pool,
            "SELECT after_seq, last_success_at, last_error FROM peer_cursors \
             WHERE peer_instance_id = ?",
        )
        .into_owned(),
    ))
    .bind(peer_instance_id)
    .fetch_optional(pool)
    .await?;
    Ok(
        row.map(|(after_seq, last_success_at, last_error)| PeerCursor {
            after_seq,
            last_success_at,
            last_error,
        }),
    )
}

/// Apply one validated batch and advance the cursor to `new_after` in a single
/// transaction (`SPEC-3.17.10`). Rows already present by `run_uuid` are
/// ignored. Returns how many rows were new. Any error rolls both back.
pub async fn run_summaries_apply(
    pool: &DbPool,
    peer_instance_id: &str,
    rows: &[RunSummary],
    new_after: i64,
) -> Result<u64> {
    let mut tx = pool.begin().await?;
    let mut inserted = 0;
    let insert = crate::db::q(
        pool,
        &format!(
            "INSERT INTO run_summaries ({RUN_SUMMARY_COLUMNS}) \
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT(run_uuid) DO NOTHING"
        ),
    )
    .into_owned();
    for r in rows {
        let res = sqlx::query(sqlx::AssertSqlSafe(insert.clone()))
            .bind(&r.run_uuid)
            .bind(&r.instance_id)
            .bind(r.seq)
            .bind(&r.action_name)
            .bind(&r.job_key)
            .bind(r.attempt)
            .bind(&r.outcome)
            .bind(r.ok as i64)
            .bind(&r.started_at)
            .bind(&r.ended_at)
            .bind(r.duration_ms)
            .bind(r.cost_usd)
            .bind(r.timed_out as i64)
            .execute(&mut *tx)
            .await?;
        inserted += res.rows_affected();
    }
    sqlx::query(sqlx::AssertSqlSafe(
        crate::db::q(
            pool,
            "INSERT INTO peer_cursors (peer_instance_id, after_seq, last_success_at, last_error) \
             VALUES (?, ?, ?, NULL) ON CONFLICT(peer_instance_id) DO UPDATE SET \
             after_seq = excluded.after_seq, last_success_at = excluded.last_success_at, \
             last_error = NULL",
        )
        .into_owned(),
    ))
    .bind(peer_instance_id)
    .bind(new_after)
    .bind(now_iso())
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(inserted)
}

/// Record a failed pull against the peer's cursor row, leaving `after_seq`
/// untouched (`SPEC-3.17.10`).
pub async fn peer_cursor_record_error(
    pool: &DbPool,
    peer_instance_id: &str,
    error: &str,
) -> Result<()> {
    sqlx::query(sqlx::AssertSqlSafe(
        crate::db::q(
            pool,
            "INSERT INTO peer_cursors (peer_instance_id, after_seq, last_success_at, last_error) \
             VALUES (?, 0, NULL, ?) ON CONFLICT(peer_instance_id) DO UPDATE SET \
             last_error = excluded.last_error",
        )
        .into_owned(),
    ))
    .bind(peer_instance_id)
    .bind(error)
    .execute(pool)
    .await?;
    Ok(())
}

/// SPEC-3.13.1 through SPEC-3.13.5: the number of completed attempts the expected duration is the
/// median of.
pub const EXPECTED_WINDOW: usize = 20;
/// SPEC-3.13.1 through SPEC-3.13.5: fewer completed attempts than this say "no history".
pub const EXPECTED_MIN_ATTEMPTS: usize = 3;
/// SPEC-3.13.1 through SPEC-3.13.5: attempts older than this many days are left out, so a
/// slow period ages out of the estimate instead of lingering in a quiet action's last 20.
pub const EXPECTED_MAX_AGE_DAYS: i64 = 7;

/// SPEC-3.13.1 through SPEC-3.13.5: what a start notice says about how long the work should take.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExpectedDuration {
    /// Fewer than [`EXPECTED_MIN_ATTEMPTS`] completed attempts of the action and stage.
    NoHistory,
    /// The median of the last [`EXPECTED_WINDOW`] completed attempts within [`EXPECTED_MAX_AGE_DAYS`].
    Median(std::time::Duration),
    /// The history could not be read; the failure is logged where it happened.
    Unavailable,
}

impl ExpectedDuration {
    /// SPEC-3.13.1 through SPEC-3.13.5 / SPEC-4.3.57 through SPEC-4.3.61: the text after `Expected duration: `.
    pub fn render(&self) -> String {
        match self {
            ExpectedDuration::NoHistory => "no history".to_string(),
            ExpectedDuration::Median(d) => {
                let secs = d.as_secs();
                if secs >= 60 {
                    format!("{}m {}s", secs / 60, secs % 60)
                } else {
                    format!("{secs}s")
                }
            }
            ExpectedDuration::Unavailable => {
                "unavailable (the attempt history could not be read)".to_string()
            }
        }
    }
}

/// SPEC-3.13.1 through SPEC-3.13.5: the median of `durations_ms`, or [`ExpectedDuration::NoHistory`]
/// under [`EXPECTED_MIN_ATTEMPTS`] values. An even count averages the two
/// middle values. The median, not the mean, so one timeout does not skew it.
pub fn median_duration(durations_ms: &[i64]) -> ExpectedDuration {
    if durations_ms.len() < EXPECTED_MIN_ATTEMPTS {
        return ExpectedDuration::NoHistory;
    }
    let mut sorted = durations_ms.to_vec();
    sorted.sort_unstable();
    let mid = sorted.len() / 2;
    let ms = if sorted.len() % 2 == 1 {
        sorted[mid]
    } else {
        (sorted[mid - 1] + sorted[mid]) / 2
    };
    ExpectedDuration::Median(std::time::Duration::from_millis(ms.max(0) as u64))
}

/// SPEC-3.13.1 through SPEC-3.13.5: the durations of the last [`EXPECTED_WINDOW`] completed attempts
/// of `action` at `stage` that finished within [`EXPECTED_MAX_AGE_DAYS`], newest first. A row with
/// no measured duration (`duration_ms = 0`, as the webhook runs record) is not a completed measurement.
pub async fn recent_attempt_durations_ms(
    pool: &DbPool,
    action: &str,
    stage: &str,
) -> Result<Vec<i64>> {
    // `ts` is RFC 3339 UTC at second precision, so a string comparison orders it.
    let since = (Utc::now() - chrono::Duration::days(EXPECTED_MAX_AGE_DAYS))
        .to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    let sql = format!(
        "SELECT duration_ms FROM job_outcomes WHERE action_name = ? AND stage = ? \
         AND attempt_counted = 1 AND duration_ms > 0 AND ts >= ? \
         ORDER BY ts DESC, id DESC LIMIT {EXPECTED_WINDOW}"
    );
    let rows: Vec<i64> =
        sqlx::query_scalar(sqlx::AssertSqlSafe(crate::db::q(pool, &sql).into_owned()))
            .bind(action)
            .bind(stage)
            .bind(since)
            .fetch_all(pool)
            .await?;
    Ok(rows)
}

/// SPEC-3.13.1 through SPEC-3.13.5: the expected duration for `action` at `stage`. A read failure is
/// logged at `error` with the action and stage and returned as
/// [`ExpectedDuration::Unavailable`], never as "no history".
pub async fn expected_duration(pool: &DbPool, action: &str, stage: &str) -> ExpectedDuration {
    match recent_attempt_durations_ms(pool, action, stage).await {
        Ok(rows) => median_duration(&rows),
        Err(e) => {
            tracing::error!(action = %action, stage = %stage, error = %e, "reading the attempt history for the expected duration failed");
            ExpectedDuration::Unavailable
        }
    }
}

// ---- Phase 2: pause + action index --------------------------------------

/// The global pause row, if set. SPEC-3.7.1 through SPEC-3.7.3.
pub async fn global_pause_status(pool: &DbPool) -> Result<Option<(String, Option<String>)>> {
    let row: Option<(String, Option<String>)> = sqlx::query_as(sqlx::AssertSqlSafe(
        crate::db::q(
            pool,
            "SELECT paused_at, reason FROM global_pause WHERE id = 1",
        )
        .into_owned(),
    ))
    .fetch_optional(pool)
    .await?;
    Ok(row)
}

/// Set (or refresh) the global pause. SPEC-3.7.1 through SPEC-3.7.3.
pub async fn global_pause_set(pool: &DbPool, reason: Option<&str>) -> Result<()> {
    let now = now_iso();
    sqlx::query(sqlx::AssertSqlSafe(
        crate::db::q(
            pool,
            r#"
        INSERT INTO global_pause (id, paused_at, reason) VALUES (1, ?, ?)
        ON CONFLICT(id) DO UPDATE SET paused_at = excluded.paused_at, reason = excluded.reason
        "#,
        )
        .into_owned(),
    ))
    .bind(&now)
    .bind(reason)
    .execute(pool)
    .await?;
    Ok(())
}

/// SPEC-3.7.1 through SPEC-3.7.3.
pub async fn global_pause_clear(pool: &DbPool) -> Result<()> {
    sqlx::query(sqlx::AssertSqlSafe(
        crate::db::q(pool, "DELETE FROM global_pause WHERE id = 1").into_owned(),
    ))
    .execute(pool)
    .await?;
    Ok(())
}

/// The per-action pause row for `action`, if set. SPEC-3.7.1 through SPEC-3.7.3.
pub async fn action_pause_status(
    pool: &DbPool,
    action: &str,
) -> Result<Option<(String, Option<String>)>> {
    let row: Option<(String, Option<String>)> = sqlx::query_as(sqlx::AssertSqlSafe(
        crate::db::q(
            pool,
            "SELECT paused_at, reason FROM paused_actions WHERE action_name = ?",
        )
        .into_owned(),
    ))
    .bind(action)
    .fetch_optional(pool)
    .await?;
    Ok(row)
}

/// Set (or refresh) the pause for one action. SPEC-3.7.1 through SPEC-3.7.3.
pub async fn action_pause_set(pool: &DbPool, action: &str, reason: Option<&str>) -> Result<()> {
    let now = now_iso();
    sqlx::query(sqlx::AssertSqlSafe(crate::db::q(pool,
        r#"
        INSERT INTO paused_actions (action_name, paused_at, reason) VALUES (?, ?, ?)
        ON CONFLICT(action_name) DO UPDATE SET paused_at = excluded.paused_at, reason = excluded.reason
        "#,
    ).into_owned()))
    .bind(action)
    .bind(&now)
    .bind(reason)
    .execute(pool)
    .await?;
    Ok(())
}

/// SPEC-3.7.1 through SPEC-3.7.3.
pub async fn action_pause_clear(pool: &DbPool, action: &str) -> Result<()> {
    sqlx::query(sqlx::AssertSqlSafe(
        crate::db::q(pool, "DELETE FROM paused_actions WHERE action_name = ?").into_owned(),
    ))
    .bind(action)
    .execute(pool)
    .await?;
    Ok(())
}

/// The `actions` table: a derived index of each loaded action YAML. SPEC-3.1.1 through SPEC-3.1.12.
#[derive(Debug, Clone, serde::Serialize)]
pub struct ActionIndexRow {
    pub name: String,
    pub file_path: String,
    pub yaml_sha256: String,
    pub enabled: bool,
    pub schedule_kind: Option<String>,
    pub schedule_spec: Option<String>,
    pub last_seen_at: String,
    pub parse_error: Option<String>,
    /// Optional URL template for rendering job keys as links.
    pub link_template: Option<String>,
    /// The action's configured `concurrency.max_parallel`, cached in
    /// the index so the scheduler can resolve the `max_parallel_global` auto
    /// default without re-parsing every action's YAML each tick. Defaults to 1
    /// in the schema; the one query that reads this row always selects it.
    pub max_parallel: i64,
}

// By hand rather than derived, because `enabled` is an integer 0/1
// column on both backends. See `crate::db::flag`.
impl sqlx::FromRow<'_, sqlx::any::AnyRow> for ActionIndexRow {
    fn from_row(row: &sqlx::any::AnyRow) -> sqlx::Result<Self> {
        use sqlx::Row;
        Ok(Self {
            name: row.try_get("name")?,
            file_path: row.try_get("file_path")?,
            yaml_sha256: row.try_get("yaml_sha256")?,
            enabled: crate::db::flag(row, "enabled")?,
            schedule_kind: row.try_get("schedule_kind")?,
            schedule_spec: row.try_get("schedule_spec")?,
            last_seen_at: row.try_get("last_seen_at")?,
            parse_error: row.try_get("parse_error")?,
            link_template: row.try_get("link_template")?,
            max_parallel: row.try_get("max_parallel")?,
        })
    }
}

/// SPEC-3.1.1 through SPEC-3.1.12.
pub async fn action_index_upsert(pool: &DbPool, row: &ActionIndexRow) -> Result<()> {
    sqlx::query(sqlx::AssertSqlSafe(
        crate::db::q(
            pool,
            r#"
        INSERT INTO actions (
            name, file_path, yaml_sha256, enabled,
            schedule_kind, schedule_spec, last_seen_at, parse_error, link_template, max_parallel
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(name) DO UPDATE SET
            file_path = excluded.file_path,
            yaml_sha256 = excluded.yaml_sha256,
            enabled = excluded.enabled,
            schedule_kind = excluded.schedule_kind,
            schedule_spec = excluded.schedule_spec,
            last_seen_at = excluded.last_seen_at,
            parse_error = excluded.parse_error,
            link_template = excluded.link_template,
            max_parallel = excluded.max_parallel
        "#,
        )
        .into_owned(),
    ))
    .bind(&row.name)
    .bind(&row.file_path)
    .bind(&row.yaml_sha256)
    .bind(row.enabled as i64)
    .bind(&row.schedule_kind)
    .bind(&row.schedule_spec)
    .bind(&row.last_seen_at)
    .bind(&row.parse_error)
    .bind(&row.link_template)
    .bind(row.max_parallel)
    .execute(pool)
    .await?;
    Ok(())
}

/// Every action index row, alphabetical by name. SPEC-3.1.1 through SPEC-3.1.12.
pub async fn action_index_list(pool: &DbPool) -> Result<Vec<ActionIndexRow>> {
    let rows = sqlx::query_as::<_, ActionIndexRow>(sqlx::AssertSqlSafe(crate::db::q(pool,
        "SELECT name, file_path, yaml_sha256, enabled, schedule_kind, schedule_spec, last_seen_at, parse_error, link_template, max_parallel FROM actions ORDER BY name",
    ).into_owned()))
    .fetch_all(pool)
    .await?;
    Ok(rows)
}

/// The most recent `runs.started_at` for `action`. SPEC-5.2.1.
pub async fn action_last_run_started(pool: &DbPool, action: &str) -> Result<Option<String>> {
    let row: Option<(String,)> = sqlx::query_as(sqlx::AssertSqlSafe(
        crate::db::q(
            pool,
            "SELECT started_at FROM runs WHERE action_name = ? ORDER BY started_at DESC LIMIT 1",
        )
        .into_owned(),
    ))
    .bind(action)
    .fetch_optional(pool)
    .await?;
    Ok(row.map(|(s,)| s))
}

/// Delete the `actions` index row for `name`. Returns `false` when
/// no row matched, mirroring [`secret_delete`]. Only touches the derived index;
/// the caller is responsible for the on-disk YAML and the runtime purge. SPEC-3.1.1 through SPEC-3.1.12.
pub async fn action_index_delete(pool: &DbPool, name: &str) -> Result<bool> {
    let res = sqlx::query(sqlx::AssertSqlSafe(
        crate::db::q(pool, "DELETE FROM actions WHERE name = ?").into_owned(),
    ))
    .bind(name)
    .execute(pool)
    .await?;
    Ok(res.rows_affected() > 0)
}

/// Purge an action's control state on delete: the `attempt_counters`
/// and `daily_ledger` rows keyed on `action_name`. The `paused_actions` row is
/// cleared separately via [`action_pause_clear`]. Run history (`runs`,
/// `job_outcomes`) and on-disk stream logs are intentionally left intact so a
/// re-created same-name action re-associates its audit trail. SPEC-3.1.1 through SPEC-3.1.12.
pub async fn action_runtime_purge(pool: &DbPool, name: &str) -> Result<()> {
    sqlx::query(sqlx::AssertSqlSafe(
        crate::db::q(pool, "DELETE FROM attempt_counters WHERE action_name = ?").into_owned(),
    ))
    .bind(name)
    .execute(pool)
    .await?;
    sqlx::query(sqlx::AssertSqlSafe(
        crate::db::q(pool, "DELETE FROM daily_ledger WHERE action_name = ?").into_owned(),
    ))
    .bind(name)
    .execute(pool)
    .await?;
    Ok(())
}

/// Purge an action's derived index + control state in one call:
/// the `actions` index row, the `paused_actions` row, and the
/// `attempt_counters` / `daily_ledger` rows. Returns the index row's prior
/// existence (`true` = a row was deleted), so callers can distinguish a real
/// delete from an unknown action. History (`runs`, `job_outcomes`) is kept. SPEC-3.1.1 through SPEC-3.1.12.
pub async fn action_purge_state(pool: &DbPool, name: &str) -> Result<bool> {
    let existed = action_index_delete(pool, name).await?;
    action_pause_clear(pool, name).await?;
    action_runtime_purge(pool, name).await?;
    Ok(existed)
}

/// True when a run for `action` is still in flight in the DB (a
/// `runs` row with no `ended_at`). The delete flow refuses with a conflict when
/// this holds. The daemon additionally consults its in-memory in-flight set for
/// a job dispatched but not yet recorded as a run. SPEC-4.2.1 through SPEC-4.2.2 (action delete refusal).
pub async fn action_has_active_run(pool: &DbPool, action: &str) -> Result<bool> {
    let row: Option<(i64,)> = sqlx::query_as(sqlx::AssertSqlSafe(
        crate::db::q(
            pool,
            "SELECT id FROM runs WHERE action_name = ? AND ended_at IS NULL LIMIT 1",
        )
        .into_owned(),
    ))
    .bind(action)
    .fetch_optional(pool)
    .await?;
    Ok(row.is_some())
}

/// One still-open run, for the Status page.s quiet indicator and the
/// `/api/status` activity block. SPEC-4.2.1 through SPEC-4.2.2.
#[derive(Debug, Clone, serde::Serialize)]
pub struct ActiveRun {
    pub id: i64,
    pub action_name: String,
    pub started_at: String,
}

/// Every run row with no `ended_at`, oldest first. Trustworthy as a
/// liveness signal because [`reap_orphaned_runs`] closes every leftover row at
/// daemon startup and [`RunGuard`] closes one whose handler errors, panics, or
/// drops its future mid-run, so an open row means a run really is executing. Returns the
/// rows (not a count) so the busy indicator can list and link each one.
///
/// This is only HALF the quiet signal: it misses a run dispatched but not yet
/// past `run_begin`. The daemon's in-flight map covers that, and the two are
/// combined in `crate::api::activity`. SPEC-4.2.1 through SPEC-4.2.2.
pub async fn active_runs(pool: &DbPool) -> Result<Vec<ActiveRun>> {
    let rows: Vec<(i64, String, String)> = sqlx::query_as(sqlx::AssertSqlSafe(crate::db::q(
        pool,
        "SELECT id, action_name, started_at FROM runs WHERE ended_at IS NULL ORDER BY started_at",
    ).into_owned()))
    .fetch_all(pool)
    .await?;
    Ok(rows
        .into_iter()
        .map(|(id, action_name, started_at)| ActiveRun {
            id,
            action_name,
            started_at,
        })
        .collect())
}

/// The set of job keys currently in flight across every still-open
/// (not-yet-finished) run of `action`. A re-gather started while a prior run is
/// working an issue dedups its gathered jobs against this set, so an overlapping
/// pickup run never re-claims work another open run already holds. Joins
/// `run_inflight_jobs` (per-job markers, migration 0007) to the open `runs` rows.
/// SPEC-3.1.1 through SPEC-3.1.12 (dedup against in-flight work).
pub async fn action_inflight_keys(pool: &DbPool, action: &str) -> Result<Vec<String>> {
    let rows: Vec<(String,)> = sqlx::query_as(sqlx::AssertSqlSafe(
        crate::db::q(
            pool,
            r#"
        SELECT rij.job_key
        FROM run_inflight_jobs rij
        JOIN runs r ON r.id = rij.run_id
        WHERE r.action_name = ? AND r.ended_at IS NULL
        "#,
        )
        .into_owned(),
    ))
    .bind(action)
    .fetch_all(pool)
    .await?;
    Ok(rows.into_iter().map(|(k,)| k).collect())
}

/// SPEC-3.12.3 and SPEC-3.17.7: the job keys with an in-flight row under ANY action's open run.
/// The stuck-`Working` sweep lists issues across every action, so it must ask this, not
/// [`action_inflight_keys`], before it decides an issue is stranded.
pub async fn open_inflight_keys(pool: &DbPool) -> Result<Vec<String>> {
    let rows: Vec<(String,)> = sqlx::query_as(sqlx::AssertSqlSafe(
        crate::db::q(
            pool,
            r#"
        SELECT rij.job_key
        FROM run_inflight_jobs rij
        JOIN runs r ON r.id = rij.run_id
        WHERE r.ended_at IS NULL
        "#,
        )
        .into_owned(),
    ))
    .fetch_all(pool)
    .await?;
    Ok(rows.into_iter().map(|(k,)| k).collect())
}

/// The set of CONCURRENCY keys currently in flight across every
/// still-open run of `action`. A re-gather dedups its gathered jobs against this
/// set (by each job's concurrency key), so an overlapping pickup run never
/// gathers a second same-key job while that key is already in flight and could
/// only park on the KeyGate. NULL `concurrency_key` values (rows written before
/// migration 0016) are ignored. Joins `run_inflight_jobs` to the open `runs`.
/// SPEC-3.1.1 through SPEC-3.1.12 (concurrency keys).
pub async fn action_inflight_concurrency_keys(pool: &DbPool, action: &str) -> Result<Vec<String>> {
    let rows: Vec<(String,)> = sqlx::query_as(sqlx::AssertSqlSafe(
        crate::db::q(
            pool,
            r#"
        SELECT DISTINCT rij.concurrency_key
        FROM run_inflight_jobs rij
        JOIN runs r ON r.id = rij.run_id
        WHERE r.action_name = ? AND r.ended_at IS NULL
          AND rij.concurrency_key IS NOT NULL
        "#,
        )
        .into_owned(),
    ))
    .bind(action)
    .fetch_all(pool)
    .await?;
    Ok(rows.into_iter().map(|(k,)| k).collect())
}

/// The set of CONCURRENCY keys currently in flight across every still-open
/// run of every action, not just one. The Status page's cargo-cache
/// Management part (`SPEC-3.10.11`) uses this to tell whether a run for
/// a given repo is in flight: the default concurrency key is
/// `project\u{1f}repo`, so a repo slug matches when it equals
/// [`crate::native::youtrack::repo_slug`] of one `\u{1f}`-separated segment of
/// one of these keys. NULL `concurrency_key` values (rows written before
/// migration 0016) are ignored.
pub async fn all_inflight_concurrency_keys(pool: &DbPool) -> Result<Vec<String>> {
    let rows: Vec<(String,)> = sqlx::query_as(sqlx::AssertSqlSafe(
        crate::db::q(
            pool,
            r#"
        SELECT DISTINCT rij.concurrency_key
        FROM run_inflight_jobs rij
        JOIN runs r ON r.id = rij.run_id
        WHERE r.ended_at IS NULL
          AND rij.concurrency_key IS NOT NULL
        "#,
        )
        .into_owned(),
    ))
    .fetch_all(pool)
    .await?;
    Ok(rows.into_iter().map(|(k,)| k).collect())
}

// ---- Encrypted secrets ---------------------------------------

/// Metadata for one stored secret. The ciphertext is never carried in this
/// view, so the listing the web UI renders can never leak a value. SPEC-7.1.1 through SPEC-7.1.5.
#[derive(Debug, Clone, sqlx::FromRow, serde::Serialize)]
pub struct SecretMeta {
    pub name: String,
    pub created_at: String,
    pub last_used_at: Option<String>,
}

/// List stored secrets (names + timestamps only), alphabetical by name. SPEC-7.1.1 through SPEC-7.1.5.
pub async fn secret_list(pool: &DbPool) -> Result<Vec<SecretMeta>> {
    let rows = sqlx::query_as::<_, SecretMeta>(sqlx::AssertSqlSafe(
        crate::db::q(
            pool,
            "SELECT name, created_at, last_used_at FROM secrets ORDER BY name",
        )
        .into_owned(),
    ))
    .fetch_all(pool)
    .await?;
    Ok(rows)
}

/// True when a secret with `name` already exists. SPEC-7.1.1 through SPEC-7.1.5.
pub async fn secret_exists(pool: &DbPool, name: &str) -> Result<bool> {
    let row: Option<(i64,)> = sqlx::query_as(sqlx::AssertSqlSafe(
        crate::db::q(pool, "SELECT id FROM secrets WHERE name = ?").into_owned(),
    ))
    .bind(name)
    .fetch_optional(pool)
    .await?;
    Ok(row.is_some())
}

/// Create a new secret, writing `ciphertext` to whichever column
/// [`crate::settings::secrets_active_key`] names. Errors via the UNIQUE
/// constraint when `name` is taken; callers should check [`secret_exists`]
/// first for a friendly message. SPEC-7.1.1 through SPEC-7.1.5, SPEC-7.1.2.
pub async fn secret_create(pool: &DbPool, name: &str, ciphertext: &[u8]) -> Result<()> {
    let now = now_iso();
    let column = crate::settings::secrets_active_key(pool).await?.column();
    sqlx::query(sqlx::AssertSqlSafe(
        crate::db::q(
            pool,
            &format!("INSERT INTO secrets (name, {column}, created_at) VALUES (?, ?, ?)"),
        )
        .into_owned(),
    ))
    .bind(name)
    .bind(ciphertext)
    .bind(&now)
    .execute(pool)
    .await?;
    Ok(())
}

/// Rotate an existing secret's value in place (keeps `created_at`), writing
/// to whichever column [`crate::settings::secrets_active_key`] names. Returns
/// `false` when no secret with `name` exists. SPEC-7.1.1 through SPEC-7.1.5,
/// SPEC-7.1.2.
pub async fn secret_rotate(pool: &DbPool, name: &str, ciphertext: &[u8]) -> Result<bool> {
    let column = crate::settings::secrets_active_key(pool).await?.column();
    let res = sqlx::query(sqlx::AssertSqlSafe(
        crate::db::q(
            pool,
            &format!("UPDATE secrets SET {column} = ? WHERE name = ?"),
        )
        .into_owned(),
    ))
    .bind(ciphertext)
    .bind(name)
    .execute(pool)
    .await?;
    Ok(res.rows_affected() > 0)
}

/// Delete a secret. Returns `false` when no secret with `name` exists. SPEC-7.1.1 through SPEC-7.1.5.
pub async fn secret_delete(pool: &DbPool, name: &str) -> Result<bool> {
    let res = sqlx::query(sqlx::AssertSqlSafe(
        crate::db::q(pool, "DELETE FROM secrets WHERE name = ?").into_owned(),
    ))
    .bind(name)
    .execute(pool)
    .await?;
    Ok(res.rows_affected() > 0)
}

/// Fetch a secret's raw ciphertext for decryption at run time, reading
/// whichever column [`crate::settings::secrets_active_key`] names. SPEC-7.1.1
/// through SPEC-7.1.5, SPEC-7.1.2.
pub async fn secret_get_ciphertext(pool: &DbPool, name: &str) -> Result<Option<Vec<u8>>> {
    let column = crate::settings::secrets_active_key(pool).await?.column();
    let row: Option<(Vec<u8>,)> = sqlx::query_as(sqlx::AssertSqlSafe(
        crate::db::q(
            pool,
            &format!("SELECT {column} FROM secrets WHERE name = ?"),
        )
        .into_owned(),
    ))
    .bind(name)
    .fetch_optional(pool)
    .await?;
    Ok(row.map(|(c,)| c))
}

/// List every stored secret's name and ciphertext from `column`, for the
/// SPEC-7.1.10 rotation transaction, which reads the legacy column under the
/// old key before re-encrypting under the new one. `column` is always one of
/// [`crate::settings::SecretsActiveKey`]'s two fixed column names, never
/// caller-supplied input.
pub async fn secret_list_with_ciphertext(
    pool: &DbPool,
    column: &str,
) -> Result<Vec<(String, Vec<u8>)>> {
    let rows: Vec<(String, Vec<u8>)> = sqlx::query_as(sqlx::AssertSqlSafe(
        crate::db::q(
            pool,
            &format!("SELECT name, {column} FROM secrets WHERE {column} IS NOT NULL"),
        )
        .into_owned(),
    ))
    .fetch_all(pool)
    .await?;
    Ok(rows)
}

/// Atomically switch the active secrets key (SPEC-7.1.10): write every
/// `(name, ciphertext)` pair into `ciphertext_pq` and flip
/// `settings.secrets.active_key` to `"pq"`, in one transaction. The caller
/// must have already decrypted, re-encrypted and verified every row under the
/// new key before calling this; any error here rolls everything back, leaving
/// the old key active.
pub async fn secret_rotation_commit(
    pool: &DbPool,
    new_ciphertexts: &[(String, Vec<u8>)],
) -> Result<()> {
    let mut tx = pool.begin().await?;
    let update =
        crate::db::q(pool, "UPDATE secrets SET ciphertext_pq = ? WHERE name = ?").into_owned();
    for (name, ciphertext) in new_ciphertexts {
        sqlx::query(sqlx::AssertSqlSafe(update.clone()))
            .bind(ciphertext)
            .bind(name)
            .execute(&mut *tx)
            .await?;
    }
    sqlx::query(sqlx::AssertSqlSafe(
        crate::db::q(
            pool,
            "INSERT INTO settings (key, value, updated_at) VALUES (?, ?, ?)
         ON CONFLICT(key) DO UPDATE SET value = excluded.value, updated_at = excluded.updated_at",
        )
        .into_owned(),
    ))
    .bind(crate::settings::SECRETS_ACTIVE_KEY)
    .bind("pq")
    .bind(now_iso())
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(())
}

/// True when any secret still carries legacy (`ciphertext`) key material,
/// gating the Secrets page's "clear old ciphertext" action (SPEC-7.1.8).
pub async fn secret_has_legacy_ciphertext(pool: &DbPool) -> Result<bool> {
    let row: Option<(i64,)> = sqlx::query_as(sqlx::AssertSqlSafe(
        crate::db::q(
            pool,
            "SELECT id FROM secrets WHERE ciphertext IS NOT NULL LIMIT 1",
        )
        .into_owned(),
    ))
    .fetch_optional(pool)
    .await?;
    Ok(row.is_some())
}

/// Clear every secret's legacy `ciphertext` column, the separate manual
/// action SPEC-7.1.8 reserves for discarding the old key material once an
/// admin is satisfied the rotation succeeded. Returns how many rows were
/// cleared. Never touches the old key FILE; only the UI, never this function,
/// names that it may be removed.
pub async fn secret_clear_legacy_ciphertext(pool: &DbPool) -> Result<u64> {
    let res = sqlx::query(sqlx::AssertSqlSafe(
        crate::db::q(
            pool,
            "UPDATE secrets SET ciphertext = NULL WHERE ciphertext IS NOT NULL",
        )
        .into_owned(),
    ))
    .execute(pool)
    .await?;
    Ok(res.rows_affected())
}

/// Bump a secret's `last_used_at` to now (best-effort run-time audit). SPEC-7.1.1 through SPEC-7.1.5.
pub async fn secret_touch(pool: &DbPool, name: &str) -> Result<()> {
    let now = now_iso();
    sqlx::query(sqlx::AssertSqlSafe(
        crate::db::q(pool, "UPDATE secrets SET last_used_at = ? WHERE name = ?").into_owned(),
    ))
    .bind(&now)
    .bind(name)
    .execute(pool)
    .await?;
    Ok(())
}

// ---- Peer API keys ---------------------------------------------------

/// Metadata for one generated peer API key. The hash is never carried in this
/// view, so the listing the Secrets page renders can never leak a key.
#[derive(Debug, Clone, sqlx::FromRow, serde::Serialize)]
pub struct ApiKeyMeta {
    pub name: String,
    pub created_at: String,
    pub last_used_at: Option<String>,
}

/// List generated API keys (names + timestamps only), alphabetical by name.
pub async fn api_key_list(pool: &DbPool) -> Result<Vec<ApiKeyMeta>> {
    let rows = sqlx::query_as::<_, ApiKeyMeta>(sqlx::AssertSqlSafe(
        crate::db::q(
            pool,
            "SELECT name, created_at, last_used_at FROM api_keys ORDER BY name",
        )
        .into_owned(),
    ))
    .fetch_all(pool)
    .await?;
    Ok(rows)
}

/// True when an API key with `name` already exists.
pub async fn api_key_exists(pool: &DbPool, name: &str) -> Result<bool> {
    let row: Option<(i64,)> = sqlx::query_as(sqlx::AssertSqlSafe(
        crate::db::q(pool, "SELECT id FROM api_keys WHERE name = ?").into_owned(),
    ))
    .bind(name)
    .fetch_optional(pool)
    .await?;
    Ok(row.is_some())
}

/// Store a newly generated API key's hash. Errors via the UNIQUE constraint
/// when `name` is taken; callers should check [`api_key_exists`] first for a
/// friendly message.
pub async fn api_key_create(pool: &DbPool, name: &str, key_hash: &str) -> Result<()> {
    let now = now_iso();
    sqlx::query(sqlx::AssertSqlSafe(
        crate::db::q(
            pool,
            "INSERT INTO api_keys (name, key_hash, created_at) VALUES (?, ?, ?)",
        )
        .into_owned(),
    ))
    .bind(name)
    .bind(key_hash)
    .bind(&now)
    .execute(pool)
    .await?;
    Ok(())
}

/// Revoke (delete) an API key. Returns `false` when no key with `name` exists.
pub async fn api_key_revoke(pool: &DbPool, name: &str) -> Result<bool> {
    let res = sqlx::query(sqlx::AssertSqlSafe(
        crate::db::q(pool, "DELETE FROM api_keys WHERE name = ?").into_owned(),
    ))
    .bind(name)
    .execute(pool)
    .await?;
    Ok(res.rows_affected() > 0)
}

/// True when at least one API key is configured.
pub async fn api_key_any_exists(pool: &DbPool) -> Result<bool> {
    let row: Option<(i64,)> = sqlx::query_as(sqlx::AssertSqlSafe(
        crate::db::q(pool, "SELECT id FROM api_keys LIMIT 1").into_owned(),
    ))
    .fetch_optional(pool)
    .await?;
    Ok(row.is_some())
}

/// True when `key_hash` matches a stored (non-revoked, since revoke deletes
/// the row) API key, bumping its `last_used_at` on a match. A database error
/// is propagated rather than treated as "no match": the peer gate must answer
/// `500`, never `401`, on a lookup failure.
pub async fn api_key_touch_if_matches(pool: &DbPool, key_hash: &str) -> Result<bool> {
    let now = now_iso();
    let res = sqlx::query(sqlx::AssertSqlSafe(
        crate::db::q(
            pool,
            "UPDATE api_keys SET last_used_at = ? WHERE key_hash = ?",
        )
        .into_owned(),
    ))
    .bind(&now)
    .bind(key_hash)
    .execute(pool)
    .await?;
    Ok(res.rows_affected() > 0)
}

// ---- Read-only reports shared by `claude-run status` and `mcp stdio` ----

/// The DB-derived blocks `claude-run status` (no daemon reachable) and the
/// `get_status` MCP tool both report, assembled once here so the two surfaces
/// cannot drift. The CLI adds its own `daemon` / `socket_expected_at` keys on
/// top; the MCP tool adds `"source": "database"` instead.
/// SPEC-4.2.1 through SPEC-4.2.2 (`GET /status`).
#[derive(Debug, Clone, serde::Serialize)]
pub struct StatusBlocks {
    pub global_paused: Option<(String, Option<String>)>,
    pub active_runs: Vec<ActiveRun>,
    pub stale_gates: Vec<StaleGate>,
    pub attempt_cap_hits: Vec<CappedKey>,
    pub actions: Vec<ActionIndexRow>,
}

/// Assemble [`StatusBlocks`] from the live DB state: global pause, open runs,
/// stale dependency gates, keys parked at their action's attempt cap, and the
/// action index. Reads the same tables [`crate::job::attempt_caps`] and the
/// constants here already governed before this function existed; see
/// `daemonless_status` in `src/bin/claude-run.rs` for the original inline form. SPEC-4.2.1 through SPEC-4.2.2.
pub async fn status_blocks(pool: &DbPool) -> Result<StatusBlocks> {
    let global_paused = global_pause_status(pool).await?;
    let actions = action_index_list(pool).await?;
    let active_runs = active_runs(pool).await?;
    let stale_gates = dependency_gates_stale(pool, now_epoch_ms(), STALE_GATE_AFTER_MS, 20).await?;
    let defaults = crate::job::RunnerDefaults::default();
    let caps = crate::blocking::in_place(|| crate::job::attempt_caps(&actions, &defaults));
    let attempt_cap_hits = attempt_cap_hits(
        pool,
        &caps,
        defaults.max_attempts_per_key,
        ATTEMPT_CAP_HITS_LIMIT,
    )
    .await?;
    Ok(StatusBlocks {
        global_paused,
        active_runs,
        stale_gates,
        attempt_cap_hits,
        actions,
    })
}

/// One `runs` row, as read back for `mcp stdio`'s `list_runs` / `get_run`
/// tools. Mirrors `RunRow` in `src/web/mod.rs` (kept private there, per
/// an instruction not to touch that module) but is its own type:
/// the two surfaces render differently enough (JSON tool result vs HTML) that
/// sharing a struct would couple them for no benefit. SPEC-4.5.1 through SPEC-4.5.4.
#[derive(Debug, Clone, serde::Serialize, sqlx::FromRow)]
pub struct RunRecord {
    pub id: i64,
    pub action_name: String,
    pub started_at: String,
    pub ended_at: Option<String>,
    pub exit_code: Option<i64>,
    pub jobs_processed: i64,
    pub triggered_by: String,
    pub current_job_key: Option<String>,
    pub stage: Option<String>,
}

const RUN_RECORD_COLUMNS: &str = "id, action_name, started_at, ended_at, exit_code, \
    jobs_processed, triggered_by, current_job_key, stage";

/// One `runs` row by id, or `None` when no run has that id. SPEC-4.5.1 through SPEC-4.5.4 (`get_run`).
pub async fn run_get(pool: &DbPool, run_id: i64) -> Result<Option<RunRecord>> {
    let sql = format!("SELECT {RUN_RECORD_COLUMNS} FROM runs WHERE id = ?");
    let row =
        sqlx::query_as::<_, RunRecord>(sqlx::AssertSqlSafe(crate::db::q(pool, &sql).into_owned()))
            .bind(run_id)
            .fetch_optional(pool)
            .await?;
    Ok(row)
}

/// Newest-first `runs` rows for `mcp stdio`'s `list_runs` tool. `action`
/// narrows to one action name; `failed_only` keeps only runs with at least one
/// job whose latest attempt hard-failed (mirrors `JOB_FAILED` in
/// `src/web/mod.rs`, duplicated here for the same reason as [`RunRecord`]). SPEC-4.5.1 through SPEC-4.5.4.
pub async fn runs_list(
    pool: &DbPool,
    action: Option<&str>,
    failed_only: bool,
    limit: i64,
) -> Result<Vec<RunRecord>> {
    let mut sql = format!("SELECT {RUN_RECORD_COLUMNS} FROM runs");
    let mut clauses: Vec<&str> = Vec::new();
    if action.is_some() {
        clauses.push("action_name = ?");
    }
    if failed_only {
        clauses.push(
            "EXISTS (SELECT 1 FROM job_outcomes o WHERE o.run_id = runs.id AND o.ok = 0 \
             AND o.timed_out = 0 AND o.attempt = (SELECT MAX(o2.attempt) FROM job_outcomes o2 \
             WHERE o2.run_id = o.run_id AND o2.job_key = o.job_key))",
        );
    }
    if !clauses.is_empty() {
        sql.push_str(" WHERE ");
        sql.push_str(&clauses.join(" AND "));
    }
    sql.push_str(" ORDER BY started_at DESC LIMIT ?");
    let dialect_sql = crate::db::q(pool, &sql);
    let mut q = sqlx::query_as::<_, RunRecord>(sqlx::AssertSqlSafe(dialect_sql.as_ref()));
    if let Some(a) = action {
        q = q.bind(a);
    }
    q = q.bind(limit);
    let rows = q.fetch_all(pool).await?;
    Ok(rows)
}

/// One `job_outcomes` row, as read back for `mcp stdio`'s `get_run` tool. SPEC-4.5.1 through SPEC-4.5.4.
#[derive(Debug, Clone, serde::Serialize)]
pub struct JobOutcomeRecord {
    pub job_key: String,
    pub attempt: i64,
    pub ts: String,
    pub ok: bool,
    pub claude_ran: bool,
    pub claude_ok: bool,
    pub claude_cost_usd: f64,
    pub duration_ms: Option<i64>,
    pub timed_out: bool,
    pub summary: Option<String>,
    pub has_stream_log: bool,
    /// SPEC-3.3.20 through SPEC-3.3.25: whether this attempt's failed verification
    /// gate left an output file on disk. Not a DB column: `mcp.rs`'s
    /// `get_run` fills this in after the fetch by checking
    /// `ClaudeInvoker::gate_output_path` for existence, the same pattern
    /// `has_stream_log` would use if it were filesystem-backed instead of a
    /// recorded column.
    #[serde(default)]
    pub has_gate_output: bool,
}

// By hand rather than derived: `ok` / `claude_ran` / `claude_ok` / `timed_out`
// are integer 0/1 columns on both backends. See `crate::db::flag`.
impl sqlx::FromRow<'_, sqlx::any::AnyRow> for JobOutcomeRecord {
    fn from_row(row: &sqlx::any::AnyRow) -> sqlx::Result<Self> {
        use sqlx::Row;
        Ok(Self {
            job_key: row.try_get("job_key")?,
            attempt: row.try_get("attempt")?,
            ts: row.try_get("ts")?,
            ok: crate::db::flag(row, "ok")?,
            claude_ran: crate::db::flag(row, "claude_ran")?,
            claude_ok: crate::db::flag(row, "claude_ok")?,
            claude_cost_usd: row.try_get("claude_cost_usd")?,
            duration_ms: row.try_get("duration_ms")?,
            timed_out: crate::db::flag(row, "timed_out")?,
            summary: row.try_get("summary")?,
            has_stream_log: row
                .try_get::<Option<String>, _>("stream_log_path")?
                .is_some(),
            has_gate_output: false,
        })
    }
}

/// Every `job_outcomes` row for one run, oldest attempt first. SPEC-4.5.1 through SPEC-4.5.4 (`get_run`).
pub async fn job_outcomes_for_run(pool: &DbPool, run_id: i64) -> Result<Vec<JobOutcomeRecord>> {
    let rows = sqlx::query_as::<_, JobOutcomeRecord>(sqlx::AssertSqlSafe(
        crate::db::q(
            pool,
            "SELECT job_key, attempt, ts, ok, claude_ran, claude_ok, claude_cost_usd, \
         duration_ms, timed_out, summary, stream_log_path \
         FROM job_outcomes WHERE run_id = ? ORDER BY id ASC",
        )
        .into_owned(),
    ))
    .bind(run_id)
    .fetch_all(pool)
    .await?;
    Ok(rows)
}

/// This run's `run_events`, warn/error diagnostics first (then newest first
/// within each group), for `mcp stdio`'s `get_run` tool. SPEC-4.5.1 through SPEC-4.5.4, SPEC-10.2.2.
pub async fn run_events_for_run(pool: &DbPool, run_id: i64) -> Result<Vec<RunEventRecord>> {
    let rows = sqlx::query_as::<_, RunEventRecord>(sqlx::AssertSqlSafe(
        crate::db::q(
            pool,
            "SELECT run_id, ts, level, context, message FROM run_events WHERE run_id = ? \
         ORDER BY (CASE WHEN level IN ('warn', 'error') THEN 0 ELSE 1 END), ts DESC, id DESC",
        )
        .into_owned(),
    ))
    .bind(run_id)
    .fetch_all(pool)
    .await?;
    Ok(rows)
}

/// The most recently recorded `job_outcomes.summary` for `job_key`, across
/// every action and run, or `None` when the key has never completed a
/// counted attempt. Backs the stuck-Working sweep's correction comment
/// (SPEC-3.12.3), which names the last recorded step alongside the
/// cause rather than only the cause.
pub async fn last_job_outcome_summary(pool: &DbPool, job_key: &str) -> Result<Option<String>> {
    let row: Option<(Option<String>,)> = sqlx::query_as(sqlx::AssertSqlSafe(
        crate::db::q(
            pool,
            "SELECT summary FROM job_outcomes WHERE job_key = ? ORDER BY id DESC LIMIT 1",
        )
        .into_owned(),
    ))
    .bind(job_key)
    .fetch_optional(pool)
    .await?;
    Ok(row.and_then(|(s,)| s))
}

/// The recorded `stream_log_path` (and the attempt it belongs to) for one
/// job's attempt in one run. `attempt = None` resolves to that job's latest
/// attempt. Returns `None` when no `job_outcomes` row matches at all (unknown
/// run/job/attempt), distinct from a matching row whose `stream_log_path` is
/// itself `NULL`. SPEC-4.5.1 through SPEC-4.5.4 (`get_stream_log`).
pub async fn job_outcome_stream_log(
    pool: &DbPool,
    run_id: i64,
    job_key: &str,
    attempt: Option<u32>,
) -> Result<Option<(i64, Option<String>)>> {
    let row: Option<(i64, Option<String>)> = match attempt {
        Some(a) => {
            sqlx::query_as(sqlx::AssertSqlSafe(
                crate::db::q(
                    pool,
                    "SELECT attempt, stream_log_path FROM job_outcomes \
                 WHERE run_id = ? AND job_key = ? AND attempt = ?",
                )
                .into_owned(),
            ))
            .bind(run_id)
            .bind(job_key)
            .bind(a as i64)
            .fetch_optional(pool)
            .await?
        }
        None => {
            sqlx::query_as(sqlx::AssertSqlSafe(
                crate::db::q(
                    pool,
                    "SELECT attempt, stream_log_path FROM job_outcomes \
                 WHERE run_id = ? AND job_key = ? ORDER BY attempt DESC LIMIT 1",
                )
                .into_owned(),
            ))
            .bind(run_id)
            .bind(job_key)
            .fetch_optional(pool)
            .await?
        }
    };
    Ok(row)
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn mem_pool() -> DbPool {
        crate::db::test_pool().await
    }

    async fn stage_of(pool: &DbPool, run_id: i64) -> Option<String> {
        sqlx::query_scalar::<_, Option<String>>(sqlx::AssertSqlSafe(
            crate::db::q(pool, "SELECT stage FROM runs WHERE id = ?").into_owned(),
        ))
        .bind(run_id)
        .fetch_one(pool)
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn run_events_probe_failure_persists_and_web_read_returns_it() {
        // A VCS probe failure recorded by gather() is persisted via
        // run_events_record and returned by the web read path
        // (run_events_for_action), proving the error is no longer log-only.
        let pool = mem_pool().await;
        let poll_ts = now_iso();
        let events = vec![
            InputEvent {
                level: "warn".into(),
                context: Some("VS".into()),
                message: "VCS probe failed (provider-CLI error); issues skipped this poll: project 'VS' not found".into(),
            },
            InputEvent {
                level: "info".into(),
                context: Some("ZZ".into()),
                message: "issues skipped: project has no enabled VCS integration".into(),
            },
        ];
        run_events_record(&pool, "youtrack", &poll_ts, &events)
            .await
            .unwrap();

        // The web read path returns both events, newest-first, with a NULL
        // run_id until backfilled (the zero-job / pre-run_begin state).
        let read = run_events_for_action(&pool, "youtrack", 50).await.unwrap();
        assert_eq!(read.len(), 2);
        let warn = read
            .iter()
            .find(|e| e.level == "warn")
            .expect("probe-failure warn event present");
        assert_eq!(warn.context.as_deref(), Some("VS"));
        assert!(warn.message.contains("VCS probe failed"));
        assert!(warn.run_id.is_none());

        // A different action does not see these events.
        assert!(run_events_for_action(&pool, "other", 50)
            .await
            .unwrap()
            .is_empty());

        // After run_begin, the poll's events backfill onto the run row.
        let run = run_begin(&pool, "youtrack", "cli").await.unwrap();
        run_events_attach(&pool, run, "youtrack", &poll_ts)
            .await
            .unwrap();
        let read = run_events_for_action(&pool, "youtrack", 50).await.unwrap();
        assert!(read.iter().all(|e| e.run_id == Some(run)));
    }

    #[tokio::test]
    async fn run_phase_event_attaches_to_its_run_and_reads_on_the_action_page() {
        // A degraded open-PR lookup is recorded mid-run, so it knows
        // its run row already and needs no attach backfill. It reads back on the
        // action page carrying that run id, and a concurrent poll's
        // NULL-run_id event is left alone.
        let pool = mem_pool().await;
        run_events_record(
            &pool,
            "youtrack",
            &now_iso(),
            &[InputEvent {
                level: "info".into(),
                context: Some("ZZ".into()),
                message: "unrelated poll event".into(),
            }],
        )
        .await
        .unwrap();
        let run = run_begin(&pool, "youtrack", "cli").await.unwrap();
        run_events_record_for_run(
            &pool,
            run,
            "youtrack",
            &[InputEvent {
                level: "warn".into(),
                context: Some("PROJ-206".into()),
                message: "open-PR lookup for `contoso/claude-run` failed (403); created anyway"
                    .into(),
            }],
        )
        .await
        .unwrap();

        let read = run_events_for_action(&pool, "youtrack", 50).await.unwrap();
        let degraded = read
            .iter()
            .find(|e| e.message.contains("open-PR lookup"))
            .expect("degraded-lookup event present on the action page");
        assert_eq!(degraded.run_id, Some(run));
        assert_eq!(degraded.context.as_deref(), Some("PROJ-206"));
        assert_eq!(degraded.level, "warn");
        // The poll event recorded before the run row stays unattached.
        let poll_event = read
            .iter()
            .find(|e| e.message == "unrelated poll event")
            .unwrap();
        assert!(poll_event.run_id.is_none());
    }

    #[tokio::test]
    async fn run_job_links_roundtrip_and_legacy_null() {
        // Set + read the per-job link map; a legacy row (no write)
        // reads back as an empty map, not an error.
        let pool = mem_pool().await;
        let run = run_begin(&pool, "act", "webhook").await.unwrap();
        assert!(run_job_links(&pool, run).await.unwrap().is_empty());

        let links = std::collections::BTreeMap::from([(
            "owner/repo#7".to_string(),
            "https://dev.a8n.run/owner/repo/actions/runs/7".to_string(),
        )]);
        run_set_job_links(&pool, run, &links).await.unwrap();
        assert_eq!(run_job_links(&pool, run).await.unwrap(), links);

        let legacy = run_begin(&pool, "act", "cli").await.unwrap();
        assert!(run_job_links(&pool, legacy).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn run_stage_roundtrips_and_clears_on_finish() {
        // Set, overwrite, explicit clear, and the run_finish clear.
        let pool = mem_pool().await;
        let run = run_begin(&pool, "act", "webhook").await.unwrap();
        assert_eq!(stage_of(&pool, run).await, None);

        run_stage_set(&pool, run, Some("downloading forgejo log"))
            .await
            .unwrap();
        assert_eq!(
            stage_of(&pool, run).await.as_deref(),
            Some("downloading forgejo log")
        );

        run_stage_set(&pool, run, Some("minting issue"))
            .await
            .unwrap();
        assert_eq!(stage_of(&pool, run).await.as_deref(), Some("minting issue"));

        run_stage_set(&pool, run, None).await.unwrap();
        assert_eq!(stage_of(&pool, run).await, None);

        run_stage_set(&pool, run, Some("triaging")).await.unwrap();
        run_finish(&pool, run, 0, 1).await.unwrap();
        assert_eq!(stage_of(&pool, run).await, None, "finish clears the stage");
    }

    async fn exit_code_of(pool: &DbPool, run_id: i64) -> Option<i64> {
        sqlx::query_scalar::<_, Option<i64>>(sqlx::AssertSqlSafe(
            crate::db::q(pool, "SELECT exit_code FROM runs WHERE id = ?").into_owned(),
        ))
        .bind(run_id)
        .fetch_one(pool)
        .await
        .unwrap()
    }

    async fn ended_at_of(pool: &DbPool, run_id: i64) -> Option<String> {
        sqlx::query_scalar::<_, Option<String>>(sqlx::AssertSqlSafe(
            crate::db::q(pool, "SELECT ended_at FROM runs WHERE id = ?").into_owned(),
        ))
        .bind(run_id)
        .fetch_one(pool)
        .await
        .unwrap()
    }

    /// The happy path closes the row with the run's own exit code.
    #[tokio::test]
    async fn run_guard_finish_closes_the_row() {
        let pool = mem_pool().await;
        let run = run_begin(&pool, "act", "scheduler").await.unwrap();

        RunGuard::new(&pool, run)
            .finish(crate::exit::OK, 4)
            .await
            .unwrap();

        assert_eq!(exit_code_of(&pool, run).await, Some(crate::exit::OK as i64));
        assert!(ended_at_of(&pool, run).await.is_some());
        let processed: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(
            crate::db::q(&pool, "SELECT jobs_processed FROM runs WHERE id = ?").into_owned(),
        ))
        .bind(run)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(processed, 4);
    }

    /// The regression. A handler that returns early (here, the
    /// `pool timed out` shape: an error between `run_begin` and `run_finish`)
    /// used to leave the row open forever, and the web UI rendered it as a
    /// running job for days. The guard closes it as `UNEXPECTED` on drop.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn run_guard_closes_the_row_when_the_handler_errors() {
        let pool = mem_pool().await;
        let run = run_begin(&pool, "act", "scheduler").await.unwrap();

        // A handler shaped like the real ones: open the row, then fail an await.
        async fn handler(pool: &DbPool, run: i64) -> Result<()> {
            let _guard = RunGuard::new(pool, run);
            Err(crate::error::Error::Other(anyhow::anyhow!(
                "pool timed out while waiting for an open connection"
            )))
        }
        assert!(handler(&pool, run).await.is_err());

        // `Drop` cannot await, so the close is spawned; wait for it to land.
        // A fixed, short poll window flaked on Postgres under
        // heavy I/O contention, so this backs off over a much wider budget.
        let ended = crate::testutil::poll_until(std::time::Duration::from_secs(20), || {
            ended_at_of(&pool, run)
        })
        .await;
        assert!(
            ended.is_some(),
            "an errored handler must not leave its run row open"
        );
        assert_eq!(
            exit_code_of(&pool, run).await,
            Some(crate::exit::UNEXPECTED as i64),
            "an unfinalized run is distinguishable from a clean finish and from a cancel"
        );
    }

    /// A guard that finished must not be re-closed by its own drop, or a clean
    /// run would be relabelled `UNEXPECTED` right after reporting success.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn run_guard_does_not_reclose_a_finished_run() {
        let pool = mem_pool().await;
        let run = run_begin(&pool, "act", "scheduler").await.unwrap();
        RunGuard::new(&pool, run)
            .finish(crate::exit::PAUSED, 1)
            .await
            .unwrap();

        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        assert_eq!(
            exit_code_of(&pool, run).await,
            Some(crate::exit::PAUSED as i64),
            "the finished exit code survives the guard's drop"
        );
    }

    #[tokio::test]
    async fn cancel_orphaned_runs_marks_only_unfinished() {
        let pool = mem_pool().await;

        // One finished run, two orphaned (no end state).
        let finished = run_begin(&pool, "act", "cli").await.unwrap();
        run_finish(&pool, finished, crate::exit::OK, 3)
            .await
            .unwrap();
        let orphan_a = run_begin(&pool, "act", "cli").await.unwrap();
        let orphan_b = run_begin(&pool, "act", "schedule").await.unwrap();

        let cancelled = cancel_orphaned_runs(&pool).await.unwrap();
        assert_eq!(cancelled, 2, "both orphaned runs reconciled");

        // Orphans now ended with the CANCELLED sentinel.
        for orphan in [orphan_a, orphan_b] {
            assert_eq!(
                exit_code_of(&pool, orphan).await,
                Some(crate::exit::CANCELLED as i64)
            );
            assert!(ended_at_of(&pool, orphan).await.is_some());
        }

        // The completed run is untouched.
        assert_eq!(
            exit_code_of(&pool, finished).await,
            Some(crate::exit::OK as i64)
        );
    }

    /// The startup reap. A row still open when the daemon starts was
    /// stranded by a process that died without finalizing, not cancelled by an
    /// operator, so it closes as `UNEXPECTED` and stays distinguishable from a
    /// `claude-run stop`. This is what cleared the 19 stranded rows a scheduled
    /// CI-failure action had left, rendered as running jobs for three days.
    #[tokio::test]
    async fn reap_orphaned_runs_closes_open_rows_as_unexpected() {
        let pool = mem_pool().await;

        let finished = run_begin(&pool, "act", "cli").await.unwrap();
        run_finish(&pool, finished, crate::exit::OK, 2)
            .await
            .unwrap();
        let orphan = run_begin(&pool, "act", "scheduler").await.unwrap();
        assert!(ended_at_of(&pool, orphan).await.is_none(), "seeded open");

        assert_eq!(reap_orphaned_runs(&pool).await.unwrap(), 1);

        assert!(
            ended_at_of(&pool, orphan).await.is_some(),
            "the orphaned row is closed"
        );
        assert_eq!(
            exit_code_of(&pool, orphan).await,
            Some(crate::exit::UNEXPECTED as i64),
            "a startup orphan is not an operator cancel"
        );
        // A completed run keeps its own outcome, and a second reap is a no-op.
        assert_eq!(
            exit_code_of(&pool, finished).await,
            Some(crate::exit::OK as i64)
        );
        assert_eq!(reap_orphaned_runs(&pool).await.unwrap(), 0);
    }

    /// Every runner that opens a run row pairs it with a
    /// [`RunGuard`], which is what closes the row on an error return (proved by
    /// `run_guard_closes_the_row_when_the_handler_errors` above). Enumerated
    /// mechanically over the runner sources so a NEW runner, or a `run_begin`
    /// added to an existing one, fails here instead of silently reintroducing
    /// the leak. Test modules are excluded: they open rows deliberately.
    ///
    /// `web/webhooks.rs`'s single `run_begin` call lives inside
    /// `begin_webhook_run`, the one opener both it and `web/comment_webhooks.rs`
    /// share; `comment_webhooks_opens_no_run_row_of_its_own` below
    /// is `web/comment_webhooks.rs`'s half of this pairing, since it has no
    /// `run_begin` call of its own to enumerate here.
    #[test]
    fn every_runner_pairs_run_begin_with_a_run_guard() {
        let src_dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
        let runners = [
            "native/youtrack.rs",
            "native/closed_issue_summary.rs",
            "daemon.rs",
            "web/webhooks.rs",
        ];
        for file in runners {
            let text = std::fs::read_to_string(src_dir.join(file)).unwrap();
            let code = text.split("\n#[cfg(test)]").next().unwrap();
            let begins = code.matches("run_begin(").count();
            let guards = code.matches("RunGuard::new(").count();
            assert!(
                begins > 0,
                "{file} no longer opens a run row; update this list"
            );
            assert_eq!(
                begins, guards,
                "{file}: {begins} run_begin call(s) but {guards} RunGuard(s); an unguarded row stays open forever when the handler errors"
            );
        }
    }

    /// Half of the pairing check: `web/comment_webhooks.rs` must
    /// open no `run_begin` row of its own; it only ever obtains one through
    /// `web/webhooks.rs::begin_webhook_run`, which
    /// `every_runner_pairs_run_begin_with_a_run_guard` above already proves is
    /// guarded. A direct `run_begin(` call added here would bypass that single
    /// guarded opener and reintroduce the leak this issue fixed.
    #[test]
    fn comment_webhooks_opens_no_run_row_of_its_own() {
        let path =
            std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src/web/comment_webhooks.rs");
        let text = std::fs::read_to_string(path).unwrap();
        let code = text.split("\n#[cfg(test)]").next().unwrap();
        assert_eq!(
            code.matches("run_begin(").count(),
            0,
            "web/comment_webhooks.rs now opens a run row directly; route it through begin_webhook_run (and its RunGuard) instead"
        );
    }

    /// Every `claude` invocation must leave a `claude_invocations`
    /// row, so plan usage is queryable history rather than only a log line. A
    /// call site that reaches `ClaudeInvoker::invoke` (or the trait method of
    /// the same name) without a matching `record_invocation` call in the same
    /// file loses that history silently. Enumerated mechanically over the
    /// known call sites, matching `every_runner_pairs_run_begin_with_a_run_guard`
    /// above, so a new `.invoke(` call site added without its
    /// `record_invocation` companion fails here instead of shipping a gap in
    /// the usage record. Test modules are excluded: a mock invoker's `.invoke(`
    /// in a test fixture records nothing.
    #[test]
    fn every_claude_invoke_call_site_pairs_with_a_record_invocation_call() {
        let src_dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
        let call_sites = [
            "job.rs",
            "native/youtrack.rs",
            "triage.rs",
            "web/comment_webhooks.rs",
        ];
        for file in call_sites {
            let text = std::fs::read_to_string(src_dir.join(file)).unwrap();
            let code = text.split("\n#[cfg(test)]").next().unwrap();
            let invokes = code.matches(".invoke(").count();
            let records = code.matches("record_invocation(").count();
            assert!(
                invokes > 0,
                "{file} no longer calls claude.invoke(); update this list"
            );
            assert_eq!(
                invokes, records,
                "{file}: {invokes} .invoke() call(s) but {records} record_invocation() call(s); a claude invocation must always leave a claude_invocations row"
            );
        }
    }

    #[tokio::test]
    async fn secrets_crud_round_trips() {
        let pool = mem_pool().await;
        assert!(secret_list(&pool).await.unwrap().is_empty());
        assert!(!secret_exists(&pool, "yt").await.unwrap());

        secret_create(&pool, "yt", b"ciphertext-v1").await.unwrap();
        assert!(secret_exists(&pool, "yt").await.unwrap());
        // Duplicate create is rejected by the UNIQUE constraint.
        assert!(secret_create(&pool, "yt", b"dup").await.is_err());

        let list = secret_list(&pool).await.unwrap();
        assert_eq!(list.len(), 1);
        assert_eq!(list[0].name, "yt");
        assert!(list[0].last_used_at.is_none());

        assert_eq!(
            secret_get_ciphertext(&pool, "yt").await.unwrap().unwrap(),
            b"ciphertext-v1"
        );

        // Rotate replaces the ciphertext; touch records use.
        assert!(secret_rotate(&pool, "yt", b"ciphertext-v2").await.unwrap());
        assert_eq!(
            secret_get_ciphertext(&pool, "yt").await.unwrap().unwrap(),
            b"ciphertext-v2"
        );
        secret_touch(&pool, "yt").await.unwrap();
        assert!(secret_list(&pool).await.unwrap()[0].last_used_at.is_some());

        // Rotating / deleting an unknown name reports "did not exist".
        assert!(!secret_rotate(&pool, "ghost", b"x").await.unwrap());
        assert!(!secret_delete(&pool, "ghost").await.unwrap());

        assert!(secret_delete(&pool, "yt").await.unwrap());
        assert!(secret_list(&pool).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn cancel_orphaned_runs_is_noop_when_none() {
        let pool = mem_pool().await;
        let finished = run_begin(&pool, "act", "cli").await.unwrap();
        run_finish(&pool, finished, crate::exit::OK, 0)
            .await
            .unwrap();

        assert_eq!(cancel_orphaned_runs(&pool).await.unwrap(), 0);
        assert_eq!(
            exit_code_of(&pool, finished).await,
            Some(crate::exit::OK as i64)
        );
    }

    #[tokio::test]
    async fn timed_out_outcome_persists_and_is_excluded_from_failed_count() {
        // A timed-out outcome round-trips `timed_out = 1` (still
        // `ok = 0`) and is NOT counted as a failed job, while a plain failure is.
        let pool = mem_pool().await;
        let run_id = run_begin(&pool, "act", "cli").await.unwrap();

        let base = JobOutcome {
            run_id,
            action_name: "act",
            job_key: "",
            attempt: 1,
            ok: false,
            claude_ran: true,
            claude_ok: false,
            claude_cost_usd: 0.1,
            attempt_counted: true,
            summary: None,
            stream_log_path: None,
            duration_ms: 10,
            timed_out: false,
            stage: "initial",
            outcome: "success",
        };
        // A hard failure and a timeout in the same run.
        job_outcome_insert(
            &pool,
            &JobOutcome {
                job_key: "FAIL-1",
                ..base
            },
        )
        .await
        .unwrap();
        job_outcome_insert(
            &pool,
            &JobOutcome {
                job_key: "TIMEOUT-1",
                timed_out: true,
                stage: "initial",
                outcome: "success",
                ..base
            },
        )
        .await
        .unwrap();

        // The timed_out column persisted exactly for the timeout job.
        let flag: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(
            crate::db::q(
                &pool,
                "SELECT timed_out FROM job_outcomes WHERE job_key = 'TIMEOUT-1'",
            )
            .into_owned(),
        ))
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(flag, 1);

        // The web failed-job count (ok = 0 AND timed_out = 0) sees only the
        // hard failure, not the timeout.
        let failed: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(crate::db::q(&pool,
            "SELECT COUNT(*) FROM job_outcomes o WHERE o.run_id = ? AND o.ok = 0 AND o.timed_out = 0",
        ).into_owned()))
        .bind(run_id)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(failed, 1, "timed-out job excluded from failed count");
    }

    // ---- Action delete ----------------------------------------

    fn index_row(name: &str, path: &str) -> ActionIndexRow {
        ActionIndexRow {
            name: name.to_string(),
            file_path: path.to_string(),
            yaml_sha256: "0".repeat(64),
            enabled: true,
            schedule_kind: None,
            schedule_spec: None,
            last_seen_at: now_iso(),
            parse_error: None,
            link_template: None,
            max_parallel: 1,
        }
    }

    async fn runs_count(pool: &DbPool, action: &str) -> i64 {
        sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(
            crate::db::q(pool, "SELECT COUNT(*) FROM runs WHERE action_name = ?").into_owned(),
        ))
        .bind(action)
        .fetch_one(pool)
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn action_index_delete_reports_existence() {
        let pool = mem_pool().await;
        action_index_upsert(&pool, &index_row("act", "/tmp/act.yml"))
            .await
            .unwrap();
        // First delete removes the row and reports it existed; second is false.
        assert!(action_index_delete(&pool, "act").await.unwrap());
        assert!(!action_index_delete(&pool, "act").await.unwrap());
        assert!(!action_index_delete(&pool, "ghost").await.unwrap());
    }

    #[tokio::test]
    async fn attempts_clear_removes_one_key_and_reports_existence() {
        let pool = mem_pool().await;
        attempts_increment(&pool, "act", "job-1").await.unwrap();
        attempts_increment(&pool, "act", "job-2").await.unwrap();

        // Clearing a key that has no row is a reported no-op.
        assert!(!attempts_clear(&pool, "act", "ghost").await.unwrap());

        // Clearing the seeded key removes only that key's row.
        assert!(attempts_clear(&pool, "act", "job-1").await.unwrap());
        assert_eq!(attempts_get(&pool, "act", "job-1").await.unwrap(), 0);
        assert_eq!(attempts_get(&pool, "act", "job-2").await.unwrap(), 1);

        // Clearing it again is now a no-op.
        assert!(!attempts_clear(&pool, "act", "job-1").await.unwrap());
    }

    #[tokio::test]
    async fn action_purge_state_clears_control_but_keeps_history() {
        let pool = mem_pool().await;
        // Seed index + control state + a finished run (history).
        action_index_upsert(&pool, &index_row("act", "/tmp/act.yml"))
            .await
            .unwrap();
        action_pause_set(&pool, "act", Some("hold")).await.unwrap();
        attempts_increment(&pool, "act", "job-1").await.unwrap();
        daily_count_increment(&pool, "act").await.unwrap();
        let run = run_begin(&pool, "act", "cli").await.unwrap();
        run_finish(&pool, run, crate::exit::OK, 1).await.unwrap();

        let existed = action_purge_state(&pool, "act").await.unwrap();
        assert!(existed, "purge reports the index row existed");

        // Control state is gone.
        assert!(action_index_list(&pool).await.unwrap().is_empty());
        assert!(action_pause_status(&pool, "act").await.unwrap().is_none());
        assert_eq!(attempts_get(&pool, "act", "job-1").await.unwrap(), 0);
        assert_eq!(daily_count_get(&pool, "act").await.unwrap(), 0);

        // History is kept: the runs row survives.
        assert_eq!(runs_count(&pool, "act").await, 1);

        // Purging an unknown action reports it did not exist.
        assert!(!action_purge_state(&pool, "ghost").await.unwrap());
    }

    #[tokio::test]
    async fn action_has_active_run_tracks_in_flight() {
        let pool = mem_pool().await;
        assert!(!action_has_active_run(&pool, "act").await.unwrap());

        let run = run_begin(&pool, "act", "cli").await.unwrap();
        assert!(
            action_has_active_run(&pool, "act").await.unwrap(),
            "an unfinished run counts as in flight"
        );

        run_finish(&pool, run, crate::exit::OK, 0).await.unwrap();
        assert!(
            !action_has_active_run(&pool, "act").await.unwrap(),
            "a finished run is no longer in flight"
        );
    }

    /// `active_runs` lists every open run (id, action, start) and
    /// empties as each finishes, so the quiet indicator can both decide and list.
    #[tokio::test]
    async fn active_runs_lists_open_runs_only() {
        let pool = mem_pool().await;
        assert!(active_runs(&pool).await.unwrap().is_empty());

        let a = run_begin(&pool, "act-a", "cli").await.unwrap();
        let b = run_begin(&pool, "act-b", "scheduler").await.unwrap();
        let open = active_runs(&pool).await.unwrap();
        assert_eq!(open.len(), 2);
        assert_eq!(open[0].id, a);
        assert_eq!(open[0].action_name, "act-a");
        assert!(!open[0].started_at.is_empty());

        run_finish(&pool, a, crate::exit::OK, 0).await.unwrap();
        let open = active_runs(&pool).await.unwrap();
        assert_eq!(open.len(), 1);
        assert_eq!(open[0].id, b);

        run_finish(&pool, b, crate::exit::PAUSED, 0).await.unwrap();
        assert!(active_runs(&pool).await.unwrap().is_empty());
    }

    // With two OVERLAPPING open runs for one action,
    // `action_has_active_run` stays true until BOTH finish, and
    // `action_last_run_started` returns the most recently started of the two, so
    // the delete-conflict guard and the schedule bookkeeping both behave with
    // multiple concurrent runs.
    #[tokio::test]
    async fn multiple_open_runs_are_tracked_correctly() {
        let pool = mem_pool().await;
        let r1 = run_begin(&pool, "act", "scheduler").await.unwrap();
        let r2 = run_begin(&pool, "act", "trigger").await.unwrap();

        assert!(action_has_active_run(&pool, "act").await.unwrap());
        // The later run started at or after the earlier; the query returns the
        // newest by started_at (ties broken by row order, still an open run).
        let last = action_last_run_started(&pool, "act").await.unwrap();
        assert!(last.is_some(), "an active run reports a start time");

        // Finishing one of two open runs leaves the action still in flight.
        run_finish(&pool, r1, crate::exit::OK, 0).await.unwrap();
        assert!(
            action_has_active_run(&pool, "act").await.unwrap(),
            "still in flight while the second run is open"
        );

        run_finish(&pool, r2, crate::exit::OK, 0).await.unwrap();
        assert!(!action_has_active_run(&pool, "act").await.unwrap());
    }

    // `action_inflight_keys` returns the union of in-flight job keys
    // across every OPEN run of the action, and excludes keys from finished runs,
    // so the overlapping-run admission check dedups against exactly the work
    // another live run currently holds.
    #[tokio::test]
    async fn action_inflight_keys_unions_open_runs() {
        let pool = mem_pool().await;
        let r1 = run_begin(&pool, "act", "scheduler").await.unwrap();
        let r2 = run_begin(&pool, "act", "trigger").await.unwrap();
        run_inflight_add(&pool, r1, "ISSUE-1", "PROJ-A")
            .await
            .unwrap();
        run_inflight_add(&pool, r2, "ISSUE-2", "PROJ-B")
            .await
            .unwrap();
        // A different action's in-flight key must not leak in.
        let other = run_begin(&pool, "other", "scheduler").await.unwrap();
        run_inflight_add(&pool, other, "ISSUE-9", "PROJ-C")
            .await
            .unwrap();

        let mut keys = action_inflight_keys(&pool, "act").await.unwrap();
        keys.sort();
        assert_eq!(keys, vec!["ISSUE-1".to_string(), "ISSUE-2".to_string()]);

        // Finishing r1 drops its in-flight markers, so only r2's key remains.
        run_finish(&pool, r1, crate::exit::OK, 1).await.unwrap();
        let keys = action_inflight_keys(&pool, "act").await.unwrap();
        assert_eq!(keys, vec!["ISSUE-2".to_string()]);
    }

    // `action_inflight_concurrency_keys` returns the union of
    // in-flight CONCURRENCY keys across open runs of the action (distinct,
    // excluding other actions and finished runs), so the admission dedup drops a
    // gathered job whose project/repo is already in flight even if its issue id
    // is not.
    #[tokio::test]
    async fn action_inflight_concurrency_keys_unions_open_runs() {
        let pool = mem_pool().await;
        let r1 = run_begin(&pool, "act", "scheduler").await.unwrap();
        let r2 = run_begin(&pool, "act", "trigger").await.unwrap();
        // Two different issues sharing one concurrency key (same project).
        run_inflight_add(&pool, r1, "ALPHA-1", "ALPHA")
            .await
            .unwrap();
        run_inflight_add(&pool, r2, "BETA-3", "BETA").await.unwrap();
        // A different action's in-flight concurrency key must not leak in.
        let other = run_begin(&pool, "other", "scheduler").await.unwrap();
        run_inflight_add(&pool, other, "OTHER-9", "OTHER")
            .await
            .unwrap();

        let mut keys = action_inflight_concurrency_keys(&pool, "act")
            .await
            .unwrap();
        keys.sort();
        assert_eq!(keys, vec!["ALPHA".to_string(), "BETA".to_string()]);

        // Finishing r1 drops ALPHA; only BETA remains in flight.
        run_finish(&pool, r1, crate::exit::OK, 1).await.unwrap();
        let keys = action_inflight_concurrency_keys(&pool, "act")
            .await
            .unwrap();
        assert_eq!(keys, vec!["BETA".to_string()]);
    }

    // `all_inflight_concurrency_keys` unions across every action, unlike
    // `action_inflight_concurrency_keys` which is scoped to one, so the
    // Status page's cargo-cache Management part can tell a repo is in flight
    // no matter which action is running it.
    #[tokio::test]
    async fn all_inflight_concurrency_keys_unions_every_action() {
        let pool = mem_pool().await;
        let r1 = run_begin(&pool, "act-a", "scheduler").await.unwrap();
        let r2 = run_begin(&pool, "act-b", "scheduler").await.unwrap();
        run_inflight_add(&pool, r1, "ALPHA-1", "ALPHA\u{1f}owner/repo-a")
            .await
            .unwrap();
        run_inflight_add(&pool, r2, "BETA-3", "BETA\u{1f}owner/repo-b")
            .await
            .unwrap();

        let mut keys = all_inflight_concurrency_keys(&pool).await.unwrap();
        keys.sort();
        assert_eq!(
            keys,
            vec![
                "ALPHA\u{1f}owner/repo-a".to_string(),
                "BETA\u{1f}owner/repo-b".to_string()
            ]
        );

        // Finishing both runs drops their markers; nothing remains in flight.
        run_finish(&pool, r1, crate::exit::OK, 1).await.unwrap();
        run_finish(&pool, r2, crate::exit::OK, 1).await.unwrap();
        assert!(all_inflight_concurrency_keys(&pool)
            .await
            .unwrap()
            .is_empty());
    }

    /// The dashboard banner shows a poll-time access failure and
    /// stops showing it once a later poll for the same repo passes.
    #[tokio::test]
    async fn access_failures_surface_until_a_later_pass_supersedes_them() {
        let pool = mem_pool().await;
        let fail = InputEvent {
            level: "warn".into(),
            context: Some("CLAUDE".into()),
            message: format!(
                "{ACCESS_FAILURE_PREFIX} for `contoso/claude-run` on dev.a8n.run; issues skipped"
            ),
        };
        run_events_record(
            &pool,
            "youtrack",
            "2026-08-01T00:00:00Z",
            std::slice::from_ref(&fail),
        )
        .await
        .unwrap();
        run_events_record(&pool, "youtrack", "2026-08-01T00:00:05Z", &[fail])
            .await
            .unwrap();

        let open = access_failures_recent(&pool, "2026-07-31T00:00:00Z", Some(10))
            .await
            .unwrap();
        assert_eq!(open.len(), 1, "{open:?}");
        assert_eq!(open[0].action_name, "youtrack");
        assert_eq!(open[0].context.as_deref(), Some("CLAUDE"));
        assert_eq!(open[0].count, 2);
        assert!(access_failure_is_open(&pool, "youtrack", Some("CLAUDE"))
            .await
            .unwrap());

        // The recovery marker recorded on the next passing poll clears it.
        run_events_record(
            &pool,
            "youtrack",
            "2026-08-01T00:00:10Z",
            &[InputEvent {
                level: "info".into(),
                context: Some("CLAUDE".into()),
                message: format!(
                    "{ACCESS_RECOVERY_PREFIX} for `contoso/claude-run` on dev.a8n.run"
                ),
            }],
        )
        .await
        .unwrap();
        assert!(
            access_failures_recent(&pool, "2026-07-31T00:00:00Z", Some(10))
                .await
                .unwrap()
                .is_empty()
        );
        assert!(!access_failure_is_open(&pool, "youtrack", Some("CLAUDE"))
            .await
            .unwrap());

        // Outside the window it does not surface at all.
        assert!(
            access_failures_recent(&pool, "2026-09-01T00:00:00Z", Some(10))
                .await
                .unwrap()
                .is_empty()
        );
    }

    /// The Logs summary groups the window's `warn`/`error` events by
    /// context and by action, busiest first, and leaves `info` out of both.
    #[tokio::test]
    async fn run_event_summaries_group_diagnostics_and_skip_info() {
        let pool = mem_pool().await;
        let ev = |level: &str, context: Option<&str>, message: &str| InputEvent {
            level: level.into(),
            context: context.map(str::to_string),
            message: message.into(),
        };
        run_events_record(
            &pool,
            "youtrack",
            "2026-08-01T00:00:00Z",
            &[
                ev("warn", Some("CLAUDE"), "probe failed"),
                ev("error", Some("CLAUDE"), "clone failed"),
                ev("warn", Some("OTHER"), "probe failed"),
                // Neither counted nor grouped: `info` is a marker, not a signal.
                ev("info", Some("CLAUDE"), "preflight passed"),
                // A NULL context still accounts for its event.
                ev("warn", None, "no VCS integration"),
            ],
        )
        .await
        .unwrap();
        run_events_record(
            &pool,
            "other",
            "2026-08-01T00:00:05Z",
            &[ev("error", Some("OTHER"), "duplicate source")],
        )
        .await
        .unwrap();
        // Before the window: counted by neither read.
        run_events_record(
            &pool,
            "youtrack",
            "2000-01-01T00:00:00Z",
            &[ev("error", Some("CLAUDE"), "ancient failure")],
        )
        .await
        .unwrap();

        let since = "2026-07-31T00:00:00Z";
        assert_eq!(run_events_count_since(&pool, since).await.unwrap(), 5);

        let by_context = run_events_grouped_by_context(&pool, since, 10)
            .await
            .unwrap();
        assert_eq!(
            by_context,
            vec![
                RunEventCount {
                    value: "CLAUDE".into(),
                    count: 2
                },
                RunEventCount {
                    value: "OTHER".into(),
                    count: 2
                },
                RunEventCount {
                    value: String::new(),
                    count: 1
                },
            ]
        );

        let by_action = run_events_grouped_by_action(&pool, since, 10)
            .await
            .unwrap();
        assert_eq!(
            by_action,
            vec![
                RunEventCount {
                    value: "youtrack".into(),
                    count: 4
                },
                RunEventCount {
                    value: "other".into(),
                    count: 1
                },
            ]
        );

        // The action-detail count is per action and window-bounded by the serve
        // stamp, and counts every level (the region is "input errors / warnings",
        // but the page it links to lists them all).
        assert_eq!(
            run_events_count_for_action(&pool, "youtrack", Some("2026-07-31T00:00:00Z"))
                .await
                .unwrap(),
            5
        );
        assert_eq!(
            run_events_count_for_action(&pool, "youtrack", None)
                .await
                .unwrap(),
            6
        );
    }

    /// Re-arming the backoff (and re-commenting a changed blocker
    /// set) must not reset `blocked_since`, or a gate re-evaluated every 5m would
    /// read as 5m old forever and never surface. Clearing the row and blocking
    /// again does start a new block.
    #[tokio::test]
    async fn dependency_gate_upsert_preserves_the_first_blocked_stamp() {
        let pool = mem_pool().await;
        dependency_gate_upsert(
            &pool,
            "act",
            "AUD-31",
            now_epoch_ms() + 300_000,
            "AUD-32 (depends on)",
        )
        .await
        .unwrap();
        let first = dependency_gate_get(&pool, "act", "AUD-31")
            .await
            .unwrap()
            .unwrap();

        // Age the row, then re-arm with a CHANGED blocker set (a blocker cleared).
        sqlx::query(sqlx::AssertSqlSafe(
            crate::db::q(
                &pool,
                "UPDATE dependency_gate SET blocked_since = ? WHERE job_key = 'AUD-31'",
            )
            .into_owned(),
        ))
        .bind(first.blocked_since_ms - 7_200_000)
        .execute(&pool)
        .await
        .unwrap();
        dependency_gate_upsert(
            &pool,
            "act",
            "AUD-31",
            now_epoch_ms() + 300_000,
            "AUD-33 (depends on)",
        )
        .await
        .unwrap();
        let again = dependency_gate_get(&pool, "act", "AUD-31")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            again.blocked_since_ms,
            first.blocked_since_ms - 7_200_000,
            "the first-blocked stamp survives a re-arm"
        );
        assert_eq!(again.signature, "AUD-33 (depends on)");

        // A cleared gate starts the clock over on the next block.
        dependency_gate_clear(&pool, "act", "AUD-31").await.unwrap();
        dependency_gate_upsert(
            &pool,
            "act",
            "AUD-31",
            now_epoch_ms() + 300_000,
            "AUD-34 (depends on)",
        )
        .await
        .unwrap();
        let fresh = dependency_gate_get(&pool, "act", "AUD-31")
            .await
            .unwrap()
            .unwrap();
        assert!(
            fresh.blocked_since_ms > first.blocked_since_ms - 7_200_000,
            "a new block after a clear is a new block"
        );
    }

    /// The poll-time prune keeps the gate rows of issues the query
    /// still matches and drops the rest, so an issue that left the candidate set
    /// while blocked (resolved by hand, re-fielded) cannot sit in the stale-gate
    /// banner forever. Other actions' rows are untouched.
    #[tokio::test]
    async fn dependency_gate_retain_drops_rows_outside_the_candidate_set() {
        let pool = mem_pool().await;
        for (action, key) in [
            ("act", "AUD-31"),
            ("act", "TX-8"),
            ("act", "GONE-1"),
            ("other", "MX-16"),
        ] {
            dependency_gate_upsert(
                &pool,
                action,
                key,
                now_epoch_ms() + 300_000,
                "X-1 (depends on)",
            )
            .await
            .unwrap();
        }

        dependency_gate_retain(&pool, "act", &["AUD-31".to_string(), "TX-8".to_string()])
            .await
            .unwrap();
        assert!(dependency_gate_get(&pool, "act", "AUD-31")
            .await
            .unwrap()
            .is_some());
        assert!(dependency_gate_get(&pool, "act", "TX-8")
            .await
            .unwrap()
            .is_some());
        assert!(
            dependency_gate_get(&pool, "act", "GONE-1")
                .await
                .unwrap()
                .is_none(),
            "a key the query no longer matches is pruned"
        );
        assert!(
            dependency_gate_get(&pool, "other", "MX-16")
                .await
                .unwrap()
                .is_some(),
            "another action's rows are not touched"
        );

        // A query that matched nothing clears the action's rows.
        dependency_gate_retain(&pool, "act", &[]).await.unwrap();
        assert!(dependency_gate_get(&pool, "act", "AUD-31")
            .await
            .unwrap()
            .is_none());
        assert!(dependency_gate_get(&pool, "other", "MX-16")
            .await
            .unwrap()
            .is_some());
    }

    /// The dashboard/API read returns only gates held past the
    /// threshold, longest-held first, and reports how overdue each gate's own
    /// re-evaluation is. A gate whose blockers clear deletes its row, so the
    /// signal disappears without anyone acknowledging it.
    #[tokio::test]
    async fn dependency_gates_stale_reports_only_long_blocks_and_overdue_rechecks() {
        let pool = mem_pool().await;
        let now = now_epoch_ms();
        // Fresh block, still inside its backoff window: not stale.
        dependency_gate_upsert(&pool, "act", "MX-16", now + 300_000, "MX-1 (depends on)")
            .await
            .unwrap();
        // Blocked 2h with a re-check due 90m ago: stale AND overdue (the AUD-31
        // shape, where the promised re-evaluation stopped happening).
        dependency_gate_upsert(
            &pool,
            "act",
            "AUD-31",
            now - 5_400_000,
            "AUD-32 (depends on)",
        )
        .await
        .unwrap();
        // Blocked 26h but re-evaluated 1m ago: stale, re-check on schedule.
        dependency_gate_upsert(&pool, "other", "TX-8", now + 240_000, "TX-7 (depends on)")
            .await
            .unwrap();
        sqlx::query(sqlx::AssertSqlSafe(
            crate::db::q(
                &pool,
                "UPDATE dependency_gate SET blocked_since = ? WHERE job_key = ?",
            )
            .into_owned(),
        ))
        .bind(now - 7_200_000)
        .bind("AUD-31")
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(sqlx::AssertSqlSafe(
            crate::db::q(
                &pool,
                "UPDATE dependency_gate SET blocked_since = ? WHERE job_key = ?",
            )
            .into_owned(),
        ))
        .bind(now - 93_600_000)
        .bind("TX-8")
        .execute(&pool)
        .await
        .unwrap();

        let stale = dependency_gates_stale(&pool, now, STALE_GATE_AFTER_MS, 20)
            .await
            .unwrap();
        let keys: Vec<&str> = stale.iter().map(|g| g.job_key.as_str()).collect();
        assert_eq!(
            keys,
            vec!["TX-8", "AUD-31"],
            "only blocks past the threshold, longest-held first: {stale:?}"
        );
        assert_eq!(stale[0].action_name, "other");
        assert_eq!(stale[1].blocked_for_ms, 7_200_000);
        assert_eq!(
            stale[1].recheck_overdue_ms, 5_400_000,
            "AUD-31's re-check is 90m overdue"
        );
        assert!(
            stale[0].recheck_overdue_ms < 0,
            "TX-8 is long-blocked but its re-check is not due yet"
        );

        // The gate deletes the row when the blockers clear; the signal goes with it.
        dependency_gate_clear(&pool, "other", "TX-8").await.unwrap();
        dependency_gate_clear(&pool, "act", "AUD-31").await.unwrap();
        assert!(dependency_gates_stale(&pool, now, STALE_GATE_AFTER_MS, 20)
            .await
            .unwrap()
            .is_empty());
    }

    /// The parked-at-cap read compares each key against ITS action's
    /// cap, not one global number, so an action that lowers `max_attempts_per_key`
    /// parks earlier and an action that raises it releases the key again.
    #[tokio::test]
    async fn attempt_cap_hits_reports_each_key_against_its_own_action_cap() {
        let pool = mem_pool().await;
        let caps = |pairs: &[(&str, u32)]| -> std::collections::BTreeMap<String, u32> {
            pairs.iter().map(|(a, c)| (a.to_string(), *c)).collect()
        };
        // `audit` caps at 2, `youtrack` takes the default 3, `webhook-triage`
        // has no YAML at all and so is absent from the map.
        for (action, key, n) in [
            ("audit", "AUD-31", 2),
            ("youtrack", "PROJ-9", 3),
            ("youtrack", "PROJ-8", 2),
            ("webhook-triage", "deadbeef", 4),
        ] {
            for _ in 0..n {
                attempts_increment(&pool, action, key).await.unwrap();
            }
        }

        let hits = attempt_cap_hits(&pool, &caps(&[("audit", 2)]), 3, ATTEMPT_CAP_HITS_LIMIT)
            .await
            .unwrap();
        let keys: Vec<&str> = hits.iter().map(|h| h.job_key.as_str()).collect();
        assert_eq!(
            keys,
            vec!["deadbeef", "PROJ-9", "AUD-31"],
            "capped keys only, most attempts first: {hits:?}"
        );
        assert_eq!(hits[2].action_name, "audit");
        assert_eq!((hits[2].count, hits[2].cap), (2, 2), "the action's own cap");
        assert_eq!(
            (hits[0].count, hits[0].cap),
            (4, 3),
            "an action absent from the map is measured against the default cap"
        );
        assert!(!hits[0].last_at.is_empty(), "the last attempt is dated");
        assert!(
            !keys.contains(&"PROJ-8"),
            "one attempt left is not parked: {hits:?}"
        );

        // Raising the cap releases the key: the same counter is under the limit.
        let hits = attempt_cap_hits(
            &pool,
            &caps(&[("audit", 5), ("youtrack", 5)]),
            5,
            ATTEMPT_CAP_HITS_LIMIT,
        )
        .await
        .unwrap();
        assert!(hits.is_empty(), "nothing is at its cap any more: {hits:?}");

        // The limit bounds the banner, not the comparison.
        let hits = attempt_cap_hits(&pool, &caps(&[("audit", 2)]), 3, 1)
            .await
            .unwrap();
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].job_key, "deadbeef");
    }

    /// SPEC-3.13.1 through SPEC-3.13.5: attempts older than the age bound are left out, so old
    /// slow rows neither count toward the median nor toward the 3-attempt minimum.
    #[tokio::test]
    async fn expected_duration_ignores_attempts_older_than_the_age_bound() {
        let pool = crate::db::test_pool().await;
        let run_id = run_begin(&pool, "yt", "cli").await.unwrap();
        for (i, ms) in [600_000, 600_000, 600_000, 600_000, 5_000, 5_000]
            .into_iter()
            .enumerate()
        {
            job_outcome_insert(
                &pool,
                &JobOutcome {
                    run_id,
                    action_name: "yt",
                    job_key: &format!("K-{i}"),
                    attempt: 1,
                    ok: true,
                    claude_ran: true,
                    claude_ok: true,
                    claude_cost_usd: 0.0,
                    attempt_counted: true,
                    summary: None,
                    stream_log_path: None,
                    duration_ms: ms,
                    timed_out: false,
                    stage: "initial",
                    outcome: "success",
                },
            )
            .await
            .unwrap();
        }
        // Age the four slow rows past the bound.
        let old = (Utc::now() - chrono::Duration::days(EXPECTED_MAX_AGE_DAYS + 1))
            .to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        sqlx::query(sqlx::AssertSqlSafe(
            crate::db::q(
                &pool,
                "UPDATE job_outcomes SET ts = ? WHERE duration_ms = 600000",
            )
            .into_owned(),
        ))
        .bind(&old)
        .execute(&pool)
        .await
        .unwrap();

        // Two recent rows: under the minimum, even with four old ones.
        assert_eq!(
            expected_duration(&pool, "yt", "initial").await,
            ExpectedDuration::NoHistory
        );
        assert_eq!(
            recent_attempt_durations_ms(&pool, "yt", "initial")
                .await
                .unwrap(),
            vec![5_000, 5_000]
        );
    }

    /// SPEC-3.13.1 through SPEC-3.13.5: the expected duration is the median of the last
    /// 20 completed attempts of the action and stage, "no history" under 3.
    #[tokio::test]
    async fn expected_duration_is_the_median_of_the_last_twenty_attempts() {
        let pool = crate::db::test_pool().await;
        let run_id = run_begin(&pool, "yt", "cli").await.unwrap();
        let seed = |key: String, stage: &'static str, ms: i64| {
            let pool = pool.clone();
            async move {
                job_outcome_insert(
                    &pool,
                    &JobOutcome {
                        run_id,
                        action_name: "yt",
                        job_key: &key,
                        attempt: 1,
                        ok: true,
                        claude_ran: true,
                        claude_ok: true,
                        claude_cost_usd: 0.0,
                        attempt_counted: true,
                        summary: None,
                        stream_log_path: None,
                        duration_ms: ms,
                        timed_out: false,
                        stage,
                        outcome: "success",
                    },
                )
                .await
                .unwrap();
            }
        };
        let secs = |s: u64| ExpectedDuration::Median(std::time::Duration::from_secs(s));

        // Zero attempts.
        assert_eq!(
            expected_duration(&pool, "yt", "initial").await,
            ExpectedDuration::NoHistory
        );
        // Two attempts: still no history.
        seed("A-1".into(), "initial", 10_000).await;
        seed("A-2".into(), "initial", 30_000).await;
        assert_eq!(
            expected_duration(&pool, "yt", "initial").await,
            ExpectedDuration::NoHistory
        );
        // Three: the median.
        seed("A-3".into(), "initial", 20_000).await;
        assert_eq!(expected_duration(&pool, "yt", "initial").await, secs(20));
        // Another stage is its own history.
        assert_eq!(
            expected_duration(&pool, "yt", "retry-2").await,
            ExpectedDuration::NoHistory
        );
        // More than twenty: only the newest twenty count. 3 old slow rows are
        // pushed out by 20 newer 5s rows.
        for i in 0..20 {
            seed(format!("B-{i}"), "initial", 5_000).await;
        }
        assert_eq!(expected_duration(&pool, "yt", "initial").await, secs(5));
        assert_eq!(
            recent_attempt_durations_ms(&pool, "yt", "initial")
                .await
                .unwrap()
                .len(),
            EXPECTED_WINDOW
        );
    }

    #[test]
    fn median_of_an_even_count_averages_the_middle_pair() {
        assert_eq!(
            median_duration(&[1000, 2000, 3000, 5000]),
            ExpectedDuration::Median(std::time::Duration::from_millis(2500))
        );
        assert_eq!(median_duration(&[]), ExpectedDuration::NoHistory);
        assert_eq!(median_duration(&[1, 2]), ExpectedDuration::NoHistory);
    }
}
