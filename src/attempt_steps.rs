//! SPEC-3.14.1 through SPEC-3.14.9: step timing. An attempt is stored as a sequence of timed
//! `attempt_steps` rows (`migrations/{sqlite,postgres}/00{30,11}_attempt_steps.sql`)
//! instead of being summarized by one `job_outcomes.duration_ms`.
//!
//! [`StepRecorder`] times the runner-owned steps directly; [`derive_claude_steps`]
//! and [`classify_bash_command`] derive the `coding` / `check` steps
//! from a `claude` invocation's stream log after the attempt (SPEC-3.14.5).
//! Every gap the recorder never saw a step for is written back as its own
//! `kind = "other", label = "unaccounted"` row (SPEC-3.14.7), so
//! `SUM(ended_at - started_at)` over an attempt's rows always equals its wall
//! time; the remainder is never a separate, driftable column.

use chrono::{DateTime, SecondsFormat, Utc};
use tracing::error;

use crate::db::DbPool;
use crate::error::Result;

/// SPEC-3.14.3: the closed set of step kinds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StepKind {
    Clone,
    HookInstall,
    PostgresStart,
    PostgresHealthy,
    Coding,
    Check,
    Checkpoint,
    Push,
    PrCreate,
    Review,
    CiWait,
    ConflictResolution,
    Gate,
    Other,
}

impl StepKind {
    pub fn as_str(self) -> &'static str {
        match self {
            StepKind::Clone => "clone",
            StepKind::HookInstall => "hook_install",
            StepKind::PostgresStart => "postgres_start",
            StepKind::PostgresHealthy => "postgres_healthy",
            StepKind::Coding => "coding",
            StepKind::Check => "check",
            StepKind::Checkpoint => "checkpoint",
            StepKind::Push => "push",
            StepKind::PrCreate => "pr_create",
            StepKind::Review => "review",
            StepKind::CiWait => "ci_wait",
            StepKind::ConflictResolution => "conflict_resolution",
            StepKind::Gate => "gate",
            StepKind::Other => "other",
        }
    }
}

/// SPEC-3.14.10: the verdict a `review` step stores in `detail`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReviewVerdict {
    Pass,
    Fail,
    NoVerdict,
}

impl ReviewVerdict {
    pub fn as_str(self) -> &'static str {
        match self {
            ReviewVerdict::Pass => "pass",
            ReviewVerdict::Fail => "fail",
            ReviewVerdict::NoVerdict => "no_verdict",
        }
    }

    /// The verdict a stored `detail` value names, or `None` for any other text.
    pub fn parse(detail: &str) -> Option<Self> {
        match detail {
            "pass" => Some(ReviewVerdict::Pass),
            "fail" => Some(ReviewVerdict::Fail),
            "no_verdict" => Some(ReviewVerdict::NoVerdict),
            _ => None,
        }
    }
}

/// SPEC-3.14.2: the stage an attempt belongs to, from its 1-based attempt
/// number. `ci-remediation`, `conflict-resolution`, `review` and `final` are
/// set by their own paths, never derived from a count.
pub fn stage_for_attempt(attempt: u32) -> &'static str {
    match attempt {
        0 | 1 => "initial",
        2 => "retry-2",
        _ => "retry-3",
    }
}

/// SPEC-3.14.8: the closed set of attempt outcomes stored in
/// `job_outcomes.outcome`, each a row of the SPEC-3.12.1 through SPEC-3.12.10 table folded to what a
/// funnel needs. `Queued` is the only non-terminal value: the issue goes back
/// for another attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    /// A non-tracker job (scripted action, comment or triage run) succeeded.
    Success,
    /// The PR is open for review (SPEC-3.12.1 through SPEC-3.12.10 "Code Review").
    CodeReview,
    /// The `.claude-run-no-code-change` marker.
    NoCodeChange,
    /// Terminal, a person must act: the `Needs Review` rows (marker, timeout,
    /// review at the cap, delivery blocked).
    NeedsReview,
    /// Not terminal: re-queued for another attempt.
    Queued,
    /// Terminal hard failure.
    Failed,
}

impl Outcome {
    pub fn as_str(self) -> &'static str {
        match self {
            Outcome::Success => "success",
            Outcome::CodeReview => "code_review",
            Outcome::NoCodeChange => "no_code_change",
            Outcome::NeedsReview => "needs_review",
            Outcome::Queued => "queued",
            Outcome::Failed => "failed",
        }
    }

    /// The outcome whose [`Outcome::as_str`] is `s`, or `None` for any other
    /// string (a replicated summary row is validated with this).
    pub fn parse(s: &str) -> Option<Self> {
        [
            Outcome::Success,
            Outcome::CodeReview,
            Outcome::NoCodeChange,
            Outcome::NeedsReview,
            Outcome::Queued,
            Outcome::Failed,
        ]
        .into_iter()
        .find(|o| o.as_str() == s)
    }

    /// The outcome of a job that has no tracker state machine.
    pub fn from_ok(ok: bool) -> Self {
        if ok {
            Outcome::Success
        } else {
            Outcome::Failed
        }
    }
}

/// One derived step from [`derive_claude_steps`]. `detail` is `Some` when the
/// step carries a note for its `attempt_steps.detail` column, e.g.
/// [`SUBSTEPS_UNKNOWN`] on a check whose output printed no timed stage boundary.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClaudeStep {
    pub kind: StepKind,
    pub label: String,
    pub start: DateTime<Utc>,
    pub end: DateTime<Utc>,
    pub detail: Option<&'static str>,
}

/// SPEC-3.14.6: the `detail` of a check row whose recipe printed no
/// observable, timed stage boundary, so Reports lists its sub-steps as unknown.
pub const SUBSTEPS_UNKNOWN: &str = "sub-steps unknown";

/// SPEC-3.14.6: classify one output line as a recipe stage banner. The
/// shared recipes print `[<recipe>] <command>` before each stage (for example
/// `[pre-commit] cargo clippy --all-targets`); the stage is named by the
/// cargo subcommand. `Some(None)` is a banner that is not a timed stage (such
/// as `[pre-commit] check-tree-ownership`), which still ends the previous
/// stage. `None` is not a banner.
pub fn classify_banner(line: &str) -> Option<Option<&'static str>> {
    let rest = line.trim_start().strip_prefix('[')?;
    let (_, command) = rest.split_once(']')?;
    let command = command.trim().to_lowercase();
    let has = |needle: &str| command.contains(needle);
    let stage = if has("cargo fmt") {
        Some("fmt")
    } else if has("cargo clippy") {
        Some("clippy")
    } else if has("cargo test") || has("cargo nextest") {
        Some("test")
    } else if has("cargo build") || has("cargo check") {
        Some("build")
    } else {
        None
    };
    Some(stage)
}

/// One timed output line: its arrival time when the output carries one, and
/// its text.
pub type TimedLine = (Option<DateTime<Utc>>, String);

/// Split a tool result's text into [`TimedLine`]s. A line that starts with an
/// RFC 3339 timestamp token (the forge log format, or a `ts`-prefixed recipe)
/// is timed; any other line is untimed.
pub fn timed_lines(text: &str) -> Vec<TimedLine> {
    text.lines()
        .map(|l| {
            let t = l.trim_start();
            match t.split_once(' ') {
                Some((first, rest)) => match DateTime::parse_from_rfc3339(first) {
                    Ok(ts) => (Some(ts.with_timezone(&Utc)), rest.to_string()),
                    Err(_) => (None, l.to_string()),
                },
                None => (None, l.to_string()),
            }
        })
        .collect()
}

/// A timed recipe stage: the stage label and its span.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StageSpan {
    pub label: &'static str,
    pub start: DateTime<Utc>,
    pub end: DateTime<Utc>,
}

/// SPEC-3.14.6: the timed stage spans in `lines`. A stage runs from its
/// banner to the next banner (stage or not), or to `end` for the last one.
/// Only a banner with an arrival time is a boundary: an untimed banner proves
/// the stage exists but not how long it took, so it yields no span.
pub fn stage_spans(lines: &[TimedLine], end: DateTime<Utc>) -> Vec<StageSpan> {
    let banners: Vec<(DateTime<Utc>, Option<&'static str>)> = lines
        .iter()
        .filter_map(|(ts, line)| Some(((*ts)?, classify_banner(line)?)))
        .collect();
    let mut out = Vec::new();
    for (i, (start, stage)) in banners.iter().enumerate() {
        let Some(label) = stage else { continue };
        let stop = banners.get(i + 1).map(|b| b.0).unwrap_or(end).min(end);
        if stop > *start {
            out.push(StageSpan {
                label,
                start: *start,
                end: stop,
            });
        }
    }
    out
}

/// SPEC-3.14.6 and SPEC-3.14.7: tile the check span `[start, end]` with its stage
/// spans, filling every gap (the prologue, a non-stage banner, the tail) with a
/// row labelled `parent`, so the rows still sum to the check's own duration.
/// With no stage spans the result is the single `parent` row, which the caller
/// flags [`SUBSTEPS_UNKNOWN`].
pub fn tile_check(
    parent: &str,
    start: DateTime<Utc>,
    end: DateTime<Utc>,
    stages: &[StageSpan],
) -> Vec<(String, DateTime<Utc>, DateTime<Utc>)> {
    let mut rows = Vec::new();
    let mut cursor = start;
    for st in stages {
        let s = st.start.clamp(start, end);
        let e = st.end.clamp(start, end);
        if s > cursor {
            rows.push((parent.to_string(), cursor, s));
        }
        if e > s.max(cursor) {
            rows.push((st.label.to_string(), s.max(cursor), e));
            cursor = e;
        }
    }
    if end > cursor {
        rows.push((parent.to_string(), cursor, end));
    }
    rows
}

/// A verification-gate run's timing (SPEC-3.3.20 through SPEC-3.3.25, SPEC-3.14.1 through SPEC-3.14.9).
#[derive(Debug, Clone)]
pub struct GateTiming {
    pub command: String,
    pub start: DateTime<Utc>,
    pub end: DateTime<Utc>,
    pub ok: bool,
    pub stages: Vec<StageSpan>,
}

/// One finished runner-owned step, handed from the synchronous `finalize` to
/// the attempt's recorder the moment it ends (SPEC-3.14.4).
#[derive(Debug, Clone)]
pub struct StepSpan {
    pub kind: StepKind,
    pub label: String,
    pub start: DateTime<Utc>,
    pub end: DateTime<Utc>,
    pub ok: bool,
    pub detail: Option<&'static str>,
}

/// Where `finalize` reports each runner-owned step as it ends.
pub type StepSink<'a> = &'a dyn Fn(Vec<StepSpan>);

/// SPEC-3.14.4 and SPEC-3.14.6: the rows one gate run stores. The whole span is one
/// `gate` row when no stage boundary was timed (flagged [`SUBSTEPS_UNKNOWN`]),
/// else `check` rows per stage with `gate` rows for the gaps.
pub fn gate_spans(g: &GateTiming) -> Vec<StepSpan> {
    if g.stages.is_empty() {
        return vec![StepSpan {
            kind: StepKind::Gate,
            label: g.command.clone(),
            start: g.start,
            end: g.end,
            ok: g.ok,
            detail: Some(SUBSTEPS_UNKNOWN),
        }];
    }
    tile_check(&g.command, g.start, g.end, &g.stages)
        .into_iter()
        .map(|(label, start, end)| StepSpan {
            kind: if label == g.command {
                StepKind::Gate
            } else {
                StepKind::Check
            },
            label,
            start,
            end,
            ok: g.ok,
            detail: None,
        })
        .collect()
}

type SpanRegistry = std::sync::Mutex<std::collections::HashMap<String, Vec<StepSpan>>>;

fn span_registry() -> &'static SpanRegistry {
    static R: std::sync::OnceLock<SpanRegistry> = std::sync::OnceLock::new();
    R.get_or_init(Default::default)
}

/// The registry key for job `key`. In production that is the job key: one
/// process never runs two jobs for the same issue at once. Every stash is
/// drained by the same synchronous `finalize` call that made it, on the same
/// thread. Tests break the first assumption, since nearly every finalize test
/// uses the same job key and libtest runs them in parallel; one test could
/// drain another's spans. So in test builds the key also names the thread,
/// which libtest gives each test to itself.
fn registry_key(key: &str) -> String {
    #[cfg(test)]
    {
        format!("{key}@{:?}", std::thread::current().id())
    }
    #[cfg(not(test))]
    {
        key.to_string()
    }
}

/// Stash finished steps under the job key. Only the final-push conflict
/// resolver uses this: it runs inside a provider call with no `finalize` sink
/// or recorder in reach, so the caller of that call drains it with
/// [`drain_stashed_spans`] as soon as the call returns.
pub fn stash_step_spans(key: &str, spans: Vec<StepSpan>) {
    span_registry()
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .entry(registry_key(key))
        .or_default()
        .extend(spans);
}

/// Hand the steps stashed for `key` to `steps` and return the latest end among
/// them, so the caller can start its own step after them and no rows overlap.
/// `None` when nothing was stashed.
pub fn drain_stashed_spans(key: &str, steps: StepSink<'_>) -> Option<DateTime<Utc>> {
    let spans = span_registry()
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .remove(&registry_key(key))
        .unwrap_or_default();
    let latest = spans.iter().map(|s| s.end).max();
    if !spans.is_empty() {
        steps(spans);
    }
    latest
}

impl<'a> StepRecorder<'a> {
    /// Record a batch of finished steps (SPEC-3.14.4).
    pub async fn record_spans(&mut self, stage: &str, spans: &[StepSpan]) {
        for s in spans {
            self.record(stage, s.kind, &s.label, s.start, s.end, s.ok, s.detail)
                .await;
        }
    }

    /// Record one verification-gate run (SPEC-3.14.4 and SPEC-3.14.6).
    pub async fn record_gate(&mut self, stage: &str, g: &GateTiming) {
        self.record_spans(stage, &gate_spans(g)).await;
    }
}

/// SPEC-3.14.4: the env var through which the runner tells a `claude`
/// child (and so the `test-postgres` process it runs) where to append the
/// `postgres_start` / `postgres_healthy` spans only that process can time.
pub const STEP_SPANS_FILE_ENV: &str = "CLAUDE_RUN_STEP_SPANS_FILE";

/// The span file for the `claude` invocation whose stream log is `stream_log`.
pub fn spans_file_for(stream_log: &std::path::Path) -> std::path::PathBuf {
    let mut name = stream_log.as_os_str().to_owned();
    name.push(".steps.jsonl");
    name.into()
}

/// One step a child process timed itself and reported through the span file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileStep {
    pub kind: StepKind,
    pub start: DateTime<Utc>,
    pub end: DateTime<Utc>,
    pub ok: bool,
    pub detail: Option<String>,
}

/// Append one span line to `path`. Only the two Postgres kinds are valid.
pub fn append_file_step(path: &std::path::Path, step: &FileStep) -> std::io::Result<()> {
    use std::io::Write as _;
    if !matches!(
        step.kind,
        StepKind::PostgresStart | StepKind::PostgresHealthy
    ) {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            format!("{} is not a child-reported step kind", step.kind.as_str()),
        ));
    }
    let line = serde_json::json!({
        "kind": step.kind.as_str(),
        "start": fmt_ts(step.start),
        "end": fmt_ts(step.end),
        "ok": step.ok,
        "detail": step.detail,
    });
    let mut file = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)?;
    file.write_all(format!("{line}\n").as_bytes())
}

/// Read the span file for a stream log. A missing file is no spans (no
/// `test-postgres` ran); an unreadable or malformed one is an error naming the
/// line, never a silently short list (SPEC-3.14.9).
pub fn read_file_steps(path: &std::path::Path) -> std::io::Result<Vec<FileStep>> {
    let text = match std::fs::read_to_string(path) {
        Ok(t) => t,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(e) => return Err(e),
    };
    let bad = |n: usize, why: String| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("{} line {}: {why}", path.display(), n + 1),
        )
    };
    let mut out = Vec::new();
    for (n, line) in text.lines().enumerate() {
        let v: serde_json::Value = serde_json::from_str(line).map_err(|e| bad(n, e.to_string()))?;
        let field = |k: &str| v.get(k).and_then(|x| x.as_str());
        let kind = match field("kind") {
            Some("postgres_start") => StepKind::PostgresStart,
            Some("postgres_healthy") => StepKind::PostgresHealthy,
            other => return Err(bad(n, format!("unknown step kind {other:?}"))),
        };
        let ts = |k: &str| -> std::io::Result<DateTime<Utc>> {
            let raw = field(k).ok_or_else(|| bad(n, format!("missing {k}")))?;
            DateTime::parse_from_rfc3339(raw)
                .map(|t| t.with_timezone(&Utc))
                .map_err(|e| bad(n, format!("bad {k} {raw:?}: {e}")))
        };
        out.push(FileStep {
            kind,
            start: ts("start")?,
            end: ts("end")?,
            ok: v
                .get("ok")
                .and_then(|x| x.as_bool())
                .ok_or_else(|| bad(n, "missing ok".to_string()))?,
            detail: field("detail").map(str::to_string),
        });
    }
    Ok(out)
}

/// SPEC-3.14.7: trim `steps` so none overlaps another or a hole (parallel
/// `test-postgres` runs, a checkpoint push), keeping every instant counted
/// once. A step a hole splits keeps both pieces; a step it covers is dropped.
pub fn disjoint_file_steps(
    mut steps: Vec<FileStep>,
    holes: &[(DateTime<Utc>, DateTime<Utc>)],
) -> Vec<FileStep> {
    steps.sort_by_key(|s| s.start);
    let mut taken: Vec<(DateTime<Utc>, DateTime<Utc>)> = holes.to_vec();
    let mut out = Vec::new();
    for step in steps {
        let mut pieces = vec![(step.start, step.end)];
        for (hs, he) in &taken {
            pieces = pieces
                .into_iter()
                .flat_map(|(s, e)| {
                    if *he <= s || *hs >= e {
                        return vec![(s, e)];
                    }
                    let mut kept = Vec::new();
                    if *hs > s {
                        kept.push((s, *hs));
                    }
                    if *he < e {
                        kept.push((*he, e));
                    }
                    kept
                })
                .collect();
        }
        for (start, end) in pieces {
            taken.push((start, end));
            out.push(FileStep {
                start,
                end,
                ..step.clone()
            });
        }
    }
    out
}

fn fmt_ts(ts: DateTime<Utc>) -> String {
    ts.to_rfc3339_opts(SecondsFormat::Millis, true)
}

/// Records one attempt's steps as they happen, then fills the remainder.
/// SPEC-3.14.1 through SPEC-3.14.9.
pub struct StepRecorder<'a> {
    pool: &'a DbPool,
    run_id: i64,
    action_name: String,
    job_key: String,
    attempt: i64,
    seq: i64,
    spans: Vec<(DateTime<Utc>, DateTime<Utc>)>,
    /// Set once any step write fails. SPEC-3.14.9.
    incomplete: bool,
}

impl<'a> StepRecorder<'a> {
    pub fn new(
        pool: &'a DbPool,
        run_id: i64,
        action_name: &str,
        job_key: &str,
        attempt: u32,
    ) -> Self {
        Self {
            pool,
            run_id,
            action_name: action_name.to_string(),
            job_key: job_key.to_string(),
            attempt: attempt as i64,
            seq: 0,
            spans: Vec::new(),
            incomplete: false,
        }
    }

    /// Records one step. A write failure is logged at `error` with the issue
    /// key and the step, and marks the attempt "step data incomplete"
    /// (SPEC-3.14.9) rather than aborting the attempt.
    #[allow(clippy::too_many_arguments)]
    pub async fn record(
        &mut self,
        stage: &str,
        kind: StepKind,
        label: &str,
        started: DateTime<Utc>,
        ended: DateTime<Utc>,
        ok: bool,
        detail: Option<&str>,
    ) {
        if ended <= started {
            return;
        }
        self.seq += 1;
        self.spans.push((started, ended));
        if let Err(e) = insert_step(
            self.pool,
            self.run_id,
            &self.action_name,
            &self.job_key,
            self.attempt,
            self.seq,
            stage,
            kind.as_str(),
            label,
            &fmt_ts(started),
            &fmt_ts(ended),
            ok,
            detail,
        )
        .await
        {
            error!(
                action = %self.action_name,
                key = %self.job_key,
                attempt = self.attempt,
                step = kind.as_str(),
                error = %e,
                "writing attempt_steps row failed; attempt marked step data incomplete"
            );
            self.incomplete = true;
        }
    }

    /// Delete every row stored for this recorder's attempt number. Called when
    /// the attempt starts (rows left by an earlier attempt that never counted
    /// and so reuses this number) and when it ends uncounted, because step-end
    /// writes land before the attempt is known to count. A failure
    /// is logged at `error` with the key and marks the attempt incomplete.
    pub async fn clear_attempt(&mut self) {
        let res = sqlx::query(sqlx::AssertSqlSafe(
            crate::db::q(
                self.pool,
                "DELETE FROM attempt_steps WHERE action_name = ? AND job_key = ? AND attempt = ?",
            )
            .into_owned(),
        ))
        .bind(&self.action_name)
        .bind(&self.job_key)
        .bind(self.attempt)
        .execute(self.pool)
        .await;
        self.seq = 0;
        self.spans.clear();
        if let Err(e) = res {
            error!(
                action = %self.action_name,
                key = %self.job_key,
                attempt = self.attempt,
                error = %e,
                "clearing the attempt's stale attempt_steps rows failed; attempt marked step data incomplete"
            );
            self.incomplete = true;
        }
    }

    /// SPEC-3.14.7: fills every gap between recorded spans (and before
    /// the first / after the last) with its own `other`/`unaccounted` row, so
    /// the attempt's steps plus this remainder always equal its wall time.
    /// Call once, after the last `record`. Returns whether any step write
    /// failed (SPEC-3.14.9), so the caller can mark the attempt "step
    /// data incomplete".
    pub async fn finish(
        &mut self,
        stage: &str,
        attempt_start: DateTime<Utc>,
        attempt_end: DateTime<Utc>,
    ) -> bool {
        let mut spans = std::mem::take(&mut self.spans);
        spans.sort_by_key(|s| s.0);
        let mut cursor = attempt_start;
        let mut gaps = Vec::new();
        for (start, end) in &spans {
            let start = (*start).clamp(attempt_start, attempt_end);
            let end = (*end).clamp(attempt_start, attempt_end);
            if start > cursor {
                gaps.push((cursor, start));
            }
            if end > cursor {
                cursor = end;
            }
        }
        if attempt_end > cursor {
            gaps.push((cursor, attempt_end));
        }
        for (start, end) in gaps {
            self.record(
                stage,
                StepKind::Other,
                "unaccounted",
                start,
                end,
                true,
                None,
            )
            .await;
        }
        self.incomplete
    }
}

#[allow(clippy::too_many_arguments)]
async fn insert_step(
    pool: &DbPool,
    run_id: i64,
    action_name: &str,
    job_key: &str,
    attempt: i64,
    seq: i64,
    stage: &str,
    kind: &str,
    label: &str,
    started_at: &str,
    ended_at: &str,
    ok: bool,
    detail: Option<&str>,
) -> Result<()> {
    sqlx::query(sqlx::AssertSqlSafe(
        crate::db::q(
            pool,
            r#"
        INSERT INTO attempt_steps (
            run_id, action_name, job_key, attempt, seq, stage, kind, label,
            started_at, ended_at, ok, detail
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        "#,
        )
        .into_owned(),
    ))
    .bind(run_id)
    .bind(action_name)
    .bind(job_key)
    .bind(attempt)
    .bind(seq)
    .bind(stage)
    .bind(kind)
    .bind(label)
    .bind(started_at)
    .bind(ended_at)
    .bind(ok as i64)
    .bind(detail)
    .execute(pool)
    .await?;
    Ok(())
}

/// SPEC-3.14.7: remove `holes` (steps recorded while `claude` ran, such as
/// a checkpoint push) from derived steps so no instant is counted twice. A
/// step a hole splits keeps both pieces; a step a hole covers is dropped.
pub fn carve_steps(
    steps: Vec<ClaudeStep>,
    holes: &[(DateTime<Utc>, DateTime<Utc>)],
) -> Vec<ClaudeStep> {
    let mut out = Vec::new();
    for step in steps {
        let mut pieces = vec![(step.start, step.end)];
        for (hs, he) in holes {
            pieces = pieces
                .into_iter()
                .flat_map(|(s, e)| {
                    if *he <= s || *hs >= e {
                        return vec![(s, e)];
                    }
                    let mut kept = Vec::new();
                    if *hs > s {
                        kept.push((s, *hs));
                    }
                    if *he < e {
                        kept.push((*he, e));
                    }
                    kept
                })
                .collect();
        }
        for (start, end) in pieces {
            out.push(ClaudeStep {
                start,
                end,
                ..step.clone()
            });
        }
    }
    out
}

/// SPEC-3.14.5: classify a Bash tool call by its command text alone. A
/// command beginning with the action's own resolved check command (`None`
/// when no check command is configured) is `check`; anything else is
/// `other`, never silently `coding` (SPEC-3.14.5: "A command that matches no
/// rule is `other`"). No command is classified by recipe name or tool name,
/// so none is a `build`.
pub fn classify_bash_command(cmd: &str, check_command: Option<&str>) -> (StepKind, &'static str) {
    if let Some(check_command) = check_command {
        if !check_command.is_empty() && cmd.trim_start().starts_with(check_command) {
            return (StepKind::Check, "check");
        }
    }
    (StepKind::Other, "other")
}

/// SPEC-3.14.5: derive the `coding` / `check` / `other` steps
/// for one `claude.invoke` call from its stream log. The time between
/// recognized Bash tool calls is `coding`; a Bash call's own span runs from
/// the `ts` of the `tool_use` line to the `ts` of the next stream-log line
/// (the stamped arrival time of its result), clamped to
/// `[invoke_start, invoke_end]`. The returned steps cover the whole
/// `[invoke_start, invoke_end]` span with no gaps, so nothing here falls into
/// the recorder's `unaccounted` remainder. `check_command` is the action's
/// resolved check command text (SPEC-3.3.33), or `None` when it is disabled.
pub fn derive_claude_steps(
    stream_log: &std::path::Path,
    invoke_start: DateTime<Utc>,
    invoke_end: DateTime<Utc>,
    check_command: Option<&str>,
) -> std::io::Result<Vec<ClaudeStep>> {
    let raw = std::fs::read_to_string(stream_log)?;
    struct Event {
        ts: DateTime<Utc>,
        bash_cmd: Option<String>,
        result_text: Option<String>,
    }
    let mut events = Vec::new();
    for line in raw.lines() {
        let line = line.trim();
        if line.is_empty() {
            continue;
        }
        let Ok(v) = serde_json::from_str::<serde_json::Value>(line) else {
            continue;
        };
        let Some(ts_str) = v.get("ts").and_then(|t| t.as_str()) else {
            continue;
        };
        let Ok(ts) = DateTime::parse_from_rfc3339(ts_str) else {
            continue;
        };
        let ts = ts.with_timezone(&Utc);
        let mut bash_cmd = None;
        if v.get("type").and_then(|t| t.as_str()) == Some("assistant") {
            if let Some(blocks) = v
                .get("message")
                .and_then(|m| m.get("content"))
                .and_then(|c| c.as_array())
            {
                for b in blocks {
                    if b.get("type").and_then(|t| t.as_str()) == Some("tool_use")
                        && b.get("name").and_then(|n| n.as_str()) == Some("Bash")
                    {
                        if let Some(cmd) = b
                            .get("input")
                            .and_then(|i| i.get("command"))
                            .and_then(|c| c.as_str())
                        {
                            bash_cmd = Some(cmd.to_string());
                        }
                    }
                }
            }
        }
        let mut result_text = None;
        if v.get("type").and_then(|t| t.as_str()) == Some("user") {
            if let Some(blocks) = v
                .get("message")
                .and_then(|m| m.get("content"))
                .and_then(|c| c.as_array())
            {
                let mut text = String::new();
                for b in blocks {
                    if b.get("type").and_then(|t| t.as_str()) != Some("tool_result") {
                        continue;
                    }
                    match b.get("content") {
                        Some(serde_json::Value::String(s)) => {
                            text.push_str(s);
                            text.push('\n');
                        }
                        Some(serde_json::Value::Array(parts)) => {
                            for p in parts {
                                if let Some(t) = p.get("text").and_then(|t| t.as_str()) {
                                    text.push_str(t);
                                    text.push('\n');
                                }
                            }
                        }
                        _ => {}
                    }
                }
                if !text.is_empty() {
                    result_text = Some(text);
                }
            }
        }
        events.push(Event {
            ts,
            bash_cmd,
            result_text,
        });
    }

    let mut steps: Vec<ClaudeStep> = Vec::new();
    let mut cursor = invoke_start;
    for i in 0..events.len() {
        let Some(cmd) = events[i].bash_cmd.as_ref() else {
            continue;
        };
        let start = events[i].ts.clamp(invoke_start, invoke_end);
        if start > cursor {
            steps.push(ClaudeStep {
                kind: StepKind::Coding,
                label: "coding".to_string(),
                start: cursor,
                end: start,
                detail: None,
            });
        }
        let end = events
            .get(i + 1)
            .map(|n| n.ts)
            .unwrap_or(invoke_end)
            .clamp(start, invoke_end);
        let (kind, label) = classify_bash_command(cmd, check_command);
        if end > start {
            if kind == StepKind::Check {
                // SPEC-3.14.6: the result arrives on the next line; its
                // text names the check command's stages and, when timed, their spans.
                let lines = events
                    .get(i + 1)
                    .and_then(|n| n.result_text.as_deref())
                    .map(timed_lines)
                    .unwrap_or_default();
                let spans = stage_spans(&lines, end);
                let unknown = spans.is_empty();
                for (row_label, s, e) in tile_check(label, start, end, &spans) {
                    steps.push(ClaudeStep {
                        kind,
                        label: row_label,
                        start: s,
                        end: e,
                        detail: unknown.then_some(SUBSTEPS_UNKNOWN),
                    });
                }
            } else {
                steps.push(ClaudeStep {
                    kind,
                    label: label.to_string(),
                    start,
                    end,
                    detail: None,
                });
            }
        }
        cursor = end;
    }
    if invoke_end > cursor {
        steps.push(ClaudeStep {
            kind: StepKind::Coding,
            label: "coding".to_string(),
            start: cursor,
            end: invoke_end,
            detail: None,
        });
    }
    Ok(steps)
}

#[cfg(test)]
mod tests {
    /// A checkpoint span inside a derived step splits it, so no
    /// instant is counted by both rows.
    #[test]
    fn carve_steps_removes_hole_spans_from_derived_steps() {
        let at = |s: i64| {
            DateTime::parse_from_rfc3339("2026-01-01T00:00:00Z")
                .unwrap()
                .with_timezone(&Utc)
                + chrono::Duration::seconds(s)
        };
        let step = |kind, start, end| ClaudeStep {
            kind,
            label: "x".to_string(),
            start: at(start),
            end: at(end),
            detail: None,
        };
        let out = carve_steps(
            vec![
                step(StepKind::Coding, 0, 100),
                step(StepKind::Check, 100, 120),
            ],
            &[(at(40), at(50)), (at(100), at(120))],
        );
        let spans: Vec<_> = out.iter().map(|s| (s.kind, s.start, s.end)).collect();
        assert_eq!(
            spans,
            vec![
                (StepKind::Coding, at(0), at(40)),
                (StepKind::Coding, at(50), at(100)),
            ]
        );
    }

    use super::*;

    #[test]
    fn classifies_a_command_beginning_with_the_check_command_as_check() {
        assert_eq!(
            classify_bash_command("./ci/check.sh --all", Some("./ci/check.sh")),
            (StepKind::Check, "check")
        );
        assert_eq!(
            classify_bash_command("./ci/check.sh", Some("./ci/check.sh")),
            (StepKind::Check, "check")
        );
    }

    #[test]
    fn unmatched_or_unconfigured_commands_are_other_never_coding_or_build() {
        assert_eq!(
            classify_bash_command("git checkout main", Some("./ci/check.sh")),
            (StepKind::Other, "other")
        );
        assert_eq!(
            classify_bash_command("cargo build --release", Some("./ci/check.sh")),
            (StepKind::Other, "other")
        );
        assert_eq!(
            classify_bash_command("./ci/check.sh --all", None),
            (StepKind::Other, "other")
        );
    }

    /// A recorded-shaped stream log: an init event, two assistant turns each
    /// with a Bash `tool_use` (one running the configured check command, one
    /// an unmatched `ls`), a user tool_result after each, then a terminal
    /// result, each line stamped with an increasing `ts` the way
    /// `crate::claude::stamp_line` stamps every real line. Exercises the
    /// classifier end to end against a log shaped like a real recording
    /// rather than one line in isolation.
    #[test]
    fn derives_steps_from_a_recorded_shaped_log() {
        let dir = tempfile::tempdir().unwrap();
        let log = dir.path().join("stream.jsonl");
        let base = DateTime::parse_from_rfc3339("2026-01-01T00:00:00Z")
            .unwrap()
            .with_timezone(&Utc);
        let line = |offset_secs: i64, json: &str| -> String {
            let ts = base + chrono::Duration::seconds(offset_secs);
            let mut v: serde_json::Value = serde_json::from_str(json).unwrap();
            v.as_object_mut()
                .unwrap()
                .insert("ts".to_string(), serde_json::Value::String(fmt_ts(ts)));
            serde_json::to_string(&v).unwrap()
        };
        let lines = [
            line(0, r#"{"type":"system","subtype":"init"}"#),
            line(
                5,
                r#"{"type":"assistant","message":{"content":[{"type":"tool_use","name":"Bash","input":{"command":"./ci/check.sh"}}]}}"#,
            ),
            line(65, r#"{"type":"user","message":{"content":[]}}"#),
            line(
                70,
                r#"{"type":"assistant","message":{"content":[{"type":"tool_use","name":"Bash","input":{"command":"ls -la"}}]}}"#,
            ),
            line(71, r#"{"type":"user","message":{"content":[]}}"#),
            line(
                80,
                r#"{"type":"result","subtype":"success","is_error":false,"result":"done"}"#,
            ),
        ];
        std::fs::write(&log, lines.join("\n") + "\n").unwrap();

        let invoke_start = base;
        let invoke_end = base + chrono::Duration::seconds(90);
        let steps =
            derive_claude_steps(&log, invoke_start, invoke_end, Some("./ci/check.sh")).unwrap();

        // coding(0..5), check(5..65), coding(65..70), other(70..71), coding(71..90)
        assert_eq!(steps.len(), 5, "{steps:?}");
        assert_eq!(steps[0].kind, StepKind::Coding);
        assert_eq!(
            steps[1],
            ClaudeStep {
                kind: StepKind::Check,
                label: "check".to_string(),
                start: base + chrono::Duration::seconds(5),
                end: base + chrono::Duration::seconds(65),
                detail: Some(SUBSTEPS_UNKNOWN),
            }
        );
        assert_eq!(steps[2].kind, StepKind::Coding);
        assert_eq!(steps[3].kind, StepKind::Other);
        assert_eq!(steps[4].kind, StepKind::Coding);

        let total: chrono::Duration = steps.iter().map(|s| s.end - s.start).sum();
        assert_eq!(
            total,
            invoke_end - invoke_start,
            "steps cover the whole invocation span with no gaps"
        );
    }

    /// SPEC-3.14.7: an attempt's recorded steps plus the filled
    /// remainder always equal its wall time, on whichever backend
    /// `CLAUDE_RUN_TEST_DATABASE_URL` selects (SQLite when unset, Postgres
    /// when set; CI runs this module's tests both ways).
    #[tokio::test]
    async fn steps_plus_remainder_equal_wall_time() {
        let pool = crate::db::test_pool().await;
        sqlx::query(sqlx::AssertSqlSafe(crate::db::q(
            &pool,
            "INSERT INTO runs (action_name, started_at) VALUES ('test-action', '2026-01-01T00:00:00Z')",
        ).into_owned()))
        .execute(&pool)
        .await
        .unwrap();
        let run_id: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(
            crate::db::q(
                &pool,
                "SELECT id FROM runs WHERE action_name = 'test-action'",
            )
            .into_owned(),
        ))
        .fetch_one(&pool)
        .await
        .unwrap();

        let attempt_start = DateTime::parse_from_rfc3339("2026-01-01T00:00:00Z")
            .unwrap()
            .with_timezone(&Utc);
        let attempt_end = attempt_start + chrono::Duration::seconds(100);

        let mut recorder = StepRecorder::new(&pool, run_id, "test-action", "TEST-1", 1);
        recorder
            .record(
                "initial",
                StepKind::Clone,
                "clone",
                attempt_start,
                attempt_start + chrono::Duration::seconds(10),
                true,
                None,
            )
            .await;
        recorder
            .record(
                "initial",
                StepKind::Check,
                "pre-push",
                attempt_start + chrono::Duration::seconds(40),
                attempt_start + chrono::Duration::seconds(60),
                true,
                None,
            )
            .await;
        let incomplete = recorder.finish("initial", attempt_start, attempt_end).await;
        assert!(!incomplete);

        let rows: Vec<(String, String)> = sqlx::query_as(sqlx::AssertSqlSafe(crate::db::q(
            &pool,
            "SELECT started_at, ended_at FROM attempt_steps WHERE run_id = ? AND job_key = ? AND attempt = ?",
        ).into_owned()))
        .bind(run_id)
        .bind("TEST-1")
        .bind(1_i64)
        .fetch_all(&pool)
        .await
        .unwrap();
        assert!(
            rows.len() >= 3,
            "clone + check + at least one unaccounted gap: {rows:?}"
        );

        let total: chrono::Duration = rows
            .iter()
            .map(|(s, e)| {
                let s = DateTime::parse_from_rfc3339(s).unwrap().with_timezone(&Utc);
                let e = DateTime::parse_from_rfc3339(e).unwrap().with_timezone(&Utc);
                e - s
            })
            .sum();
        assert_eq!(total, attempt_end - attempt_start, "rows: {rows:?}");
    }

    fn at(secs: i64) -> DateTime<Utc> {
        DateTime::parse_from_rfc3339("2026-01-01T00:00:00Z")
            .unwrap()
            .with_timezone(&Utc)
            + chrono::Duration::seconds(secs)
    }

    #[test]
    fn banners_name_the_recipe_stage() {
        assert_eq!(
            classify_banner("[pre-commit] cargo fmt --check"),
            Some(Some("fmt"))
        );
        assert_eq!(
            classify_banner("[pre-commit] cargo clippy --all-targets -- -D warnings"),
            Some(Some("clippy"))
        );
        assert_eq!(
            classify_banner("[pre-commit] cargo build --all-targets"),
            Some(Some("build"))
        );
        assert_eq!(
            classify_banner("[pre-commit] cargo test --lib"),
            Some(Some("test"))
        );
        // A banner that is not a timed stage still ends the previous one.
        assert_eq!(
            classify_banner("[pre-commit] check-tree-ownership"),
            Some(None)
        );
        assert_eq!(classify_banner("Compiling foo v0.1.0"), None);
    }

    /// A recorded-shaped gate output: each line stamped on arrival.
    #[test]
    fn stage_rows_tile_a_timed_check_with_no_gap() {
        let lines = timed_lines(
            "2026-01-01T00:00:02Z [pre-push] cargo fmt --check\n\
             2026-01-01T00:00:12Z [pre-push] cargo clippy --all-targets\n\
             2026-01-01T00:01:12Z [pre-push] cargo test\n\
             2026-01-01T00:03:12Z [pre-push] check-tree-ownership\n\
             2026-01-01T00:03:15Z all checks passed\n",
        );
        let spans = stage_spans(&lines, at(200));
        let labels: Vec<_> = spans.iter().map(|s| s.label).collect();
        assert_eq!(labels, ["fmt", "clippy", "test"]);
        let rows = tile_check("pre-push", at(0), at(200), &spans);
        assert_eq!(
            rows,
            vec![
                ("pre-push".to_string(), at(0), at(2)),
                ("fmt".to_string(), at(2), at(12)),
                ("clippy".to_string(), at(12), at(72)),
                ("test".to_string(), at(72), at(192)),
                ("pre-push".to_string(), at(192), at(200)),
            ]
        );
        let total: chrono::Duration = rows.iter().map(|r| r.2 - r.1).sum();
        assert_eq!(
            total,
            at(200) - at(0),
            "sub-steps sum to the check's duration"
        );
    }

    #[test]
    fn untimed_banners_yield_no_stage_rows() {
        let lines = timed_lines("[pre-push] cargo fmt --check\n[pre-push] cargo test\n");
        assert!(stage_spans(&lines, at(100)).is_empty());
        assert_eq!(
            tile_check("pre-push", at(0), at(100), &[]),
            vec![("pre-push".to_string(), at(0), at(100))],
            "no boundary: one row, never zero-length sub-steps"
        );
    }

    /// An agent-run check whose tool result carries timed stage banners.
    #[test]
    fn agent_check_log_yields_stage_rows_and_a_no_boundary_check_stays_one_flagged_row() {
        let dir = tempfile::tempdir().unwrap();
        let log = dir.path().join("stream.jsonl");
        let line = |offset: i64, json: serde_json::Value| -> String {
            let mut v = json;
            v.as_object_mut().unwrap().insert(
                "ts".to_string(),
                serde_json::Value::String(fmt_ts(at(offset))),
            );
            serde_json::to_string(&v).unwrap()
        };
        let bash = |cmd: &str| {
            serde_json::json!({"type":"assistant","message":{"content":[
                {"type":"tool_use","name":"Bash","input":{"command":cmd}}]}})
        };
        let result = |text: &str| {
            serde_json::json!({"type":"user","message":{"content":[
                {"type":"tool_result","content":text}]}})
        };
        let lines = [
            line(0, serde_json::json!({"type":"system","subtype":"init"})),
            line(10, bash("./ci/check.sh")),
            line(
                100,
                result(
                    "2026-01-01T00:00:10Z [pre-push] cargo fmt --check\n\
                     2026-01-01T00:00:20Z [pre-push] cargo test\n",
                ),
            ),
            line(110, bash("./ci/check.sh")),
            line(150, result("everything passed")),
        ];
        std::fs::write(&log, lines.join("\n") + "\n").unwrap();
        let steps = derive_claude_steps(&log, at(0), at(160), Some("./ci/check.sh")).unwrap();
        let checks: Vec<_> = steps
            .iter()
            .filter(|s| s.kind == StepKind::Check)
            .map(|s| (s.label.as_str(), (s.end - s.start).num_seconds(), s.detail))
            .collect();
        assert_eq!(
            checks,
            vec![
                ("fmt", 10, None),
                ("test", 80, None),
                ("check", 40, Some(SUBSTEPS_UNKNOWN)),
            ]
        );
    }

    /// SPEC-3.14.4: `push`, `pr_create` and `gate` spans are
    /// stored as they end, so the SPEC-3.15.1 through SPEC-3.15.8 list built for the next comment
    /// of the same attempt already includes them.
    #[tokio::test]
    async fn push_pr_create_and_gate_spans_are_stored_for_the_next_comments_list() {
        let pool = crate::db::test_pool().await;
        let run_id = crate::state::run_begin(&pool, "youtrack", "cli")
            .await
            .unwrap();
        let mut recorder = StepRecorder::new(&pool, run_id, "youtrack", "T-1", 1);
        let span = |kind, label: &str, start, end| StepSpan {
            kind,
            label: label.to_string(),
            start: at(start),
            end: at(end),
            ok: true,
            detail: None,
        };
        recorder
            .record_spans(
                "initial",
                &[
                    span(StepKind::Push, "push", 0, 5),
                    span(StepKind::PrCreate, "pr_create", 5, 8),
                ],
            )
            .await;
        recorder
            .record_gate(
                "initial",
                &GateTiming {
                    command: "pre-push".to_string(),
                    start: at(8),
                    end: at(20),
                    ok: true,
                    stages: vec![],
                },
            )
            .await;
        let kinds: Vec<String> = sqlx::query_scalar(sqlx::AssertSqlSafe(
            crate::db::q(
                &pool,
                "SELECT kind FROM attempt_steps WHERE run_id = ? ORDER BY seq",
            )
            .into_owned(),
        ))
        .bind(run_id)
        .fetch_all(&pool)
        .await
        .unwrap();
        assert_eq!(kinds, ["push", "pr_create", "gate"]);
        let ctx = crate::progress_list::context_for(&pool, Some("youtrack"), "T-1").await;
        let labels: Vec<&str> = ctx.done.iter().map(|m| m.label.as_str()).collect();
        assert!(labels.contains(&"Initial commit"), "{labels:?}");
        assert!(labels.contains(&"PR ready"), "{labels:?}");
    }

    #[tokio::test]
    async fn gate_with_stage_spans_records_check_rows_and_without_records_one_flagged_gate_row() {
        let pool = crate::db::test_pool().await;
        let run_id = crate::state::run_begin(&pool, "youtrack", "cli")
            .await
            .unwrap();
        let mut recorder = StepRecorder::new(&pool, run_id, "youtrack", "T-1", 1);
        recorder
            .record_gate(
                "initial",
                &GateTiming {
                    command: "pre-push".to_string(),
                    start: at(0),
                    end: at(100),
                    ok: true,
                    stages: vec![StageSpan {
                        label: "test",
                        start: at(20),
                        end: at(90),
                    }],
                },
            )
            .await;
        recorder
            .record_gate(
                "initial",
                &GateTiming {
                    command: "check".to_string(),
                    start: at(100),
                    end: at(130),
                    ok: true,
                    stages: vec![],
                },
            )
            .await;
        let rows: Vec<(String, String, Option<String>)> = sqlx::query_as(sqlx::AssertSqlSafe(
            crate::db::q(
                &pool,
                "SELECT kind, label, detail FROM attempt_steps WHERE run_id = ? ORDER BY seq",
            )
            .into_owned(),
        ))
        .bind(run_id)
        .fetch_all(&pool)
        .await
        .unwrap();
        assert_eq!(
            rows,
            vec![
                ("gate".into(), "pre-push".into(), None),
                ("check".into(), "test".into(), None),
                ("gate".into(), "pre-push".into(), None),
                ("gate".into(), "check".into(), Some(SUBSTEPS_UNKNOWN.into())),
            ]
        );
    }

    /// SPEC-3.14.4: a `conflict_resolution` span stashed by the
    /// resolver and the gate span after it reach the sink in order, and the
    /// latest end is returned so the caller's next step starts after them.
    /// Spans another test stashed under the same job key, on its own
    /// thread, are never drained by this one (see [`registry_key`]): the
    /// cross-test leak that made finalize tests sharing `MX-16` flaky.
    #[test]
    fn spans_stashed_on_another_thread_are_not_drained_here() {
        let span = StepSpan {
            kind: StepKind::Gate,
            label: "gate".to_string(),
            start: at(0),
            end: at(1),
            ok: true,
            detail: None,
        };
        let other = span.clone();
        std::thread::spawn(move || stash_step_spans("T-SHARED", vec![other]))
            .join()
            .unwrap();
        let drained = std::cell::RefCell::new(Vec::new());
        assert_eq!(
            drain_stashed_spans("T-SHARED", &|s| drained.borrow_mut().extend(s)),
            None
        );
        assert!(drained.borrow().is_empty());
        stash_step_spans("T-SHARED", vec![span]);
        assert!(drain_stashed_spans("T-SHARED", &|s| drained.borrow_mut().extend(s)).is_some());
        assert_eq!(drained.borrow().len(), 1);
    }

    #[test]
    fn stashed_conflict_resolution_and_gate_spans_drain_in_order() {
        let span = |kind, label: &str, start, end| StepSpan {
            kind,
            label: label.to_string(),
            start: at(start),
            end: at(end),
            ok: true,
            detail: None,
        };
        stash_step_spans(
            "T-DRAIN",
            vec![span(
                StepKind::ConflictResolution,
                "conflict_resolution",
                0,
                30,
            )],
        );
        stash_step_spans(
            "T-DRAIN",
            gate_spans(&GateTiming {
                command: "pre-push".to_string(),
                start: at(30),
                end: at(45),
                ok: true,
                stages: vec![],
            }),
        );
        let seen = std::cell::RefCell::new(Vec::new());
        let sink =
            |spans: Vec<StepSpan>| seen.borrow_mut().extend(spans.into_iter().map(|s| s.kind));
        assert_eq!(drain_stashed_spans("T-DRAIN", &sink), Some(at(45)));
        assert_eq!(
            *seen.borrow(),
            vec![StepKind::ConflictResolution, StepKind::Gate]
        );
        assert_eq!(drain_stashed_spans("T-DRAIN", &sink), None);
    }

    /// SPEC-3.14.4: the span file round-trips, a missing file
    /// is no spans, and a malformed line is an error, not a short list.
    #[test]
    fn step_span_file_round_trips_and_rejects_malformed_lines() {
        let dir = tempfile::tempdir().unwrap();
        let path = spans_file_for(&dir.path().join("k-attempt-1.jsonl"));
        assert!(read_file_steps(&path).unwrap().is_empty());
        let start = FileStep {
            kind: StepKind::PostgresStart,
            start: at(0),
            end: at(4),
            ok: true,
            detail: None,
        };
        let healthy = FileStep {
            kind: StepKind::PostgresHealthy,
            start: at(4),
            end: at(9),
            ok: false,
            detail: Some("not reachable".to_string()),
        };
        append_file_step(&path, &start).unwrap();
        append_file_step(&path, &healthy).unwrap();
        assert_eq!(read_file_steps(&path).unwrap(), vec![start, healthy]);
        let coding = FileStep {
            kind: StepKind::Coding,
            start: at(0),
            end: at(1),
            ok: true,
            detail: None,
        };
        assert!(append_file_step(&path, &coding).is_err());
        std::fs::write(&path, "not json\n").unwrap();
        let err = read_file_steps(&path).unwrap_err();
        assert!(err.to_string().contains("line 1"), "{err}");
    }

    /// SPEC-3.14.7: overlapping child-reported steps and a hole never
    /// count an instant twice.
    #[test]
    fn overlapping_file_steps_are_trimmed_to_disjoint_spans() {
        let step = |s, e| FileStep {
            kind: StepKind::PostgresHealthy,
            start: at(s),
            end: at(e),
            ok: true,
            detail: None,
        };
        let out = disjoint_file_steps(vec![step(0, 10), step(5, 15)], &[(at(8), at(9))]);
        let spans: Vec<_> = out.iter().map(|s| (s.start, s.end)).collect();
        assert_eq!(
            spans,
            vec![(at(0), at(8)), (at(9), at(10)), (at(10), at(15))]
        );
    }
}
