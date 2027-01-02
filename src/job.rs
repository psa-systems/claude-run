//! Per-job pipeline. Mirrors `row-process` from `scripts/claude-run.nu`:
//!
//! ```text
//! filter -> dir-ensure workdir
//!         -> pre[]
//!         -> prompt -> claude  (if pre ok and prompt non-empty)
//!         -> post[]
//!         -> outcome record
//!         -> cleanup workdir
//! ```
//!
//! Key contracts preserved from the nu version:
//! - Post runs on every code path that reached the workdir, including pre /
//!   prompt failure. `$claude_result` is synthesized on those paths.
//! - Transient claude errors (rate limit) skip post AND skip attempt counting
//!   so the job retries cleanly on the next firing.
//! - Per-key attempt count is suppressed when post writes the
//!   `$workdir/.claude-run-skip-attempt` marker (blocker / parked jobs).
//! - Daily Claude-invocation count + cost ledger advance only when claude
//!   actually ran (real budget was spent).
//!
//! SPEC-3.2.11: "a scripted job's per-job pipeline is: `filter` -> workdir
//! creation -> `pre` steps -> `prompt` -> `claude` -> `post` steps -> outcome
//! record -> guarded workdir cleanup."

use std::path::Path;
use std::time::{Duration, Instant};

use crate::db::DbPool;
use serde_json::Value;
use tracing::{info, warn};

use crate::action::LoadedAction;
use crate::cancel::CancellationToken;
use crate::claude::{ClaudeInvoker, ClaudeResult};
use crate::config::Paths;
use crate::error::{Error, Result};
use crate::snippet::{snippet_dir_for, Bindings, SnippetRunner, StepLimit};
use crate::state;
use crate::workdir;

#[derive(Debug, Clone)]
pub struct RunnerDefaults {
    pub max_attempts_per_key: u32,
    pub max_runs_per_day: u32,
    pub claude_timeout_seconds: u32,
    pub daily_budget_usd: f64,
    /// Fraction of the per-run budget at which a run warns once.
    pub budget_warn_fraction: f64,
    /// Issues one run may create when the action sets no override.
    pub max_issues_per_run: u32,
    /// Timeout for the post-success review session, `youtrack`
    /// kind only, when the action sets no override.
    pub review_timeout_seconds: u32,
}

impl Default for RunnerDefaults {
    fn default() -> Self {
        Self {
            max_attempts_per_key: 3,
            max_runs_per_day: 20,
            claude_timeout_seconds: 600,
            daily_budget_usd: 5.00,
            budget_warn_fraction: crate::usage::DEFAULT_WARN_FRACTION,
            max_issues_per_run: crate::provider::DEFAULT_MAX_ISSUES_PER_RUN,
            review_timeout_seconds: 1800,
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub struct EffectiveLimits {
    pub max_attempts_per_key: u32,
    pub max_runs_per_day: u32,
    pub claude_timeout: Duration,
    pub daily_budget_usd: f64,
    /// This run's spend ceiling, resolved BEFORE the run starts.
    /// `EffectiveLimits` is `Copy` and is moved into each per-job task by value,
    /// so no job can raise the ceiling it runs under.
    ///
    /// SPEC-3.2.3: "the ceiling is resolved once, before the run starts, and
    /// is immutable for the run's lifetime."
    pub run_budget_usd: f64,
    pub budget_warn_fraction: f64,
    /// This run's issue-creation ceiling, enforced at the provider boundary by
    /// [`crate::provider::AuditedTracker`].
    pub max_issues_per_run: u32,
    /// Timeout for the post-success review session.
    pub review_timeout: Duration,
}

impl EffectiveLimits {
    /// The frozen ceiling this run bills against.
    pub fn run_budget(&self) -> crate::usage::RunBudget {
        crate::usage::RunBudget::new(self.run_budget_usd, self.budget_warn_fraction)
    }
}

/// SPEC-3.2.3: "an action with no per-run ceiling gets its own daily budget
/// as one, so a single run can never spend more than the day allows."
pub fn effective_limits(defaults: &RunnerDefaults, action: &LoadedAction) -> EffectiveLimits {
    let l = &action.action.limits;
    let daily_budget_usd = l.daily_budget_usd.unwrap_or(defaults.daily_budget_usd);
    EffectiveLimits {
        max_attempts_per_key: l
            .max_attempts_per_key
            .unwrap_or(defaults.max_attempts_per_key),
        max_runs_per_day: l.max_runs_per_day.unwrap_or(defaults.max_runs_per_day),
        claude_timeout: Duration::from_secs(
            l.claude_timeout_seconds
                .unwrap_or(defaults.claude_timeout_seconds) as u64,
        ),
        daily_budget_usd,
        // An action that sets no per-run ceiling gets its own daily budget as
        // one, so a single run can never spend more than the day allows and
        // no shipped action changes behavior.
        run_budget_usd: l.run_budget_usd.unwrap_or(daily_budget_usd),
        budget_warn_fraction: l
            .budget_warn_fraction
            .unwrap_or(defaults.budget_warn_fraction),
        max_issues_per_run: l.max_issues_per_run.unwrap_or(defaults.max_issues_per_run),
        review_timeout: Duration::from_secs(
            l.review_timeout_seconds
                .unwrap_or(defaults.review_timeout_seconds) as u64,
        ),
    }
}

/// The effective `max_attempts_per_key` per indexed action, for the
/// operator surfaces that report which keys are parked at their cap. The index
/// does not cache this limit, so each action's YAML is re-read; an action whose
/// YAML already failed to parse is left out and reads as the default, since its
/// parse error is surfaced on its own (the index row's `parse_error`).
///
/// Actions with no YAML at all (the synthetic webhook listeners) are absent by
/// construction; they mint against `defaults`, which is what the caller passes
/// as the fallback.
///
/// SPEC-3.2.11: surfaces the `max_attempts_per_key` cap used to decide when a
/// job's key is "parked at its cap".
pub fn attempt_caps(
    rows: &[state::ActionIndexRow],
    defaults: &RunnerDefaults,
) -> std::collections::BTreeMap<String, u32> {
    let mut out = std::collections::BTreeMap::new();
    for row in rows.iter().filter(|r| r.parse_error.is_none()) {
        match crate::action::load_from_path(Path::new(&row.file_path)) {
            Ok(loaded) => {
                out.insert(
                    row.name.clone(),
                    effective_limits(defaults, &loaded).max_attempts_per_key,
                );
            }
            // Read/parse failed for a row the index says parses: the file moved
            // or changed under us. The default cap is the honest fallback, and
            // the next scan re-indexes the row with its own `parse_error`.
            Err(e) => warn!(
                action = %row.name, path = %row.file_path, error = %e,
                "cannot read action YAML for its attempt cap; assuming the default"
            ),
        }
    }
    out
}

/// SPEC-3.2.11: carries the job pipeline's shared, run-scoped state: the
/// cancel/pause gates and the spend ledger a job's attempt-counting decisions
/// (and SPEC-3.2.3's budget billing) read from.
pub struct JobContext<'a> {
    pub action: &'a LoadedAction,
    pub limits: EffectiveLimits,
    pub paths: &'a Paths,
    pub snippet: &'a SnippetRunner,
    pub claude: &'a ClaudeInvoker,
    pub pool: &'a DbPool,
    pub run_id: i64,
    /// Tripped when an operator cancels this run. The claude invocation
    /// watches it to terminate the child; this pipeline watches it to
    /// synthesize a cancelled `$claude_result` (so `post` still runs) and to
    /// skip attempt counting.
    pub cancel: CancellationToken,
    /// The run-scoped global-pause gate. Checked at the same pre-claude point
    /// as `cancel`, so a pause taken after this job started still stops it
    /// before it spends a `claude --print` call. The job's attempt is not
    /// counted, exactly as on the cancel path.
    pub pause: crate::pause::RunPause,
    /// The run's shared spend ledger. The invocation below is capped at what
    /// the run has left, and its usage is billed here.
    pub spend: crate::usage::RunSpend,
}

/// Compute the job key for a job. If `dedup_key` is set on the action, look
/// it up; otherwise use a positional fallback.
///
/// SPEC-3.2.11: "a job's key is its `dedup_key` field value, or a positional
/// fallback when unset or absent."
pub fn job_key(action: &LoadedAction, job: &Value, idx: usize) -> String {
    let Some(field) = action.action.dedup_key.as_deref() else {
        return format!("job-{idx}");
    };
    match job.get(field) {
        Some(Value::String(s)) => s.clone(),
        Some(other) => other.to_string().trim_matches('"').to_string(),
        None => format!("job-{idx}"),
    }
}

/// Resolve a job's concurrency key from the action's
/// `concurrency.key` fields. Same key serializes; distinct keys run in parallel.
/// Field values are joined with a unit-separator so distinct tuples never
/// collide. When none of the configured fields are present on the job (e.g. a
/// scripted job whose JSON lacks `project`/`repo`/`workflow`), it falls back to
/// the job's own key so each such job is treated as independent rather than all
/// sharing one empty key.
///
/// SPEC-3.2.11: "two jobs sharing a concurrency key never overlap, computed by
/// joining the configured key fields with a unit separator, falling back to
/// the job's own key when none of those fields are present on it."
pub fn concurrency_key(action: &LoadedAction, job: &Value, idx: usize) -> String {
    let mut parts: Vec<String> = Vec::new();
    for field in &action.action.concurrency.key {
        match job.get(field) {
            Some(Value::String(s)) if !s.is_empty() => parts.push(s.clone()),
            Some(Value::Null) | None => {}
            Some(other) => {
                let s = other.to_string();
                let s = s.trim_matches('"');
                if !s.is_empty() {
                    parts.push(s.to_string());
                }
            }
        }
    }
    if parts.is_empty() {
        job_key(action, job, idx)
    } else {
        parts.join("\u{1f}")
    }
}

/// SPEC-3.1.1 through SPEC-3.1.12: runs the `input.command` gather step ("`scripted` runs
/// `input.command` (emits a JSON array) -> `filter` -> ...") and enforces the
/// JSON-array shape the specification requires of its stdout.
pub async fn gather_jobs(
    action: &LoadedAction,
    ctx_snippet: &SnippetRunner,
    paths: &Paths,
) -> Result<Vec<Value>> {
    let snippet_dir = paths
        .state_dir
        .join("snippets")
        .join(&action.action.name)
        .join("_input");
    // Scripted-only path: `run_action_inner` dispatches native kinds away
    // before gathering, so a scripted action always has `input` here.
    let input = action
        .action
        .input
        .as_ref()
        .ok_or_else(|| Error::SnippetFailed {
            phase: "input.command".into(),
            exit_code: crate::exit::CONFIG_ERROR,
            stderr: "scripted action missing input.command".into(),
        })?;
    // SPEC-3.2.13: the gather runs before the run exists, so only its limit
    // ends it.
    let outcome = ctx_snippet.run(
        input.command.code(),
        &Bindings::new(),
        &snippet_dir,
        "input",
        input.command.shell(),
        StepLimit::of(&action.action),
    )?;
    if !outcome.ok {
        return Err(Error::SnippetFailed {
            phase: "input.command".into(),
            exit_code: outcome.exit_code,
            stderr: outcome.stderr,
        });
    }
    // An input says what it skipped or held back on stderr.
    let said = outcome.stderr.trim();
    if !said.is_empty() {
        info!(action = %action.action.name, stderr = %said, "input.command stderr");
    }
    let parsed: Value = serde_json::from_str(&outcome.stdout)
        .map_err(|e| Error::InputNotJsonArray(format!("{e}: stdout={}", outcome.stdout)))?;
    match parsed {
        Value::Array(arr) => Ok(arr),
        other => Err(Error::InputNotJsonArray(format!(
            "expected JSON array, got {}",
            other
        ))),
    }
}

/// Process a single job. Returns the per-job outcome record that the runner
/// will both write to the per-action JSONL and insert into `job_outcomes`.
///
/// SPEC-3.2.11: runs the filter -> workdir -> pre -> prompt -> claude -> post
/// -> outcome -> cleanup pipeline, including the synthesized `$claude_result`
/// on every early-exit path and the three paths that skip attempt counting.
pub async fn process_job(ctx: &JobContext<'_>, job: &Value, idx: usize) -> Result<ProcessedJob> {
    // Measure the full per-job pipeline elapsed (filter / pre / prompt /
    // claude / post) so the web UI can show a per-job duration. Started
    // before the attempt-cap check; only the `Done` path carries it into the
    // outcome record, so capped / filtered jobs (no outcome) never read it.
    let started = Instant::now();
    // SPEC-3.14.5: wall-clock start for this attempt, so the
    // scripted-action `coding`/`check` steps derived below (and the
    // `unaccounted` remainder around them) can be anchored the same way the
    // `youtrack` native action anchors its own attempt.
    let started_wall = chrono::Utc::now();
    let action = &ctx.action.action;
    let key = job_key(ctx.action, job, idx);
    let attempts = state::attempts_get(ctx.pool, &action.name, &key).await?;

    // `warn`, not `info`: the job is parked for good (no outcome row,
    // no run event, the source still lists it), so every poll skips it again.
    if attempts >= ctx.limits.max_attempts_per_key && action.dedup_key.is_some() {
        warn!(
            action = %action.name, key = %key, attempts,
            cap = ctx.limits.max_attempts_per_key,
            "skipping job, attempt cap reached"
        );
        return Ok(ProcessedJob::CapHit { key });
    }

    info!(action = %action.name, key = %key, attempt = attempts + 1, "processing job");

    let wb_base = workdir::resolve_workdir_base(action.workdir_base.as_deref(), ctx.paths);
    let workdir_path = workdir::job_workdir(&wb_base, &action.name, &key);
    let snippet_dir = snippet_dir_for(&ctx.paths.state_dir, &action.name, &key);

    let mut bindings = Bindings::new();
    bindings.insert("job", job.clone());
    bindings.insert("workdir", Value::String(workdir_path.display().to_string()));

    // SPEC-3.2.13: every step but `post` is also ended by a cancel.
    let step_limit = StepLimit::of(action).with_cancel(&ctx.cancel);

    // ---- filter ----
    if let Some(filter) = action.filter.as_ref() {
        let r = ctx.snippet.run(
            filter.code(),
            &bindings,
            &snippet_dir,
            "filter",
            filter.shell(),
            step_limit,
        )?;
        // SPEC-3.2.13: a filter the runner ended is a failure naming the
        // step, not a quiet "filtered out".
        if r.stopped.is_some() {
            return Err(Error::SnippetFailed {
                phase: "filter".into(),
                exit_code: r.exit_code,
                stderr: r.stderr,
            });
        }
        if !r.ok {
            info!(action = %action.name, key = %key, stderr = %r.stderr, "job filtered out");
            return Ok(ProcessedJob::Filtered { key });
        }
    }

    std::fs::create_dir_all(&workdir_path)?;

    // ---- pre steps ----
    let mut pre_failed: Option<(usize, i32, String)> = None;
    for (i, step) in action.pre.iter().enumerate() {
        let r = ctx.snippet.run(
            step.code(),
            &bindings,
            &snippet_dir,
            &format!("pre-{i}"),
            step.shell(),
            step_limit,
        )?;
        if !r.ok {
            warn!(action = %action.name, key = %key, step = i, exit_code = r.exit_code, stderr = %r.stderr, "pre step failed (post still runs)");
            pre_failed = Some((i, r.exit_code, r.stderr));
            break;
        }
    }

    // ---- prompt + claude (skipped on pre failure; synthesize claude_result) ----
    // Set when the global-pause gate stopped this job before claude started,
    // so its attempt is not counted (the job is re-gathered on the first run
    // after Resume).
    let mut paused_before_claude = false;
    // SPEC-3.14.5: the claude invocation's own stream log path plus the
    // wall-clock span it ran in, set only on the one branch below that
    // actually calls `ctx.claude.invoke`, so `derive_claude_steps` below has
    // something to classify.
    let mut claude_span: Option<(
        std::path::PathBuf,
        chrono::DateTime<chrono::Utc>,
        chrono::DateTime<chrono::Utc>,
    )> = None;
    let (claude_result, claude_ran) = if let Some((step_idx, exit_code, stderr)) = pre_failed {
        (
            ClaudeResult::synthesized(format!("pre step {step_idx} exited {exit_code}"), stderr),
            false,
        )
    } else {
        // Scripted-only path: native kinds never reach `process_job`, so a
        // scripted action always has `prompt` here.
        let prompt_script = action.prompt.as_ref().ok_or_else(|| Error::SnippetFailed {
            phase: "prompt".into(),
            exit_code: crate::exit::CONFIG_ERROR,
            stderr: "scripted action missing prompt".into(),
        })?;
        let prompt_r = ctx.snippet.run(
            prompt_script.code(),
            &bindings,
            &snippet_dir,
            "prompt",
            prompt_script.shell(),
            step_limit,
        )?;
        if !prompt_r.ok {
            warn!(action = %action.name, key = %key, exit_code = prompt_r.exit_code, "prompt snippet failed (post still runs)");
            (
                ClaudeResult::synthesized(
                    format!("prompt snippet exited {}", prompt_r.exit_code),
                    prompt_r.stderr,
                ),
                false,
            )
        } else {
            let prompt = prompt_r.stdout.trim().to_string();
            if prompt.is_empty() {
                warn!(action = %action.name, key = %key, "prompt snippet produced empty output (post still runs)");
                (
                    ClaudeResult::synthesized(
                        "empty prompt".to_string(),
                        "prompt snippet produced empty output",
                    ),
                    false,
                )
            } else if ctx.cancel.is_cancelled() {
                // Run was cancelled before this job reached claude; don't spend
                // an API call. Synthesize a cancelled result so post still runs.
                warn!(action = %action.name, key = %key, "run cancelled before claude started (post still runs)");
                (
                    ClaudeResult::synthesized(
                        "run cancelled by operator",
                        "cancelled before claude started",
                    ),
                    false,
                )
            } else if ctx.pause.stop().await {
                // Globally paused after this job started but before it
                // reached claude. Don't spend an API call; synthesize a
                // result so post still runs, and leave the attempt uncounted so
                // the job is retried after Resume.
                // The same checkpoint also stops a run when the Claude login
                // needs renewing (`RunPause` checks both), so the synthesized
                // reason names whichever actually tripped it.
                paused_before_claude = true;
                let (reason, summary) = if ctx.pause.login_tripped() {
                    (
                        "run stopped: Claude login required",
                        "Claude login required before claude started",
                    )
                } else {
                    (
                        "run stopped by global pause",
                        "globally paused before claude started",
                    )
                };
                warn!(action = %action.name, key = %key, "{summary} (post still runs)");
                (ClaudeResult::synthesized(reason, summary), false)
            } else {
                let stream_log = ClaudeInvoker::stream_log_path(
                    &ctx.paths.logs_dir(),
                    &action.name,
                    &key,
                    attempts + 1,
                );
                info!(action = %action.name, key = %key, stream_log = %stream_log.display(), "invoking claude");
                let invoke_start = chrono::Utc::now();
                let r = ctx.claude.invoke(
                    &prompt,
                    &action.claude,
                    ctx.limits.claude_timeout,
                    &workdir_path,
                    &stream_log,
                    &ctx.cancel,
                    // Cap the child at what the run has left, so one session
                    // cannot overshoot the ceiling between checks.
                    // SPEC-3.2.3: "the run's remaining budget is passed to the
                    // invocation as its ceiling."
                    Some(ctx.spend.remaining_usd()),
                    // Scripted actions are not a native-handler repo workdir
                    // clone (SPEC-3.10.1 through SPEC-3.10.11 scopes the shared cache to those); a
                    // scripted action's own `pre`/`post` snippets set
                    // `CARGO_TARGET_DIR` themselves if they need it.
                    None,
                )?;
                claude_span = Some((stream_log.clone(), invoke_start, chrono::Utc::now()));
                // Bill the run before any branch discards `r`, so a cancelled
                // invocation still reports what it spent.
                // SPEC-3.2.3: "billing happens before any branch discards the
                // result."
                ctx.spend.record(&r);
                // Persist this invocation's plan usage before any branch
                // discards `r`, mirroring the billing call above.
                crate::usage::record_invocation(
                    ctx.pool,
                    &action.name,
                    Some(&key),
                    Some(ctx.run_id),
                    &stream_log,
                    &r,
                )
                .await;
                if ctx.cancel.is_cancelled() {
                    // The token tripped mid-run; `invoke` already terminated the
                    // claude child. Synthesize a cancelled result so post runs
                    // with a uniform shape and no real cost is charged.
                    warn!(action = %action.name, key = %key, "run cancelled mid-claude (post still runs)");
                    (
                        ClaudeResult::synthesized(
                            "run cancelled by operator",
                            "claude run cancelled before completion",
                        ),
                        false,
                    )
                } else {
                    if !r.transient {
                        if r.ok {
                            info!(action = %action.name, key = %key, cost = r.cost, "claude completed");
                        } else {
                            warn!(action = %action.name, key = %key, error = %r.error, "claude run failed (post still runs)");
                        }
                    }
                    (r, true)
                }
            }
        }
    };

    // Transient claude error: no post, no attempt counted, no daily count++.
    // SPEC-3.2.11: a transient `claude` result is one of the three paths whose
    // attempt is not counted and whose daily ledger does not advance.
    if claude_result.transient {
        info!(action = %action.name, key = %key, error = %claude_result.error, "transient claude error, not counting attempt");
        workdir::cleanup_or_preserve(&workdir_path, &action.name, &key);
        return Ok(ProcessedJob::Transient { key });
    }

    if claude_ran {
        state::daily_cost_add(ctx.pool, &action.name, claude_result.cost).await?;
    }

    // ---- post steps ----
    let mut post_bindings = bindings.clone();
    post_bindings.insert("claude_result", serde_json::to_value(&claude_result)?);

    let mut post_failed = false;
    for (i, step) in action.post.iter().enumerate() {
        let r = ctx.snippet.run(
            step.code(),
            &post_bindings,
            &snippet_dir,
            &format!("post-{i}"),
            step.shell(),
            // SPEC-3.2.13: the `post` a cancel causes to run is bounded only by
            // its own limit, never ended by that cancel.
            StepLimit::of(action),
        )?;
        if !r.ok {
            warn!(action = %action.name, key = %key, step = i, exit_code = r.exit_code, stderr = %r.stderr, "post step failed");
            post_failed = true;
            break;
        }
        // A post step's stdout says what became of the job.
        let said = r.stdout.trim();
        if !said.is_empty() {
            info!(action = %action.name, key = %key, step = i, output = %said, "post step output");
        }
    }

    // ---- skip-attempt marker (parked / blocker outcomes) ----
    // A cancelled run also skips attempt counting: an operator cancel is not a
    // genuine attempt, so the job retries cleanly on the next firing.
    // A job the global pause stopped is not an attempt either.
    // SPEC-3.2.11: "a `post` script can additionally suppress attempt
    // counting itself by writing `$workdir/.claude-run-skip-attempt`."
    let skip_marker = workdir_path.join(".claude-run-skip-attempt");
    let cancelled = ctx.cancel.is_cancelled();
    let skip_attempt = skip_marker.exists() || cancelled || paused_before_claude;
    if skip_attempt {
        info!(action = %action.name, key = %key, cancelled, paused = paused_before_claude, "not counting attempt");
    }

    let ok = claude_result.ok && !post_failed;
    let stream_log_path = if claude_ran {
        Some(
            ClaudeInvoker::stream_log_path(&ctx.paths.logs_dir(), &action.name, &key, attempts + 1)
                .display()
                .to_string(),
        )
    } else {
        None
    };

    // ---- state updates ----
    if !skip_attempt {
        state::attempts_increment(ctx.pool, &action.name, &key).await?;
    }
    if claude_ran {
        state::daily_count_increment(ctx.pool, &action.name).await?;
    }

    workdir::cleanup_or_preserve(&workdir_path, &action.name, &key);

    let mut summary = claude_result.summary;

    // SPEC-3.14.5: derive this attempt's `coding`/`check` steps
    // from the stream log the same way the `youtrack` native action does, so
    // a scripted action's attempts carry step data too rather than falling
    // permanently into `/reports`' "no step data" bucket. Only for an
    // attempt that counts.
    if !skip_attempt {
        let stage = match attempts + 1 {
            1 => "initial",
            2 => "retry-2",
            _ => "retry-3",
        };
        let mut recorder = crate::attempt_steps::StepRecorder::new(
            ctx.pool,
            ctx.run_id,
            &action.name,
            &key,
            attempts + 1,
        );
        if let Some((log_path, invoke_start, invoke_end)) = claude_span.as_ref() {
            // SPEC-3.3.33: a scripted action has no `check_command_env`
            // concept, so none of its Bash calls are classified `check`.
            match crate::attempt_steps::derive_claude_steps(
                log_path,
                *invoke_start,
                *invoke_end,
                None,
            ) {
                Ok(steps) => {
                    for step in steps {
                        recorder
                            .record(
                                stage,
                                step.kind,
                                &step.label,
                                step.start,
                                step.end,
                                true,
                                step.detail,
                            )
                            .await;
                    }
                }
                Err(e) => {
                    warn!(
                        action = %action.name, key = %key, error = %e,
                        "deriving claude steps from the stream log failed; coding/check steps for this attempt fall into unaccounted"
                    );
                }
            }
        }
        let incomplete = recorder
            .finish(stage, started_wall, chrono::Utc::now())
            .await;
        if incomplete {
            summary.push_str(" (step data incomplete)");
        }
    }

    Ok(ProcessedJob::Done {
        key,
        attempt: attempts + 1,
        ok,
        claude_ran,
        claude_ok: claude_result.ok,
        claude_cost: claude_result.cost,
        attempt_counted: !skip_attempt,
        summary,
        stream_log_path,
        duration_ms: started.elapsed().as_millis() as i64,
        timed_out: claude_result.timed_out,
        stage: crate::attempt_steps::stage_for_attempt(attempts + 1),
        outcome: crate::attempt_steps::Outcome::from_ok(ok),
    })
}

/// Outcome of `process_job`, kept simple enough to fold into both the JSONL
/// `output.file` and the `job_outcomes` DB table.
#[derive(Debug)]
pub enum ProcessedJob {
    /// Filter snippet rejected the job before any state-mutating work.
    Filtered { key: String },
    /// Attempt cap reached for this job; job was skipped without invocation.
    CapHit { key: String },
    /// The per-PR fix-push ceiling was reached, so the job was flagged Needs
    /// Review (PR comment + label, source issue updated) instead of being
    /// auto-fixed again.
    NeedsReview { key: String },
    /// Transient claude error - job will be retried next firing.
    Transient { key: String },
    /// The pre-clone dependency gate found an unmet dependency, so the
    /// issue was left Queued and never cloned or handed to claude. Consumes no
    /// attempt (like `Filtered` / `CapHit`, no `attempts_increment` runs on this
    /// path). `blockers` lists the unmet dependencies (`ID (verb)`), for logging.
    Blocked { key: String, blockers: Vec<String> },
    /// The repo already has `max_ci_in_flight_per_repo` runner PRs
    /// with CI pending, so the issue was left Queued and never cloned or handed
    /// to claude. Consumes no attempt. `pending` is the count that was found.
    Deferred { key: String, pending: u32 },
    /// SPEC-3.17.16 and SPEC-3.17.17: a reachable peer owns the issue (a live run) or holds the pickup
    /// claim, so the issue was left as it is and never cloned or handed to claude. Consumes no attempt.
    /// `peer` names the owner for logging.
    PeerDeferred { key: String, peer: String },
    /// Job reached at least pre steps; outcome record is meaningful.
    Done {
        key: String,
        attempt: u32,
        ok: bool,
        claude_ran: bool,
        claude_ok: bool,
        claude_cost: f64,
        attempt_counted: bool,
        summary: String,
        stream_log_path: Option<String>,
        /// Full per-job pipeline elapsed in milliseconds.
        duration_ms: i64,
        /// Claude hit the wall-clock limit (exit 124). Carried into the
        /// persisted outcome so a timeout renders distinctly from a failure.
        timed_out: bool,
        /// SPEC-3.14.2: the attempt's stage.
        stage: &'static str,
        /// SPEC-3.14.8: the attempt's [`crate::attempt_steps::Outcome`].
        outcome: crate::attempt_steps::Outcome,
    },
}

impl ProcessedJob {
    pub fn counted_in_daily(&self) -> bool {
        matches!(
            self,
            ProcessedJob::Done {
                claude_ran: true,
                ..
            }
        )
    }
}

/// Append a job-outcome record to the action's per-action JSONL log (the
/// `output.file` field on the action). Best-effort; logs but does not fail.
///
/// SPEC-3.1.1 through SPEC-3.1.12: "Optional `output.file` (relative to the state dir) appends one
/// JSON record per job outcome, the same shape the DB's `job_outcomes` table
/// stores; unset writes nothing."
///
/// This file is append-only and lives for the life of the install,
/// so the daemon bounds it by SIZE (`config.stream_log_gc.output_file_max_bytes`,
/// applied by [`crate::gc::sweep_oversized_logs`]). It is never deleted by age
/// the way a stream log is: an operator turns `output.file` on to produce a data
/// sink, and age-sweeping it would destroy the record it exists to keep.
pub fn append_output_record(paths: &Paths, action: &LoadedAction, record: &Value) {
    let Some(rel) = action.action.output.file.as_deref() else {
        return;
    };
    let dir = paths.logs_dir().join(&action.action.name);
    if let Err(e) = std::fs::create_dir_all(&dir) {
        warn!(error = %e, "output.file dir create failed");
        return;
    }
    let path = dir.join(rel);
    let mut line =
        serde_json::to_string(record).unwrap_or_else(|e| format!("{{\"error\":\"{e}\"}}"));
    line.push('\n');
    if let Err(e) = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(&path)
        .and_then(|mut f| {
            use std::io::Write;
            f.write_all(line.as_bytes())
        })
    {
        warn!(path = %path.display(), error = %e, "output.file write failed");
    }
}

/// Convert a `ProcessedJob::Done` into the JSONL "done" record the nu
/// implementation has been writing.
pub fn done_record(d: &ProcessedJob) -> Option<Value> {
    if let ProcessedJob::Done {
        key,
        attempt,
        ok,
        claude_ran,
        claude_ok,
        claude_cost,
        attempt_counted,
        summary,
        timed_out,
        ..
    } = d
    {
        Some(serde_json::json!({
            "ts": state::now_iso(),
            "key": key,
            "attempt": attempt,
            "phase": "done",
            "ok": ok,
            "claude_ran": claude_ran,
            "claude_cost": claude_cost,
            "attempt_counted": attempt_counted,
            "claude_ok": claude_ok,
            "summary": summary,
            "timed_out": timed_out,
        }))
    } else {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn job_key_from_dedup_field() {
        let action = mk_action(Some("idReadable".to_string()));
        let r = job_key(&action, &json!({"idReadable": "MX-1"}), 0);
        assert_eq!(r, "MX-1");
    }

    #[test]
    fn job_key_fallback_to_index() {
        let action = mk_action(None);
        let r = job_key(&action, &json!({"foo": "bar"}), 7);
        assert_eq!(r, "job-7");
    }

    /// The per-run issue-creation ceiling resolves like every other
    /// limit: the action's own value wins, and an unset one falls back to the
    /// default of 25. `0` is a real value (create nothing), not "unset".
    #[test]
    fn max_issues_per_run_defaults_to_25_and_the_action_overrides_it() {
        let defaults = RunnerDefaults::default();
        assert_eq!(defaults.max_issues_per_run, 25);

        let mut action = mk_action(None);
        assert_eq!(
            effective_limits(&defaults, &action).max_issues_per_run,
            25,
            "an action with no `limits.max_issues_per_run` takes the default"
        );

        action.action.limits.max_issues_per_run = Some(3);
        assert_eq!(effective_limits(&defaults, &action).max_issues_per_run, 3);

        action.action.limits.max_issues_per_run = Some(0);
        assert_eq!(effective_limits(&defaults, &action).max_issues_per_run, 0);
    }

    /// The cap the operator surfaces compare against is each
    /// action's own `limits.max_attempts_per_key`, falling back to the runner
    /// default. An action the index already flags as unparseable is skipped
    /// (its parse error is its own signal) rather than reported with a guess.
    #[test]
    fn attempt_caps_resolve_per_action_over_the_default() {
        let dir = tempfile::tempdir().unwrap();
        let write = |name: &str, body: &str| {
            let p = dir.path().join(format!("{name}.yml"));
            std::fs::write(&p, body).unwrap();
            p.display().to_string()
        };
        let capped = write(
            "audit",
            "name: audit\ninput:\n  command: 'x'\nprompt: 'y'\nlimits:\n  max_attempts_per_key: 2\n",
        );
        let plain = write(
            "youtrack",
            "name: youtrack\ninput:\n  command: 'x'\nprompt: 'y'\n",
        );
        let row = |name: &str, file_path: &str, parse_error: Option<&str>| state::ActionIndexRow {
            name: name.to_string(),
            file_path: file_path.to_string(),
            yaml_sha256: String::new(),
            enabled: true,
            schedule_kind: None,
            schedule_spec: None,
            last_seen_at: String::new(),
            parse_error: parse_error.map(str::to_string),
            link_template: None,
            max_parallel: 1,
        };

        let caps = attempt_caps(
            &[
                row("audit", &capped, None),
                row("youtrack", &plain, None),
                row("broken", "/nonexistent/broken.yml", Some("bad yaml")),
            ],
            &RunnerDefaults::default(),
        );
        assert_eq!(caps.get("audit").copied(), Some(2), "the YAML override");
        assert_eq!(
            caps.get("youtrack").copied(),
            Some(3),
            "no override, so the runner default"
        );
        assert_eq!(
            caps.get("broken"),
            None,
            "an unparseable action is left to the caller's default: {caps:?}"
        );
    }

    /// The per-run ceiling defaults to the action's OWN daily budget,
    /// so adding it loosens nothing and breaks no shipped action; an explicit
    /// value wins, and the warn fraction defaults to 80 percent.
    #[test]
    fn run_budget_defaults_to_the_effective_daily_budget() {
        let load = |body: &str| crate::action::validate_str(body, "<test>").unwrap();
        let defaults = RunnerDefaults::default();

        let inherits = load(
            "name: a\ninput:\n  command: 'x'\nprompt: 'y'\nlimits:\n  daily_budget_usd: 150.0\n",
        );
        let l = effective_limits(&defaults, &inherits);
        assert_eq!(l.daily_budget_usd, 150.0);
        assert_eq!(l.run_budget_usd, 150.0, "unset inherits the daily budget");
        assert_eq!(l.budget_warn_fraction, crate::usage::DEFAULT_WARN_FRACTION);

        let pinned = load("name: a\ninput:\n  command: 'x'\nprompt: 'y'\nlimits:\n  daily_budget_usd: 150.0\n  run_budget_usd: 8.5\n  budget_warn_fraction: 0.5\n");
        let l = effective_limits(&defaults, &pinned);
        assert_eq!(l.run_budget_usd, 8.5, "the action's own ceiling wins");
        assert_eq!(l.budget_warn_fraction, 0.5);
        let budget = l.run_budget();
        assert_eq!(budget.budget_usd, 8.5);
        assert_eq!(budget.warn_at_usd(), 4.25);

        // Neither set: the runner defaults, and the two budgets agree.
        let bare = load("name: a\ninput:\n  command: 'x'\nprompt: 'y'\n");
        let l = effective_limits(&defaults, &bare);
        assert_eq!(l.run_budget_usd, defaults.daily_budget_usd);
    }

    fn mk_action(dedup_key: Option<String>) -> LoadedAction {
        LoadedAction {
            action: crate::action::Action {
                name: "t".into(),
                kind: Default::default(),
                workdir_base: None,
                env: Default::default(),
                secrets: Default::default(),
                input: Some(crate::action::InputBlock {
                    command: "x".into(),
                }),
                dedup_key,
                filter: None,
                pre: vec![],
                prompt: Some("y".into()),
                native: None,
                claude: Default::default(),
                post: vec![],
                output: Default::default(),
                limits: Default::default(),
                concurrency: Default::default(),
                schedule: None,
                link_template: None,
                enabled: true,
            },
            path: std::path::PathBuf::from("/dev/null"),
            yaml_sha256: "".into(),
        }
    }
}
