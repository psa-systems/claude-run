//! SPEC-4.2.1 through SPEC-4.2.2: the JSON API.
//!
//! HTTP API exposed by the daemon. Phase 2 serves it over a unix socket at
//! `$RUNTIME_DIR/daemon.sock`. Phase 3 binds the same router to TCP for the
//! web UI.
//!
//! Endpoints:
//!
//! | Method | Path | Purpose |
//! |---|---|---|
//! | GET | `/status` | daemon status: actions, pause state, last runs |
//! | GET | `/actions` | list known actions (DB-indexed) |
//! | POST | `/actions/<name>/trigger` | queue an immediate run |
//! | POST | `/actions/<name>/pause` | pause a single action |
//! | POST | `/actions/<name>/resume` | resume a single action |
//! | POST | `/actions/<name>/attempts/<key>/reset` | clear one key's attempt counter |
//! | POST | `/actions/<name>/delete` | delete an action (file + index + control state) |
//! | POST | `/runs/<id>/cancel` | cancel an in-flight run |
//! | POST | `/runs/<id>/jobs/<key>/cancel` | cancel one job of an in-flight youtrack run (SPEC-3.7.6) |
//! | POST | `/pause` | global pause |
//! | POST | `/resume` | global resume |
//! | GET | `/report/{summary,daily,weekly,by-weekday,by-hour}` | historical aggregations |
//! | POST | `/access/check` | on-demand credential / repo / project access check |
//!
//! `POST /actions/<name>/delete` removes the YAML file, the `actions` index
//! row, and the action's control state (`paused_actions`, `attempt_counters`,
//! `daily_ledger`). It KEEPS run history (`runs`, `job_outcomes`, on-disk
//! stream logs) for audit. It returns 404 for an unknown action and 409 when a
//! run for that action is in flight (the in-memory in-flight set or a `runs`
//! row with no `ended_at`).

use std::sync::Arc;

use crate::db::DbPool;
use axum::{
    extract::{Path as AxumPath, Query, State},
    http::StatusCode,
    response::IntoResponse,
    routing::{get, post},
    Json, Router,
};
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;

use crate::cancel::RunRegistry;
use crate::state;

/// SPEC-4.2.1 through SPEC-4.2.2: the in-memory half of the delete/trigger in-flight check.
///
/// The daemon's in-memory set of action names with a dispatched run.
/// Shared between the dispatcher (which bumps/drops a per-action refcount as runs
/// start and finish) and the API delete handler (which consults it for the
/// in-flight guard, authoritative for a job dispatched before its `runs` row is
/// written). A refcount rather than a set, since overlapping runs
/// mean several runs for one action can be dispatched-but-not-recorded at once; a
/// positive count means "in flight".
pub type InFlight = Arc<tokio::sync::Mutex<std::collections::HashMap<String, usize>>>;

/// SPEC-4.2.1 through SPEC-4.2.2: the state every JSON API handler runs against.
///
/// Shared state injected into every handler. `Clone` is trivial because the
/// fields are already cheap-clone (`DbPool` is `Arc`-shaped, `Sender`
/// is `Clone`, version is `&'static`).
#[derive(Clone)]
pub struct AppState {
    pub pool: DbPool,
    /// One-shot trigger channel: dropping a name into here asks the scheduler
    /// to queue an out-of-cycle run for that action.
    pub trigger_tx: mpsc::Sender<String>,
    pub version: &'static str,
    /// Per-run cancellation tokens. The cancel handler trips the
    /// token for a given run id; the dispatcher registers/unregisters them.
    pub runs: Arc<RunRegistry>,
    /// Shared with the dispatcher so the delete handler can refuse a
    /// delete for an action whose run is dispatched but not yet in `runs`.
    pub in_flight: InFlight,
    /// Live runtime settings (mint/webhook/log_filter) backing
    /// the Settings page and the `/api/settings/<section>` endpoints.
    pub settings: Arc<crate::settings::LiveSettings>,
    /// Resolved on-disk locations, so the access check can write its
    /// throwaway credential files under the runtime dir the daemon already owns.
    pub paths: crate::config::Paths,
    /// Live Anthropic API key from the Settings Auth card, shared with the
    /// `claude` invoker so a save applies to the next invocation. `None` in
    /// contexts that spawn no agent (tests, the CLI-direct paths).
    pub anthropic_key: Option<crate::service_auth::ApiKeyHandle>,
    /// Whether an agent can be spawned at all. `None` where nothing dispatches
    /// (tests, CLI-direct paths).
    pub readiness: Option<crate::readiness::ReadinessGate>,
    /// Where `fj` reads `keys.json`. Held here rather than resolved at the call
    /// site so a test can point it at a temp dir; the daemon passes
    /// `service_auth::default_fj_data_home()`.
    pub fj_data_home: std::path::PathBuf,
    /// Broker for an interactive `claude auth login` driven from the Settings
    /// Auth card. `None` outside the daemon.
    pub claude_login: Option<Arc<crate::claude_login::LoginBroker>>,
    /// The `claude` binary the login broker spawns (mirrors the daemon's own
    /// `[daemon].claude_binary` override).
    pub claude_binary: String,
    /// The `gh` binary the GitHub service-auth save runs `gh auth login`
    /// through. Default `"gh"`; overridable in tests to point at a stub.
    pub gh_binary: String,
    /// Where an interactive sign-in writes its credential: the agent's
    /// `CLAUDE_CONFIG_DIR`, so the agent picks the login up directly.
    pub agent_config_dir: Option<std::path::PathBuf>,
}

/// SPEC-4.2.1 through SPEC-4.2.2: the route table.
///
/// JSON API router. Phase 2 mounted it at root over the unix socket;
/// Phase 3 mounts it under `/api/` over TCP (alongside the web UI). The
/// unix socket continues to serve it at root for cheaper CLI calls.
pub fn router(state: AppState) -> Router {
    Router::new()
        .route("/status", get(get_status))
        .route("/actions", get(list_actions))
        .route("/actions/{name}/trigger", post(trigger_action))
        .route("/actions/{name}/pause", post(pause_action))
        .route("/actions/{name}/resume", post(resume_action))
        .route("/actions/{name}/attempts/{key}/reset", post(reset_attempts))
        .route("/actions/{name}/delete", post(delete_action))
        .route("/runs/{id}/cancel", post(cancel_run))
        .route("/runs/{id}/jobs/{key}/cancel", post(cancel_job))
        .route("/pause", post(global_pause_handler))
        .route("/resume", post(global_resume_handler))
        // JSON settings round-trip, one section per request. Mounted
        // under `/api` over TCP (behind the token auth gate) and at root over
        // the unix socket. `<section>` is mint|webhook|log_filter|...; see `Section::ALL`.
        .route(
            "/settings/{section}",
            get(get_settings_section).put(put_settings_section),
        )
        // Reporting aggregations. Each accepts `range` (30d|90d|all,
        // default all) and an optional `action` filter, returning the series the
        // `/reports` page also renders. Mounted under `/api` over TCP.
        .route("/report/summary", get(report_summary))
        .route("/report/daily", get(report_daily))
        .route("/report/weekly", get(report_weekly))
        .route("/report/by-weekday", get(report_by_weekday))
        .route("/report/by-hour", get(report_by_hour))
        .route("/report/step-timing", get(report_step_timing))
        .route("/report/stages", get(report_stages))
        .route("/report/postgres", get(report_postgres))
        .route("/report/funnel", get(report_funnel))
        .route("/report/failure-causes", get(report_failure_causes))
        // On-demand access check. Same typed report the `/access`
        // page renders and `claude-run access check` prints, so the three
        // surfaces cannot drift.
        .route("/access/check", post(access_check))
        .with_state(Arc::new(state))
}

/// SPEC-4.2.1 through SPEC-4.2.2: `GET /status`'s body; `stale_gates` is SPEC-3.3.1 through SPEC-3.3.25's dependency
/// gate, `attempt_cap_hits` SPEC-3.1.1 through SPEC-3.1.12's per-key cap, `not_ready_*`/
/// `login_required_since` SPEC-3.7.1 through SPEC-3.7.3's readiness axes.
#[derive(Debug, Serialize)]
struct StatusResponse {
    version: String,
    global_paused: Option<PauseInfo>,
    /// Live-work snapshot, so an operator scripting a reboot polls
    /// `/status` instead of scraping the Status page.
    activity: Activity,
    /// Whether the daemon can run anything at all. `false` means setup is
    /// unfinished (no Claude credential) and the scheduler is idle by design,
    /// which otherwise looks identical to a daemon that has no work.
    ready: bool,
    /// Why not, when `ready` is false. Owned rather than `&'static str`
    /// because the login-required reason carries the CLI's own
    /// message and a detection timestamp.
    not_ready_reason: Option<String>,
    /// Which not-ready axis, if any: `no_credential` |
    /// `login_required` | `null` (ready).
    not_ready_kind: Option<&'static str>,
    /// When the login-required state was first observed, RFC 3339,
    /// or `null` when not in that state.
    login_required_since: Option<String>,
    /// Dependency gates holding an issue past the staleness
    /// threshold, so an operator without the web UI sees the same signal the
    /// dashboard banner shows.
    stale_gates: Vec<state::StaleGate>,
    /// Keys parked at their action's per-key attempt cap. They are
    /// skipped on every poll with no outcome and no event row, so this is the
    /// only machine-readable report of a queue that has stopped moving.
    attempt_cap_hits: Vec<state::CappedKey>,
    actions: Vec<ActionStatus>,
}

/// SPEC-9.3.1 through SPEC-9.3.12: the `quiet` flag the restart-safety bullet names.
///
/// The daemon's live-work snapshot. One type behind `/api/status`,
/// `claude-run status`, and the Status page.s quiet indicator, so the three
/// surfaces cannot disagree about whether a restart is safe.
#[derive(Debug, Serialize)]
pub struct Activity {
    /// True only when NOTHING is live. Both signals must be clear: the
    /// in-flight map catches a run dispatched before `run_begin` wrote its row,
    /// and the open `runs` row catches a run started by a daemonless
    /// `claude-run run`. Neither alone is sufficient.
    pub quiet: bool,
    /// Open `runs` rows (id, action, start), for the busy listing.
    pub active_runs: Vec<state::ActiveRun>,
    /// Action names the daemon has dispatched a run for, whether or not the row
    /// exists yet. Sorted, so the rendering is stable across polls.
    pub dispatched_actions: Vec<String>,
}

/// SPEC-9.3.1 through SPEC-9.3.12: builds the shared `quiet` snapshot.
///
/// Build the [`Activity`] snapshot. A DB failure propagates rather
/// than degrading to an empty list: reporting "idle, safe to restart" because
/// the query failed is exactly the mistake this indicator exists to prevent.
pub async fn activity(
    pool: &DbPool,
    in_flight: &InFlight,
) -> Result<Activity, crate::error::Error> {
    let active_runs = state::active_runs(pool).await?;
    let dispatched_actions = {
        let g = in_flight.lock().await;
        let mut names: Vec<String> = g
            .iter()
            .filter(|(_, &n)| n > 0)
            .map(|(name, _)| name.clone())
            .collect();
        names.sort();
        names
    };
    Ok(Activity {
        quiet: active_runs.is_empty() && dispatched_actions.is_empty(),
        active_runs,
        dispatched_actions,
    })
}

#[derive(Debug, Serialize)]
struct PauseInfo {
    paused_at: String,
    reason: Option<String>,
}

#[derive(Debug, Serialize)]
struct ActionStatus {
    name: String,
    enabled: bool,
    schedule_kind: Option<String>,
    schedule_spec: Option<String>,
    paused: Option<PauseInfo>,
    last_run_started: Option<String>,
    parse_error: Option<String>,
}

/// SPEC-4.2.1 through SPEC-4.2.2: `GET /status`.
async fn get_status(State(s): State<Arc<AppState>>) -> Result<Json<StatusResponse>, AppError> {
    let global = state::global_pause_status(&s.pool)
        .await?
        .map(|(a, r)| PauseInfo {
            paused_at: a,
            reason: r,
        });
    let actions = state::action_index_list(&s.pool).await?;
    // Resolve each action's cap before the rows are consumed below.
    // Reading the YAML touches disk, hence `in_place`.
    let defaults = crate::job::RunnerDefaults::default();
    let caps = crate::blocking::in_place(|| crate::job::attempt_caps(&actions, &defaults));
    let attempt_cap_hits = state::attempt_cap_hits(
        &s.pool,
        &caps,
        defaults.max_attempts_per_key,
        state::ATTEMPT_CAP_HITS_LIMIT,
    )
    .await?;
    let mut out = Vec::with_capacity(actions.len());
    for a in actions {
        let paused = state::action_pause_status(&s.pool, &a.name)
            .await?
            .map(|(at, r)| PauseInfo {
                paused_at: at,
                reason: r,
            });
        let last = state::action_last_run_started(&s.pool, &a.name).await?;
        out.push(ActionStatus {
            name: a.name,
            enabled: a.enabled,
            schedule_kind: a.schedule_kind,
            schedule_spec: a.schedule_spec,
            paused,
            last_run_started: last,
            parse_error: a.parse_error,
        });
    }
    Ok(Json(StatusResponse {
        version: s.version.to_string(),
        global_paused: global,
        activity: activity(&s.pool, &s.in_flight).await?,
        ready: s
            .readiness
            .as_ref()
            .map(|g| g.check().ready)
            .unwrap_or(true),
        not_ready_reason: s.readiness.as_ref().and_then(|g| g.check().reason()),
        not_ready_kind: s
            .readiness
            .as_ref()
            .and_then(|g| g.check().kind)
            .map(|k| k.as_str()),
        login_required_since: s
            .readiness
            .as_ref()
            .and_then(|g| g.check().login_required_since)
            .map(|t| t.to_rfc3339()),
        stale_gates: state::dependency_gates_stale(
            &s.pool,
            state::now_epoch_ms(),
            state::STALE_GATE_AFTER_MS,
            20,
        )
        .await?,
        attempt_cap_hits,
        actions: out,
    }))
}

/// SPEC-4.2.1 through SPEC-4.2.2: `GET /actions`.
async fn list_actions(
    State(s): State<Arc<AppState>>,
) -> Result<Json<Vec<state::ActionIndexRow>>, AppError> {
    Ok(Json(state::action_index_list(&s.pool).await?))
}

#[derive(Debug, Serialize)]
struct AckResponse {
    ok: bool,
    message: String,
}

/// SPEC-4.2.1 through SPEC-4.2.2: `POST /actions/{name}/trigger` and its 400/404/409/503 reasons.
async fn trigger_action(
    State(s): State<Arc<AppState>>,
    AxumPath(name): AxumPath<String>,
) -> Result<Json<AckResponse>, AppError> {
    // A synthetic action is event-driven; it has no
    // input/prompt and the scheduler never dispatches it, so a manual trigger is
    // meaningless. Reject it explicitly rather than 404 as "unknown". Both
    // reserved names come from the one shared predicate.
    if crate::web::is_synthetic_action(&name) {
        return Err(AppError {
            status: StatusCode::BAD_REQUEST,
            message: format!(
                "`{name}` is an event-driven synthetic action and cannot be triggered"
            ),
        });
    }
    // Confirm the action exists before queueing.
    let rows = state::action_index_list(&s.pool).await?;
    if !rows.iter().any(|r| r.name == name) {
        return Err(AppError {
            status: StatusCode::NOT_FOUND,
            message: format!("unknown action `{name}`"),
        });
    }
    // `Dispatcher::execute` drops a globally-paused run silently, so
    // queueing here would answer `{"ok":true,"message":"queued trigger"}` for
    // work that never runs. Refuse with 409 naming the pause instead; the read
    // error propagates as a 500 rather than being swallowed into a false accept.
    if let Some((paused_at, reason)) = state::global_pause_status(&s.pool).await? {
        let because = reason
            .map(|r| format!(" ({r})"))
            .unwrap_or_else(String::new);
        return Err(AppError {
            status: StatusCode::CONFLICT,
            message: format!(
                "globally paused since {paused_at}{because}; resume before triggering `{name}`"
            ),
        });
    }
    // Same reasoning for an unconfigured instance: `Dispatcher::execute` drops
    // the run, so acking it as queued would be a lie.
    if let Some(gate) = &s.readiness {
        if let Some(reason) = gate.check().reason() {
            return Err(AppError {
                status: StatusCode::CONFLICT,
                message: format!("{reason}; cannot trigger `{name}` yet"),
            });
        }
    }
    s.trigger_tx
        .send(name.clone())
        .await
        .map_err(|e| AppError {
            status: StatusCode::SERVICE_UNAVAILABLE,
            message: format!("trigger queue full or daemon shutting down: {e}"),
        })?;
    Ok(Json(AckResponse {
        ok: true,
        message: format!("queued trigger for `{name}`"),
    }))
}

#[derive(Debug, Deserialize, Default)]
struct PauseRequest {
    #[serde(default)]
    reason: Option<String>,
}

/// SPEC-4.2.1 through SPEC-4.2.2 / SPEC-3.7.1 through SPEC-3.7.3: `POST /actions/{name}/pause`.
async fn pause_action(
    State(s): State<Arc<AppState>>,
    AxumPath(name): AxumPath<String>,
    headers: axum::http::HeaderMap,
    body: String,
) -> Result<Json<AckResponse>, AppError> {
    let reason = pause_reason(&headers, &body);
    state::action_pause_set(&s.pool, &name, reason.as_deref()).await?;
    Ok(Json(AckResponse {
        ok: true,
        message: format!("paused `{name}`"),
    }))
}

/// SPEC-4.2.1 through SPEC-4.2.2 / SPEC-3.7.1 through SPEC-3.7.3: `POST /actions/{name}/resume`.
async fn resume_action(
    State(s): State<Arc<AppState>>,
    AxumPath(name): AxumPath<String>,
) -> Result<Json<AckResponse>, AppError> {
    state::action_pause_clear(&s.pool, &name).await?;
    Ok(Json(AckResponse {
        ok: true,
        message: format!("resumed `{name}`"),
    }))
}

/// SPEC-4.2.1 through SPEC-4.2.2: `POST /actions/{name}/attempts/{key}/reset`.
///
/// Clear one key's attempt counter so a job parked at the cap can
/// be retried. 404s a key with no counter row rather than a silent no-op on a
/// mistyped key, and records the reset at `warn` (naming the discarded count)
/// so it is not an invisible mutation.
async fn reset_attempts(
    State(s): State<Arc<AppState>>,
    AxumPath((name, key)): AxumPath<(String, String)>,
) -> Result<Json<AckResponse>, AppError> {
    let count = state::attempts_get(&s.pool, &name, &key).await?;
    if count == 0 {
        return Err(AppError {
            status: StatusCode::NOT_FOUND,
            message: format!("no attempt counter for `{name}`/`{key}`"),
        });
    }
    state::attempts_clear(&s.pool, &name, &key).await?;
    state::run_events_record(
        &s.pool,
        &name,
        &state::now_iso(),
        &[state::InputEvent {
            level: "warn".into(),
            context: Some(key.clone()),
            message: format!("attempt counter reset for `{key}`: {count} attempt(s) discarded"),
        }],
    )
    .await?;
    Ok(Json(AckResponse {
        ok: true,
        message: format!("cleared {count} attempt(s) for `{name}`/`{key}`"),
    }))
}

/// SPEC-4.2.1 through SPEC-4.2.2: `POST /actions/{name}/delete`.
///
/// Delete an action from every surface. Refuses (409) when a run is
/// in flight, 404s an unknown action, otherwise removes the YAML file, the
/// `actions` index row, and the control state (`paused_actions`,
/// `attempt_counters`, `daily_ledger`) while keeping run history.
async fn delete_action(
    State(s): State<Arc<AppState>>,
    AxumPath(name): AxumPath<String>,
) -> Result<Json<AckResponse>, AppError> {
    // A synthetic action has no backing YAML to remove;
    // refuse deletion explicitly, for every reserved name.
    if crate::web::is_synthetic_action(&name) {
        return Err(AppError {
            status: StatusCode::FORBIDDEN,
            message: format!("`{name}` is a synthetic event-driven action and cannot be deleted"),
        });
    }
    // 404 before any side effect: only indexed actions are deletable.
    let rows = state::action_index_list(&s.pool).await?;
    if !rows.iter().any(|r| r.name == name) {
        return Err(AppError {
            status: StatusCode::NOT_FOUND,
            message: format!("unknown action `{name}`"),
        });
    }
    // 409 if a run is in flight: the in-memory set catches a job dispatched
    // before its `runs` row exists; the DB query catches a recorded live run.
    let dispatched = s.in_flight.lock().await.get(&name).is_some_and(|&n| n > 0);
    if dispatched || state::action_has_active_run(&s.pool, &name).await? {
        return Err(AppError {
            status: StatusCode::CONFLICT,
            message: format!("action `{name}` has a run in flight; cancel or wait before deleting"),
        });
    }
    delete_indexed_action(&s.pool, &name).await?;
    Ok(Json(AckResponse {
        ok: true,
        message: format!("deleted `{name}`"),
    }))
}

/// SPEC-4.2.1 through SPEC-4.2.2: the delete semantics shared by the API, web and CLI paths.
///
/// Remove an indexed action's YAML file (tolerating an already-gone
/// file) and purge its derived index + control state. Run history is kept.
/// Returns `false` when `name` is not in the index (unknown action). Shared by
/// the API, web, and CLI-direct delete paths; the in-flight guard is each
/// caller's responsibility (the API additionally consults its in-flight set).
pub async fn delete_indexed_action(pool: &DbPool, name: &str) -> Result<bool, crate::error::Error> {
    let rows = state::action_index_list(pool).await?;
    let Some(row) = rows.into_iter().find(|r| r.name == name) else {
        return Ok(false);
    };
    match std::fs::remove_file(&row.file_path) {
        Ok(()) => {}
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => return Err(e.into()),
    }
    state::action_purge_state(pool, name).await?;
    Ok(true)
}

/// SPEC-4.2.1 through SPEC-4.2.2 / SPEC-3.7.1 through SPEC-3.7.3: `POST /runs/{id}/cancel`.
///
/// Cancel an in-flight run. Tripping the token tears the run down:
/// the claude child is terminated, the in-flight job runs its `post` phase
/// with a synthesized cancelled result, and the run finalizes with
/// `exit::CANCELLED`. Cancelling a run that is not in flight (already finished,
/// never existed, or owned by a different process) is an idempotent no-op that
/// still returns `ok: true` with an explanatory message.
async fn cancel_run(
    State(s): State<Arc<AppState>>,
    AxumPath(id): AxumPath<i64>,
) -> Result<Json<AckResponse>, AppError> {
    if s.runs.cancel(id) {
        Ok(Json(AckResponse {
            ok: true,
            message: format!("cancelling run #{id}"),
        }))
    } else {
        Ok(Json(AckResponse {
            ok: true,
            message: format!("run #{id} is not in flight; nothing to cancel"),
        }))
    }
}

/// SPEC-3.7.6: `POST /runs/{id}/jobs/{key}/cancel`.
///
/// Cancel one job of an in-flight `youtrack` run, leaving its siblings and the
/// run itself running. A job that is not in the run's batch, or a run that is
/// not in flight, is an idempotent no-op answered `ok: true` with the reason; a
/// run of another action kind is refused with 400 naming the kind.
async fn cancel_job(
    State(s): State<Arc<AppState>>,
    AxumPath((id, key)): AxumPath<(i64, String)>,
) -> Result<Json<AckResponse>, AppError> {
    use crate::cancel::JobCancel;
    let message = match s.runs.cancel_job(id, &key) {
        JobCancel::Cancelled => format!("cancelling job {key} of run #{id}"),
        JobCancel::RunNotInFlight => format!("run #{id} is not in flight; nothing to cancel"),
        JobCancel::NotInBatch => {
            format!("job {key} is not in the batch of run #{id} (finished or never in it); nothing to cancel")
        }
        JobCancel::Unsupported { kind } => {
            return Err(AppError {
                status: StatusCode::BAD_REQUEST,
                message: format!(
                    "run #{id} is a `{kind}` run; per-job cancel covers `youtrack` runs only, cancel the whole run instead"
                ),
            });
        }
    };
    Ok(Json(AckResponse { ok: true, message }))
}

/// SPEC-4.2.1 through SPEC-4.2.2: the dual-encoding pause reason.
///
/// The optional pause reason, from either encoding. The CLI and
/// API clients send `{"reason": "..."}`; the Status page.s Pause form posts
/// `reason=...` urlencoded, which is what htmx serializes a form to without an
/// extension. An unparseable body is logged at `warn` and pauses with no reason
/// rather than refusing: losing the annotation is recoverable, refusing the
/// pause the operator asked for is not.
fn pause_reason(headers: &axum::http::HeaderMap, body: &str) -> Option<String> {
    if body.trim().is_empty() {
        return None;
    }
    let json = headers
        .get(axum::http::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|ct| ct.starts_with("application/json"));
    let parsed = if json {
        serde_json::from_str::<PauseRequest>(body).map_err(|e| e.to_string())
    } else {
        serde_urlencoded::from_str::<PauseRequest>(body).map_err(|e| e.to_string())
    };
    match parsed {
        Ok(r) => r.reason.filter(|s| !s.trim().is_empty()),
        Err(e) => {
            tracing::warn!(error = %e, json_body = json, "pause request body could not be parsed; pausing with no reason");
            None
        }
    }
}

/// SPEC-4.2.1 through SPEC-4.2.2 / SPEC-3.7.1 through SPEC-3.7.3: `POST /pause`.
async fn global_pause_handler(
    State(s): State<Arc<AppState>>,
    headers: axum::http::HeaderMap,
    body: String,
) -> Result<Json<AckResponse>, AppError> {
    let reason = pause_reason(&headers, &body);
    state::global_pause_set(&s.pool, reason.as_deref()).await?;
    Ok(Json(AckResponse {
        ok: true,
        message: "globally paused".into(),
    }))
}

/// SPEC-4.2.1 through SPEC-4.2.2 / SPEC-3.7.1 through SPEC-3.7.3: `POST /resume`.
async fn global_resume_handler(
    State(s): State<Arc<AppState>>,
) -> Result<Json<AckResponse>, AppError> {
    state::global_pause_clear(&s.pool).await?;
    Ok(Json(AckResponse {
        ok: true,
        message: "global pause cleared".into(),
    }))
}

/// SPEC-4.2.1 through SPEC-4.2.2: resolves the `{section}` path segment for the settings routes.
fn parse_section(section: &str) -> Result<crate::settings::Section, AppError> {
    crate::settings::Section::from_path(section).ok_or_else(|| AppError {
        status: StatusCode::NOT_FOUND,
        message: format!("unknown settings section `{section}`"),
    })
}

/// SPEC-4.2.1 through SPEC-4.2.2: `GET /settings/{section}`. Secrets appear as their `*_ref`
/// names only.
async fn get_settings_section(
    State(s): State<Arc<AppState>>,
    AxumPath(section): AxumPath<String>,
) -> Result<axum::response::Response, AppError> {
    let section = parse_section(&section)?;
    let json = s.settings.section_json(section).await;
    Ok((
        StatusCode::OK,
        [(axum::http::header::CONTENT_TYPE, "application/json")],
        json,
    )
        .into_response())
}

/// SPEC-4.2.1 through SPEC-4.2.2: `PUT /settings/{section}`. A serde error 400s with the message;
/// nothing is persisted on rejection.
async fn put_settings_section(
    State(s): State<Arc<AppState>>,
    AxumPath(section): AxumPath<String>,
    body: String,
) -> Result<Json<AckResponse>, AppError> {
    let section = parse_section(&section)?;
    match s.settings.save_section(section, &body).await {
        Ok(()) => Ok(Json(AckResponse {
            ok: true,
            message: format!("saved `{}` settings", section.as_path()),
        })),
        Err(crate::settings::SaveError::Invalid(m)) => Err(AppError {
            status: StatusCode::BAD_REQUEST,
            message: m,
        }),
        Err(crate::settings::SaveError::Db(e)) => Err(AppError {
            status: StatusCode::INTERNAL_SERVER_ERROR,
            message: e.to_string(),
        }),
    }
}

// ---- reporting endpoints ---------------------------------------------------

/// SPEC-4.2.1 through SPEC-4.2.2: `range`/`action` query params shared by every report endpoint.
///
/// Query params shared by every `/api/report/*` endpoint. Both fields are
/// optional: `range` defaults to all-time, an empty / absent `action` means
/// global totals across all actions.
#[derive(Debug, Deserialize, Default)]
struct ReportQuery {
    #[serde(default)]
    range: Option<String>,
    #[serde(default)]
    action: Option<String>,
    /// `all` (default), `local` or a peer name; honored by the five merged
    /// series (`SPEC-3.17.11`).
    #[serde(default)]
    instance: Option<String>,
}

impl ReportQuery {
    fn range(&self) -> crate::report::Range {
        crate::report::Range::from_param(self.range.as_deref().unwrap_or("all"))
    }

    /// The action filter, treating an empty string (the "All actions" form
    /// option) as no filter.
    fn action(&self) -> Option<&str> {
        self.action.as_deref().filter(|a| !a.is_empty())
    }
}

impl From<crate::peer::ViewError> for AppError {
    fn from(e: crate::peer::ViewError) -> Self {
        let status = match &e {
            crate::peer::ViewError::BadInstance(_) => StatusCode::BAD_REQUEST,
            crate::peer::ViewError::PeerUnresolved(_) => StatusCode::CONFLICT,
            crate::peer::ViewError::Store(_) => StatusCode::INTERNAL_SERVER_ERROR,
        };
        Self {
            status,
            message: e.to_string(),
        }
    }
}

/// Resolve the `instance` parameter for the five merged series.
async fn report_view(s: &AppState, q: &ReportQuery) -> Result<crate::peer::ReportView, AppError> {
    let cfg = s.settings.peers_handle().read().await.clone();
    Ok(crate::peer::resolve_report_view(
        &s.pool,
        &cfg,
        &s.settings.peer_registry(),
        q.instance.as_deref(),
        chrono::Utc::now(),
    )
    .await?)
}

/// SPEC-4.2.1 through SPEC-4.2.2: `GET /report/summary`.
async fn report_summary(
    State(s): State<Arc<AppState>>,
    Query(q): Query<ReportQuery>,
) -> Result<Json<crate::report::Summary>, AppError> {
    let view = report_view(&s, &q).await?;
    Ok(Json(
        crate::report::summary_scoped(&s.pool, q.range(), q.action(), &view.scope).await?,
    ))
}

/// SPEC-4.2.1 through SPEC-4.2.2: `GET /report/daily`.
async fn report_daily(
    State(s): State<Arc<AppState>>,
    Query(q): Query<ReportQuery>,
) -> Result<Json<Vec<crate::report::DailyPoint>>, AppError> {
    let view = report_view(&s, &q).await?;
    Ok(Json(
        crate::report::daily_scoped(&s.pool, q.range(), q.action(), &view.scope).await?,
    ))
}

/// SPEC-4.2.1 through SPEC-4.2.2: `GET /report/weekly`.
async fn report_weekly(
    State(s): State<Arc<AppState>>,
    Query(q): Query<ReportQuery>,
) -> Result<Json<Vec<crate::report::WeeklyPoint>>, AppError> {
    let view = report_view(&s, &q).await?;
    Ok(Json(
        crate::report::weekly_scoped(&s.pool, q.range(), q.action(), &view.scope).await?,
    ))
}

/// SPEC-4.2.1 through SPEC-4.2.2: `GET /report/by-weekday`.
async fn report_by_weekday(
    State(s): State<Arc<AppState>>,
    Query(q): Query<ReportQuery>,
) -> Result<Json<Vec<crate::report::WeekdayBucket>>, AppError> {
    let view = report_view(&s, &q).await?;
    Ok(Json(
        crate::report::by_weekday_scoped(&s.pool, q.range(), q.action(), &view.scope).await?,
    ))
}

/// SPEC-4.2.1 through SPEC-4.2.2: `GET /report/by-hour`.
async fn report_by_hour(
    State(s): State<Arc<AppState>>,
    Query(q): Query<ReportQuery>,
) -> Result<Json<Vec<crate::report::HourBucket>>, AppError> {
    let view = report_view(&s, &q).await?;
    Ok(Json(
        crate::report::by_hour_scoped(&s.pool, q.range(), q.action(), &view.scope).await?,
    ))
}

/// SPEC-4.3.48 through SPEC-4.3.56: `GET /report/step-timing`.
async fn report_step_timing(
    State(s): State<Arc<AppState>>,
    Query(q): Query<ReportQuery>,
) -> Result<Json<crate::report::StepTimingReport>, AppError> {
    Ok(Json(
        crate::report::step_timing(&s.pool, q.range(), q.action()).await?,
    ))
}

/// SPEC-4.2.1 through SPEC-4.2.2 / SPEC-4.3.48 through SPEC-4.3.56: `GET /report/stages`.
async fn report_stages(
    State(s): State<Arc<AppState>>,
    Query(q): Query<ReportQuery>,
) -> Result<Json<crate::report::StageReport>, AppError> {
    Ok(Json(
        crate::report::stages(&s.pool, q.range(), q.action()).await?,
    ))
}

/// SPEC-4.2.1 through SPEC-4.2.2 / SPEC-4.3.48 through SPEC-4.3.56: `GET /report/postgres`.
async fn report_postgres(
    State(s): State<Arc<AppState>>,
    Query(q): Query<ReportQuery>,
) -> Result<Json<crate::report::PostgresReport>, AppError> {
    Ok(Json(
        crate::report::postgres(&s.pool, q.range(), q.action()).await?,
    ))
}

/// SPEC-4.2.1 through SPEC-4.2.2 / SPEC-4.3.48 through SPEC-4.3.56: `GET /report/funnel`.
async fn report_funnel(
    State(s): State<Arc<AppState>>,
    Query(q): Query<ReportQuery>,
) -> Result<Json<crate::report::FunnelReport>, AppError> {
    Ok(Json(
        crate::report::funnel(&s.pool, q.range(), q.action()).await?,
    ))
}

/// SPEC-4.2.1 through SPEC-4.2.2 / SPEC-4.3.48 through SPEC-4.3.56: `GET /report/failure-causes`.
async fn report_failure_causes(
    State(s): State<Arc<AppState>>,
    Query(q): Query<ReportQuery>,
) -> Result<Json<crate::report::FailureCauseReport>, AppError> {
    Ok(Json(
        crate::report::failure_causes(&s.pool, q.range(), q.action()).await?,
    ))
}

// ---- access check -----------------------------------------------------------

/// SPEC-4.6.1 through SPEC-4.6.4 / SPEC-7.2.1 through SPEC-7.2.4: the credential base an access check materializes into.
///
/// The credential base directory every access check materializes into: the same
/// `credentials` tree the per-job path uses, under its own `access` namespace.
/// Each probe still gets a unique subdirectory and scrubs it on drop.
pub fn access_cred_base(paths: &crate::config::Paths) -> std::path::PathBuf {
    paths.runtime_dir.join("credentials").join("access")
}

/// SPEC-4.2.1 through SPEC-4.2.2 / SPEC-4.6.1 through SPEC-4.6.4: `POST /access/check`.
///
/// `POST /access/check`: run the on-demand access check and return the typed
/// report. An absent / empty body checks everything. No secret value is ever
/// part of the response (see `crate::access`). The body is JSON for the CLI
/// and API clients, or `application/x-www-form-urlencoded` for the `/access`
/// page's own htmx form (which has no `json-enc` extension); dispatch on
/// `Content-Type` the same way `pause_reason` does for the pause routes,
/// since a urlencoded body is never valid JSON.
async fn access_check(
    State(s): State<Arc<AppState>>,
    headers: axum::http::HeaderMap,
    body: String,
) -> Result<Json<crate::access::AccessReport>, AppError> {
    let req: crate::access::AccessRequest = if body.trim().is_empty() {
        crate::access::AccessRequest::default()
    } else {
        let json = headers
            .get(axum::http::header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .is_some_and(|ct| ct.starts_with("application/json"));
        let parsed = if json {
            serde_json::from_str(&body).map_err(|e| e.to_string())
        } else {
            serde_urlencoded::from_str(&body).map_err(|e| e.to_string())
        };
        parsed.map_err(|e| AppError {
            status: StatusCode::BAD_REQUEST,
            message: format!("invalid access check request: {e}"),
        })?
    };
    let report =
        crate::access::check(&s.pool, &access_cred_base(&s.paths), &req.normalized()).await?;
    Ok(Json(report))
}

/// SPEC-10.2.1 through SPEC-10.2.8: API errors carry a JSON message and a non-2xx status.
#[derive(Debug)]
struct AppError {
    status: StatusCode,
    message: String,
}

impl From<crate::error::Error> for AppError {
    fn from(e: crate::error::Error) -> Self {
        // An in-flight refusal maps to 409, not a 500.
        let status = match &e {
            crate::error::Error::ActionInFlight { .. } => StatusCode::CONFLICT,
            _ => StatusCode::INTERNAL_SERVER_ERROR,
        };
        Self {
            status,
            message: e.to_string(),
        }
    }
}

impl IntoResponse for AppError {
    fn into_response(self) -> axum::response::Response {
        (
            self.status,
            Json(serde_json::json!({"error": self.message})),
        )
            .into_response()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn app_state() -> Arc<AppState> {
        app_state_with_triggers().await.0
    }

    /// The same state, plus the trigger receiver. A test that sends a trigger
    /// must hold the receiver: dropping it closes the channel and every send
    /// fails with a 503 that has nothing to do with what is under test.
    async fn app_state_with_triggers() -> (Arc<AppState>, mpsc::Receiver<String>) {
        let pool = crate::db::test_pool().await;
        let (trigger_tx, rx) = mpsc::channel(8);
        let state = Arc::new(AppState {
            pool: pool.clone(),
            trigger_tx,
            version: "test",
            runs: Arc::new(RunRegistry::new()),
            in_flight: Arc::new(tokio::sync::Mutex::new(std::collections::HashMap::new())),
            anthropic_key: None,
            readiness: None,
            claude_login: None,
            fj_data_home: std::path::PathBuf::from("/nonexistent/test-fj-data"),
            claude_binary: "claude".to_string(),
            gh_binary: "gh".to_string(),
            agent_config_dir: None,
            settings: Arc::new(crate::settings::LiveSettings::detached(pool)),
            paths: crate::config::Paths::resolve().unwrap(),
        });
        (state, rx)
    }

    /// SPEC-3.7.6: `POST /runs/{id}/jobs/{key}/cancel` trips only that job,
    /// names why nothing happened for a job outside the batch or a run not in
    /// flight, and refuses a run of another kind with 400 naming it. The
    /// route is reached through the router so the path shape is covered too.
    #[tokio::test]
    async fn cancel_job_trips_one_job_and_explains_every_no_op() {
        use tower::ServiceExt;
        let s = app_state().await;
        let run = s.runs.register_per_job(21, "youtrack");
        let one = s.runs.register_job(21, "PROJ-1", &run);
        let two = s.runs.register_job(21, "PROJ-2", &run);
        let _ = s.runs.register(22, "scripted");
        let app = router((*s).clone());
        let post = |uri: &str| {
            axum::http::Request::builder()
                .method("POST")
                .uri(uri)
                .body(axum::body::Body::empty())
                .unwrap()
        };
        let call = |uri: &'static str| {
            let app = app.clone();
            async move {
                let resp = app.oneshot(post(uri)).await.unwrap();
                let status = resp.status();
                let body = axum::body::to_bytes(resp.into_body(), 1 << 16)
                    .await
                    .unwrap();
                (status, String::from_utf8(body.to_vec()).unwrap())
            }
        };
        let (st, body) = call("/runs/21/jobs/PROJ-1/cancel").await;
        assert_eq!(st, StatusCode::OK, "{body}");
        assert!(body.contains("cancelling job PROJ-1 of run #21"), "{body}");
        assert!(one.is_cancelled());
        assert!(!two.is_cancelled() && !run.is_cancelled());

        let (st, body) = call("/runs/21/jobs/PROJ-9/cancel").await;
        assert_eq!(st, StatusCode::OK, "{body}");
        assert!(body.contains("not in the batch"), "{body}");

        let (st, body) = call("/runs/99/jobs/PROJ-1/cancel").await;
        assert_eq!(st, StatusCode::OK, "{body}");
        assert!(body.contains("not in flight"), "{body}");

        let (st, body) = call("/runs/22/jobs/PROJ-1/cancel").await;
        assert_eq!(st, StatusCode::BAD_REQUEST, "{body}");
        assert!(body.contains("`scripted` run"), "{body}");
    }

    /// SPEC-3.17.5: `api::router` is the unix-socket router too, and the
    /// peer API must never be served there.
    #[tokio::test]
    async fn the_unix_socket_router_serves_no_peer_route() {
        use tower::ServiceExt;
        let app = router((*app_state().await).clone());
        for uri in ["/peer/state", "/api/peer/state"] {
            let resp = app
                .clone()
                .oneshot(
                    axum::http::Request::builder()
                        .uri(uri)
                        .body(axum::body::Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(resp.status(), StatusCode::NOT_FOUND, "{uri}");
        }
    }

    /// `POST /access/check` returns the typed report as JSON. With
    /// no indexed action there is nothing to probe, and the endpoint says so as
    /// a failing row rather than an empty 200 that reads as "all good".
    #[tokio::test]
    async fn access_check_returns_the_typed_report() {
        let s = app_state().await;
        let Json(report) = access_check(
            State(s.clone()),
            axum::http::HeaderMap::new(),
            String::new(),
        )
        .await
        .unwrap();
        assert!(!report.ok(), "{report:?}");
        assert_eq!(report.rows.len(), 1);
        assert_eq!(report.rows[0].kind, crate::access::CheckKind::Setup);
        assert!(report.rows[0]
            .detail
            .contains("no enabled `youtrack` action"));

        // A malformed JSON body is a 400, not a 500.
        let mut json_headers = axum::http::HeaderMap::new();
        json_headers.insert(
            axum::http::header::CONTENT_TYPE,
            axum::http::HeaderValue::from_static("application/json"),
        );
        let err = access_check(State(s), json_headers, "{ not json".to_string())
            .await
            .expect_err("malformed body must be rejected");
        assert_eq!(err.status, StatusCode::BAD_REQUEST);
    }

    /// `POST /access/check` accepts the same two encodings the pause routes
    /// do: a urlencoded body (what the `/access` page's own htmx form, with no
    /// `json-enc` extension, serializes a filled-in field to) and a JSON body
    /// (the CLI / API clients). Before this, only the empty-body "Check all"
    /// button worked; filling in any field always 400'd because the handler
    /// tried `serde_json` on a urlencoded body.
    #[tokio::test]
    async fn access_check_accepts_urlencoded_and_json_bodies() {
        let s = app_state().await;
        let mut form_headers = axum::http::HeaderMap::new();
        form_headers.insert(
            axum::http::header::CONTENT_TYPE,
            axum::http::HeaderValue::from_static("application/x-www-form-urlencoded"),
        );
        let mut json_headers = axum::http::HeaderMap::new();
        json_headers.insert(
            axum::http::header::CONTENT_TYPE,
            axum::http::HeaderValue::from_static("application/json"),
        );

        // (a) urlencoded, as the `/access` form's "repo" field submits it.
        let Json(report) = access_check(
            State(s.clone()),
            form_headers.clone(),
            "repo=foo%2Fbar&host=&project=".to_string(),
        )
        .await
        .expect("urlencoded body must not 400");
        assert_eq!(report.rows[0].kind, crate::access::CheckKind::Setup);

        // (b) JSON, as the CLI / API clients send it.
        let Json(report) =
            access_check(State(s), json_headers, r#"{"repo":"foo/bar"}"#.to_string())
                .await
                .expect("JSON body must not 400");
        assert_eq!(report.rows[0].kind, crate::access::CheckKind::Setup);
    }

    /// Clearing a key with a live counter succeeds, records a
    /// `warn` run event naming the discarded count, and a second reset of the
    /// same key 404s since the row is already gone.
    #[tokio::test]
    async fn reset_attempts_clears_a_counter_and_404s_when_already_clear() {
        let s = app_state().await;
        state::attempts_increment(&s.pool, "act", "job-1")
            .await
            .unwrap();
        state::attempts_increment(&s.pool, "act", "job-1")
            .await
            .unwrap();

        let Json(ack) = reset_attempts(
            State(s.clone()),
            AxumPath(("act".to_string(), "job-1".to_string())),
        )
        .await
        .expect("clears an existing counter");
        assert!(ack.ok);
        assert_eq!(
            state::attempts_get(&s.pool, "act", "job-1").await.unwrap(),
            0
        );

        let events = state::run_events_for_action(&s.pool, "act", 10)
            .await
            .unwrap();
        assert!(
            events
                .iter()
                .any(|e| e.level == "warn" && e.message.contains("2 attempt(s) discarded")),
            "{events:?}"
        );

        let err = reset_attempts(State(s), AxumPath(("act".to_string(), "job-1".to_string())))
            .await
            .expect_err("an already-clear counter 404s");
        assert_eq!(err.status, StatusCode::NOT_FOUND);
    }

    /// An unknown section path 404s; a valid one round-trips JSON
    /// through the same `LiveSettings` save path the web page uses.
    #[tokio::test]
    async fn settings_section_get_and_put_round_trip() {
        let s = app_state().await;
        // Unknown section -> 404.
        let err = get_settings_section(State(s.clone()), AxumPath("bogus".into()))
            .await
            .expect_err("unknown section must 404");
        assert_eq!(err.status, StatusCode::NOT_FOUND);

        // Valid PUT persists; subsequent GET reflects it.
        let _ = put_settings_section(
            State(s.clone()),
            AxumPath("mint".into()),
            r#"{"fallback_project":"FJ"}"#.to_string(),
        )
        .await
        .expect("valid put");
        let resp = get_settings_section(State(s.clone()), AxumPath("mint".into()))
            .await
            .expect("get");
        assert_eq!(resp.status(), StatusCode::OK);

        // Invalid PUT (unknown field) -> 400, persists nothing.
        let err = put_settings_section(
            State(s.clone()),
            AxumPath("mint".into()),
            r#"{"fallback_project":"FJ","nope":true}"#.to_string(),
        )
        .await
        .expect_err("invalid put must 400");
        assert_eq!(err.status, StatusCode::BAD_REQUEST);
    }

    /// The comment-webhook section round-trips over the JSON API at
    /// `GET` / `PUT /api/settings/webhook_comment` and applies live on the handle
    /// the listener routes against, with no daemon restart.
    #[tokio::test]
    async fn webhook_comment_section_round_trips_and_applies_live() {
        let s = app_state().await;
        let cfg = s.settings.webhook_comment_handle();
        let rate = s.settings.webhook_comment_rate_handle();
        assert!(cfg.read().await.sources.is_empty());

        let _ = put_settings_section(
            State(s.clone()),
            AxumPath("webhook_comment".into()),
            r#"{"trigger":"/claude","max_instruction_chars":4000,
               "sources":{"ng":{"secret_ref":"hmac","allowed_repos":["Contoso/*"],
               "rate_limit_per_min":30,"write_token_ref":"write-pat"}}}"#
                .to_string(),
        )
        .await
        .expect("valid put");

        // Live on BOTH shared handles: the routed sources and the limiters.
        assert!(cfg.read().await.sources.contains_key("ng"));
        assert!(rate.read().await.contains_key("ng"));

        let resp = get_settings_section(State(s.clone()), AxumPath("webhook_comment".into()))
            .await
            .expect("get");
        assert_eq!(resp.status(), StatusCode::OK);

        // Invalid payloads 400 and persist nothing.
        for body in [r#"{"trigger":""}"#, r#"{"nope":true}"#] {
            let err = put_settings_section(
                State(s.clone()),
                AxumPath("webhook_comment".into()),
                body.to_string(),
            )
            .await
            .expect_err("invalid put must 400");
            assert_eq!(err.status, StatusCode::BAD_REQUEST);
        }
        assert!(cfg.read().await.sources.contains_key("ng"));
    }

    /// No event-driven synthetic action can be
    /// triggered, for EVERY reserved name.
    #[tokio::test]
    async fn trigger_rejects_every_synthetic_action() {
        let s = app_state().await;
        for name in crate::web::SYNTHETIC_ACTIONS {
            let err = trigger_action(State(s.clone()), AxumPath(name.to_string()))
                .await
                .expect_err("synthetic trigger must error");
            assert_eq!(err.status, StatusCode::BAD_REQUEST, "{name}");
            assert!(err.message.contains("event-driven"), "{}", err.message);
        }
    }

    /// `POST /actions/{name}/pause` accepts both body encodings htmx's own
    /// Pause form and a JSON API client can send, plus a fully empty body
    /// (no `Content-Type`), and stores the reason only when one is given.
    /// The urlencoded cases are the regression: the `Json` extractor used to
    /// 415 them before the handler ever ran.
    #[tokio::test]
    async fn pause_action_accepts_urlencoded_and_json_and_empty_bodies() {
        let s = app_state().await;

        // (a) urlencoded, empty body: paused, no reason.
        let Json(ack) = pause_action(
            State(s.clone()),
            AxumPath("act".into()),
            {
                let mut h = axum::http::HeaderMap::new();
                h.insert(
                    axum::http::header::CONTENT_TYPE,
                    "application/x-www-form-urlencoded".parse().unwrap(),
                );
                h
            },
            String::new(),
        )
        .await
        .expect("urlencoded empty body must pause");
        assert!(ack.ok);
        let (_, reason) = state::action_pause_status(&s.pool, "act")
            .await
            .unwrap()
            .expect("act is paused");
        assert_eq!(reason, None);
        state::action_pause_clear(&s.pool, "act").await.unwrap();

        // (b) urlencoded reason=maintenance: paused with that reason.
        let Json(ack) = pause_action(
            State(s.clone()),
            AxumPath("act".into()),
            {
                let mut h = axum::http::HeaderMap::new();
                h.insert(
                    axum::http::header::CONTENT_TYPE,
                    "application/x-www-form-urlencoded".parse().unwrap(),
                );
                h
            },
            "reason=maintenance".to_string(),
        )
        .await
        .expect("urlencoded reason body must pause");
        assert!(ack.ok);
        let (_, reason) = state::action_pause_status(&s.pool, "act")
            .await
            .unwrap()
            .expect("act is paused");
        assert_eq!(reason, Some("maintenance".to_string()));
        state::action_pause_clear(&s.pool, "act").await.unwrap();

        // (c) JSON {"reason":"maintenance"}: paused with that reason.
        let Json(ack) = pause_action(
            State(s.clone()),
            AxumPath("act".into()),
            {
                let mut h = axum::http::HeaderMap::new();
                h.insert(
                    axum::http::header::CONTENT_TYPE,
                    "application/json".parse().unwrap(),
                );
                h
            },
            r#"{"reason":"maintenance"}"#.to_string(),
        )
        .await
        .expect("JSON reason body must pause");
        assert!(ack.ok);
        let (_, reason) = state::action_pause_status(&s.pool, "act")
            .await
            .unwrap()
            .expect("act is paused");
        assert_eq!(reason, Some("maintenance".to_string()));
        state::action_pause_clear(&s.pool, "act").await.unwrap();

        // (d) no body, no Content-Type: paused, no reason.
        let Json(ack) = pause_action(
            State(s.clone()),
            AxumPath("act".into()),
            axum::http::HeaderMap::new(),
            String::new(),
        )
        .await
        .expect("no body must still pause");
        assert!(ack.ok);
        let (_, reason) = state::action_pause_status(&s.pool, "act")
            .await
            .unwrap()
            .expect("act is paused");
        assert_eq!(reason, None);
    }

    /// While globally paused a trigger is refused with 409 naming
    /// the pause, instead of the old "queued trigger" ack for a run that
    /// `Dispatcher::execute` would then drop on the floor. Resuming restores it.
    #[tokio::test]
    async fn trigger_is_refused_while_globally_paused() {
        let (s, _rx) = app_state_with_triggers().await;
        state::action_index_upsert(
            &s.pool,
            &state::ActionIndexRow {
                name: "act".into(),
                file_path: "/dev/null".into(),
                yaml_sha256: String::new(),
                enabled: true,
                schedule_kind: Some("manual".into()),
                schedule_spec: None,
                last_seen_at: state::now_iso(),
                parse_error: None,
                link_template: None,
                max_parallel: 1,
            },
        )
        .await
        .unwrap();

        // Not paused: the trigger is accepted.
        let Json(ack) = trigger_action(State(s.clone()), AxumPath("act".into()))
            .await
            .expect("trigger accepted while running");
        assert!(ack.ok);

        state::global_pause_set(&s.pool, Some("rebooting"))
            .await
            .unwrap();
        let err = trigger_action(State(s.clone()), AxumPath("act".into()))
            .await
            .expect_err("a paused trigger must be refused");
        assert_eq!(err.status, StatusCode::CONFLICT);
        assert!(err.message.contains("globally paused"), "{}", err.message);
        assert!(err.message.contains("rebooting"), "{}", err.message);

        state::global_pause_clear(&s.pool).await.unwrap();
        let Json(ack) = trigger_action(State(s.clone()), AxumPath("act".into()))
            .await
            .expect("resume restores the trigger");
        assert!(ack.ok);
    }

    /// While login-required, the trigger endpoint answers 409
    /// naming the reason, exactly like a global pause, and never lies with a
    /// "queued trigger" ack for work that would just be dropped.
    #[tokio::test]
    async fn trigger_is_refused_while_login_required() {
        let (mut s, _rx) = app_state_with_triggers().await;
        state::action_index_upsert(
            &s.pool,
            &state::ActionIndexRow {
                name: "act".into(),
                file_path: "/dev/null".into(),
                yaml_sha256: String::new(),
                enabled: true,
                schedule_kind: Some("manual".into()),
                schedule_spec: None,
                last_seen_at: state::now_iso(),
                parse_error: None,
                link_template: None,
                max_parallel: 1,
            },
        )
        .await
        .unwrap();

        let tmp = tempfile::tempdir().unwrap();
        std::fs::write(tmp.path().join(".credentials.json"), "{}").unwrap();
        let gate = crate::readiness::ReadinessGate::new(tmp.path().to_path_buf(), None);
        s = Arc::new(AppState {
            readiness: Some(gate.clone()),
            ..(*s).clone()
        });

        let Json(ack) = trigger_action(State(s.clone()), AxumPath("act".into()))
            .await
            .expect("ready and unpaused: the trigger is accepted");
        assert!(ack.ok);

        gate.trip_login_required(
            "OAuth session expired",
            "invocation",
            crate::readiness::CredentialSource::Login,
        );
        let err = trigger_action(State(s.clone()), AxumPath("act".into()))
            .await
            .expect_err("a login-required trigger must be refused");
        assert_eq!(err.status, StatusCode::CONFLICT);
        assert!(
            err.message.contains("Claude login required"),
            "{}",
            err.message
        );

        gate.clear_login_required_for(crate::readiness::CredentialSource::Login);
        let Json(ack) = trigger_action(State(s.clone()), AxumPath("act".into()))
            .await
            .expect("a fresh sign-in restores the trigger");
        assert!(ack.ok);
    }

    /// Quiet needs BOTH signals clear. An open `runs` row makes it
    /// false, and so does a non-empty in-flight map with no row yet written.
    #[tokio::test]
    async fn quiet_requires_both_signals_clear() {
        let s = app_state().await;
        let a = activity(&s.pool, &s.in_flight).await.unwrap();
        assert!(a.quiet);
        assert!(a.active_runs.is_empty() && a.dispatched_actions.is_empty());

        // An open run row alone makes it busy, and is listed for the UI.
        let run = state::run_begin(&s.pool, "act", "cli").await.unwrap();
        let a = activity(&s.pool, &s.in_flight).await.unwrap();
        assert!(!a.quiet);
        assert_eq!(a.active_runs.len(), 1);
        assert_eq!(a.active_runs[0].id, run);
        state::run_finish(&s.pool, run, crate::exit::OK, 0)
            .await
            .unwrap();
        assert!(activity(&s.pool, &s.in_flight).await.unwrap().quiet);

        // A dispatched-but-not-yet-recorded run alone also makes it busy.
        s.in_flight.lock().await.insert("act".into(), 1);
        let a = activity(&s.pool, &s.in_flight).await.unwrap();
        assert!(!a.quiet);
        assert_eq!(a.dispatched_actions, vec!["act".to_string()]);
        assert!(a.active_runs.is_empty());
    }

    /// `/status` carries the activity block, so `claude-run status`
    /// and a reboot script read the same snapshot the Status page renders.
    #[tokio::test]
    async fn status_reports_the_activity_block() {
        let s = app_state().await;
        let Json(status) = get_status(State(s.clone())).await.unwrap();
        assert!(status.activity.quiet);

        let run = state::run_begin(&s.pool, "act", "cli").await.unwrap();
        let Json(status) = get_status(State(s.clone())).await.unwrap();
        assert!(!status.activity.quiet);
        assert_eq!(status.activity.active_runs[0].id, run);
    }

    /// `/status` carries `not_ready_kind` and `login_required_since`,
    /// null while ready, `no_credential` with no gate reason, and
    /// `login_required` plus an RFC 3339 timestamp once tripped.
    #[tokio::test]
    async fn status_reports_not_ready_kind_and_login_required_since() {
        let mut s = app_state().await;
        let tmp = tempfile::tempdir().unwrap();
        std::fs::write(tmp.path().join(".credentials.json"), "{}").unwrap();
        let gate = crate::readiness::ReadinessGate::new(tmp.path().to_path_buf(), None);
        s = Arc::new(AppState {
            readiness: Some(gate.clone()),
            ..(*s).clone()
        });

        let Json(status) = get_status(State(s.clone())).await.unwrap();
        assert!(status.ready);
        assert_eq!(status.not_ready_kind, None);
        assert_eq!(status.login_required_since, None);

        gate.trip_login_required(
            "OAuth session expired",
            "invocation",
            crate::readiness::CredentialSource::Login,
        );
        let Json(status) = get_status(State(s.clone())).await.unwrap();
        assert!(!status.ready);
        assert_eq!(status.not_ready_kind, Some("login_required"));
        assert!(
            status.login_required_since.is_some(),
            "must carry a detection timestamp"
        );
        assert!(status
            .not_ready_reason
            .unwrap()
            .contains("OAuth session expired"));
    }

    /// `/status` carries the stale-gate block, so an operator with no
    /// browser sees a gate that stopped resuming instead of an empty poll history.
    #[tokio::test]
    async fn status_reports_stale_dependency_gates() {
        let s = app_state().await;
        let Json(status) = get_status(State(s.clone())).await.unwrap();
        assert!(status.stale_gates.is_empty());

        state::dependency_gate_upsert(
            &s.pool,
            "youtrack",
            "AUD-31",
            state::now_epoch_ms() - 5_400_000,
            "AUD-32 (depends on)",
        )
        .await
        .unwrap();
        // A fresh block is not a signal; age this one past the threshold.
        sqlx::query(sqlx::AssertSqlSafe(
            crate::db::q(
                &s.pool,
                "UPDATE dependency_gate SET blocked_since = ? WHERE job_key = 'AUD-31'",
            )
            .into_owned(),
        ))
        .bind(state::now_epoch_ms() - 7_200_000)
        .execute(&s.pool)
        .await
        .unwrap();

        let Json(status) = get_status(State(s.clone())).await.unwrap();
        assert_eq!(status.stale_gates.len(), 1, "{:?}", status.stale_gates);
        assert_eq!(status.stale_gates[0].job_key, "AUD-31");
        assert!(status.stale_gates[0].recheck_overdue_ms > 0);
    }

    /// `/status` carries the parked-at-cap block. The skip writes no
    /// outcome and no event row, so without this an operator scripting against
    /// the API cannot tell a stalled queue from an idle one.
    #[tokio::test]
    async fn status_reports_keys_parked_at_the_attempt_cap() {
        let s = app_state().await;
        let Json(status) = get_status(State(s.clone())).await.unwrap();
        assert!(status.attempt_cap_hits.is_empty());

        // The action has no index row here, so the default cap (3) applies.
        for _ in 0..3 {
            state::attempts_increment(&s.pool, "youtrack", "PROJ-9")
                .await
                .unwrap();
        }
        state::attempts_increment(&s.pool, "youtrack", "PROJ-8")
            .await
            .unwrap();

        let Json(status) = get_status(State(s.clone())).await.unwrap();
        assert_eq!(
            status.attempt_cap_hits.len(),
            1,
            "{:?}",
            status.attempt_cap_hits
        );
        assert_eq!(status.attempt_cap_hits[0].job_key, "PROJ-9");
        assert_eq!(status.attempt_cap_hits[0].action_name, "youtrack");
        assert_eq!(
            (
                status.attempt_cap_hits[0].count,
                status.attempt_cap_hits[0].cap
            ),
            (3, 3)
        );
    }

    /// No synthetic action can be deleted (none has a
    /// backing YAML).
    #[tokio::test]
    async fn delete_rejects_every_synthetic_action() {
        let s = app_state().await;
        for name in crate::web::SYNTHETIC_ACTIONS {
            let err = delete_action(State(s.clone()), AxumPath(name.to_string()))
                .await
                .expect_err("synthetic delete must error");
            assert_eq!(err.status, StatusCode::FORBIDDEN, "{name}");
        }
    }

    /// `POST /actions/{name}/pause` accepts the same bodies the global pause
    /// does: an empty urlencoded body (the htmx form with no reason typed), a
    /// urlencoded `reason=...` body (the htmx form with one typed), a JSON
    /// `{"reason":...}` body (CLI/API clients), and no body at all. Before the
    /// `Json` extractor was dropped for a plain `String` + `pause_reason`, the
    /// two urlencoded cases 415'd before the handler ran.
    #[tokio::test]
    async fn pause_action_accepts_urlencoded_and_json_bodies() {
        let s = app_state().await;
        let mut json_headers = axum::http::HeaderMap::new();
        json_headers.insert(
            axum::http::header::CONTENT_TYPE,
            axum::http::HeaderValue::from_static("application/json"),
        );
        let mut form_headers = axum::http::HeaderMap::new();
        form_headers.insert(
            axum::http::header::CONTENT_TYPE,
            axum::http::HeaderValue::from_static("application/x-www-form-urlencoded"),
        );

        // (a) urlencoded, empty body: this is what htmx's Pause button with no
        // reason typed sends; it must not 415.
        let Json(ack) = pause_action(
            State(s.clone()),
            AxumPath("act".into()),
            form_headers.clone(),
            String::new(),
        )
        .await
        .expect("empty urlencoded body must not 415");
        assert!(ack.ok);
        let (_, reason) = state::action_pause_status(&s.pool, "act")
            .await
            .unwrap()
            .expect("action is paused");
        assert_eq!(reason, None);
        state::action_pause_clear(&s.pool, "act").await.unwrap();

        // (b) urlencoded, with a reason: the htmx form with a reason typed.
        let Json(ack) = pause_action(
            State(s.clone()),
            AxumPath("act".into()),
            form_headers.clone(),
            "reason=maintenance".to_string(),
        )
        .await
        .expect("urlencoded reason body must not 415");
        assert!(ack.ok);
        let (_, reason) = state::action_pause_status(&s.pool, "act")
            .await
            .unwrap()
            .expect("action is paused");
        assert_eq!(reason, Some("maintenance".to_string()));
        state::action_pause_clear(&s.pool, "act").await.unwrap();

        // (c) JSON, with a reason: CLI/API clients.
        let Json(ack) = pause_action(
            State(s.clone()),
            AxumPath("act".into()),
            json_headers.clone(),
            r#"{"reason":"maintenance"}"#.to_string(),
        )
        .await
        .expect("JSON reason body must succeed");
        assert!(ack.ok);
        let (_, reason) = state::action_pause_status(&s.pool, "act")
            .await
            .unwrap()
            .expect("action is paused");
        assert_eq!(reason, Some("maintenance".to_string()));
        state::action_pause_clear(&s.pool, "act").await.unwrap();

        // (d) no body, no content type at all.
        let Json(ack) = pause_action(
            State(s.clone()),
            AxumPath("act".into()),
            axum::http::HeaderMap::new(),
            String::new(),
        )
        .await
        .expect("no body must succeed");
        assert!(ack.ok);
        let (_, reason) = state::action_pause_status(&s.pool, "act")
            .await
            .unwrap()
            .expect("action is paused");
        assert_eq!(reason, None);
    }
}
